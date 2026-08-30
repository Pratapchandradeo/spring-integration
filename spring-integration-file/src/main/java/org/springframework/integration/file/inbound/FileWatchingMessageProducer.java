/*
 * Copyright 2026-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.integration.file.inbound;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;

import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.core.task.TaskExecutor;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.integration.endpoint.MessageProducerSupport;
import org.springframework.integration.expression.ExpressionUtils;
import org.springframework.integration.expression.ValueExpression;
import org.springframework.integration.file.FileHeaders;
import org.springframework.integration.file.FileLocker;
import org.springframework.integration.file.filters.AcceptOnceFileListFilter;
import org.springframework.integration.file.filters.CompositeFileListFilter;
import org.springframework.integration.file.filters.DiscardAwareFileListFilter;
import org.springframework.integration.file.filters.FileListFilter;
import org.springframework.integration.file.filters.IgnoreHiddenFileListFilter;
import org.springframework.integration.file.filters.ResettableFileListFilter;
import org.springframework.integration.file.inbound.FileReadingMessageSource.WatchEventType;
import org.springframework.messaging.Message;
import org.springframework.scheduling.SchedulingAwareRunnable;
import org.springframework.util.Assert;

/**
 * A message-driven inbound channel adapter that watches a directory tree with
 * a {@link WatchService} and sends a {@link Message} for each eligible file.
 * Unlike {@link FileReadingMessageSource}, this adapter does not require a poller:
 * a dedicated thread blocks on {@link WatchService#take()} while idle and
 * publishes as soon as a file-system event arrives.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class FileWatchingMessageProducer extends MessageProducerSupport implements SchedulingAwareRunnable {

	/**
	 * The {@link FileHeaders#WATCH_EVENT} value used when a file is discovered
	 * during the initial directory walk on start.
	 */
	public static final String WATCH_EVENT_INITIAL = "INITIAL";

	private static final Duration DEFAULT_PENDING_RETRY_DELAY = Duration.ofMillis(500);

	private final ConcurrentMap<Path, WatchKey> pathKeys = new ConcurrentHashMap<>();

	private final ConcurrentMap<File, String> pending = new ConcurrentHashMap<>();

	private TaskExecutor taskExecutor = new SimpleAsyncTaskExecutor();

	@SuppressWarnings("NullAway.Init")
	private Expression directoryExpression;

	private boolean autoCreateDirectory = true;

	private boolean scanExistingFiles = true;

	private WatchEventType[] watchEvents = {WatchEventType.CREATE};

	private int watchMaxDepth = Integer.MAX_VALUE;

	private Predicate<Path> watchDirPredicate = path -> true;

	private Duration pendingRetryDelay = DEFAULT_PENDING_RETRY_DELAY;

	private @Nullable FileListFilter<File> filter;

	private @Nullable FileLocker locker;

	@SuppressWarnings("NullAway.Init")
	private EvaluationContext evaluationContext;

	private volatile @Nullable WatchService watcher;

	private volatile @Nullable File directory;

	/**
	 * Specify the input directory.
	 * @param directory the directory to watch
	 */
	public void setDirectory(File directory) {
		Assert.notNull(directory, "'directory' must not be null");
		setDirectoryExpression(new ValueExpression<>(directory));
	}

	/**
	 * Specify a SpEL expression that evaluates to the input directory.
	 * The expression is evaluated once when the adapter starts.
	 * @param directoryExpression the directory expression
	 */
	public void setDirectoryExpression(Expression directoryExpression) {
		Assert.notNull(directoryExpression, "'directoryExpression' must not be null");
		this.directoryExpression = directoryExpression;
	}

	/**
	 * Specify whether to create the source directory if it does not exist.
	 * Default {@code true}.
	 * @param autoCreateDirectory whether to create the directory
	 */
	public void setAutoCreateDirectory(boolean autoCreateDirectory) {
		this.autoCreateDirectory = autoCreateDirectory;
	}

	/**
	 * Specify whether to emit messages for files that already exist when the
	 * adapter starts. Default {@code true}.
	 * @param scanExistingFiles whether to emit existing files
	 */
	public void setScanExistingFiles(boolean scanExistingFiles) {
		this.scanExistingFiles = scanExistingFiles;
	}

	/**
	 * The {@link WatchService} event types to listen for.
	 * Defaults to {@link WatchEventType#CREATE}.
	 * @param watchEvents the event types
	 */
	public void setWatchEvents(WatchEventType... watchEvents) {
		Assert.notEmpty(watchEvents, "'watchEvents' must not be empty.");
		Assert.noNullElements(watchEvents, "'watchEvents' must not contain null elements.");
		Assert.state(!isRunning(), "Cannot change watch events while running.");
		this.watchEvents = Arrays.copyOf(watchEvents, watchEvents.length);
	}

	/**
	 * Set a max depth for {@link Files#walkFileTree}.
	 * Defaults to {@link Integer#MAX_VALUE}.
	 * @param watchMaxDepth the walk depth
	 */
	public void setWatchMaxDepth(int watchMaxDepth) {
		this.watchMaxDepth = watchMaxDepth;
	}

	/**
	 * Set a predicate that decides whether a directory should be walked and
	 * registered with the {@link WatchService}.
	 * @param watchDirPredicate the directory predicate
	 */
	public void setWatchDirPredicate(Predicate<Path> watchDirPredicate) {
		Assert.notNull(watchDirPredicate, "'watchDirPredicate' must not be null.");
		this.watchDirPredicate = watchDirPredicate;
	}

	/**
	 * How long to wait between retries when a {@link DiscardAwareFileListFilter}
	 * has deferred a file (for example {@code LastModifiedFileListFilter}).
	 * While files are pending, the watch thread uses
	 * {@link WatchService#poll(long, TimeUnit)} instead of {@link WatchService#take()}.
	 * Default 500 milliseconds.
	 * @param pendingRetryDelay the retry delay
	 */
	public void setPendingRetryDelay(Duration pendingRetryDelay) {
		Assert.notNull(pendingRetryDelay, "'pendingRetryDelay' must not be null");
		Assert.isTrue(!pendingRetryDelay.isNegative() && !pendingRetryDelay.isZero(),
				"'pendingRetryDelay' must be positive");
		this.pendingRetryDelay = pendingRetryDelay;
	}

	/**
	 * How long to wait between retries of deferred files, in milliseconds.
	 * @param pendingRetryDelay the retry delay in milliseconds
	 * @see #setPendingRetryDelay(Duration)
	 */
	public void setPendingRetryDelay(long pendingRetryDelay) {
		setPendingRetryDelay(Duration.ofMillis(pendingRetryDelay));
	}

	/**
	 * Set a {@link FileListFilter}. By default an {@link IgnoreHiddenFileListFilter}
	 * composed with an {@link AcceptOnceFileListFilter} is used.
	 * The supplied filter must be thread-safe.
	 * @param filter the filter
	 */
	public void setFilter(FileListFilter<File> filter) {
		Assert.notNull(filter, "'filter' must not be null");
		this.filter = filter;
		configureDiscardCallback(filter);
	}

	/**
	 * Set a {@link FileLocker} used to guard files against duplicate processing.
	 * The supplied locker must be thread-safe.
	 * @param locker the locker
	 */
	public void setLocker(FileLocker locker) {
		Assert.notNull(locker, "'locker' must not be null.");
		this.locker = locker;
	}

	/**
	 * A task executor used for the watch loop. Default is a
	 * {@link SimpleAsyncTaskExecutor}.
	 * @param taskExecutor the task executor
	 */
	public void setTaskExecutor(TaskExecutor taskExecutor) {
		Assert.notNull(taskExecutor, "'taskExecutor' must not be null");
		this.taskExecutor = taskExecutor;
	}

	@Override
	public String getComponentType() {
		return "file:message-driven-inbound-channel-adapter";
	}

	@Override
	public boolean isLongLived() {
		return true;
	}

	@Override
	protected void onInit() {
		super.onInit();
		Assert.notNull(this.directoryExpression, "'directoryExpression' must not be null");
		if (this.filter == null) {
			setFilter(new CompositeFileListFilter<>(
					List.of(new IgnoreHiddenFileListFilter(), new AcceptOnceFileListFilter<>())));
		}
		else {
			configureDiscardCallback(this.filter);
		}
		this.evaluationContext = ExpressionUtils.createStandardEvaluationContext(getBeanFactory());
	}

	@Override
	protected void doStart() {
		File directoryToWatch = resolveDirectory();
		if (!directoryToWatch.exists() && this.autoCreateDirectory && !directoryToWatch.mkdirs()) {
			throw new IllegalStateException("Cannot create directory or its parents: " + directoryToWatch);
		}
		Assert.isTrue(directoryToWatch.exists(),
				() -> "Source directory [" + directoryToWatch + "] does not exist.");
		Assert.isTrue(directoryToWatch.isDirectory(),
				() -> "Source path [" + directoryToWatch + "] does not point to a directory.");
		Assert.isTrue(directoryToWatch.canRead(),
				() -> "Source directory [" + directoryToWatch + "] is not readable.");
		try {
			this.directory = directoryToWatch.getCanonicalFile();
			WatchService newWatcher = FileSystems.getDefault().newWatchService();
			this.watcher = newWatcher;
			Set<File> initialFiles = walkDirectory(this.directory.toPath(), null);
			if (this.scanExistingFiles) {
				for (File file : initialFiles) {
					trySend(file, WATCH_EVENT_INITIAL);
				}
			}
		}
		catch (IOException ex) {
			closeWatcherQuietly();
			throw new UncheckedIOException("Failed to start watcher for " + directoryToWatch, ex);
		}
		this.taskExecutor.execute(this);
	}

	@Override
	protected void doStop() {
		closeWatcherQuietly();
		this.pathKeys.clear();
		this.pending.clear();
	}

	@Override
	public void run() {
		while (isActive()) {
			try {
				WatchService watchService = this.watcher;
				if (watchService == null) {
					break;
				}
				WatchKey key;
				if (this.pending.isEmpty()) {
					key = watchService.take();
				}
				else {
					key = watchService.poll(this.pendingRetryDelay.toMillis(), TimeUnit.MILLISECONDS);
				}
				if (key != null) {
					processKey(key);
				}
				flushPending();
			}
			catch (ClosedWatchServiceException ex) {
				break;
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
				break;
			}
			catch (Exception ex) {
				if (isActive()) {
					logger.error(ex, "Exception in file watch loop");
				}
			}
		}
	}

	private File resolveDirectory() {
		File directoryToWatch = this.directoryExpression.getValue(this.evaluationContext, File.class);
		Assert.notNull(directoryToWatch, "'directoryExpression' must not evaluate to null");
		return directoryToWatch;
	}

	private void configureDiscardCallback(FileListFilter<File> filterToConfigure) {
		if (filterToConfigure instanceof DiscardAwareFileListFilter<File> discardAwareFileListFilter) {
			discardAwareFileListFilter.addDiscardCallback(
					file -> this.pending.putIfAbsent(file, WatchEventType.CREATE.name()));
		}
	}

	private void processKey(WatchKey key) {
		File parentDir = ((Path) key.watchable()).toAbsolutePath().toFile();
		for (WatchEvent<?> event : key.pollEvents()) {
			WatchEvent.Kind<?> kind = event.kind();
			if (StandardWatchEventKinds.OVERFLOW.equals(kind)) {
				processOverflow(event);
			}
			else if (StandardWatchEventKinds.ENTRY_CREATE.equals(kind)
					|| StandardWatchEventKinds.ENTRY_MODIFY.equals(kind)
					|| StandardWatchEventKinds.ENTRY_DELETE.equals(kind)) {
				processNormalEvent(parentDir, event);
			}
		}
		key.reset();
	}

	private void processNormalEvent(File parentDir, WatchEvent<?> event) {
		if (!(event.context() instanceof Path item)) {
			return;
		}
		File file = new File(parentDir, item.toFile().getName());
		logger.debug(() -> "Watch event [" + event.kind() + "] for file [" + file + "]");
		if (StandardWatchEventKinds.ENTRY_DELETE.equals(event.kind())) {
			processDelete(file);
			return;
		}
		if (!file.exists()) {
			logger.debug(() -> "A file [" + file + "] for the event [" + event.kind() +
					"] doesn't exist. Ignored. Maybe DELETE event is not watched?");
			return;
		}
		if (file.isDirectory()) {
			Set<File> walked = walkDirectory(file.toPath(), event.kind());
			for (File child : walked) {
				trySend(child, toWatchEventHeader(event.kind()));
			}
			return;
		}
		trySend(file, toWatchEventHeader(event.kind()));
	}

	private void processDelete(File file) {
		Path filePath = file.toPath();
		WatchKey watchKey = this.pathKeys.remove(filePath);
		if (watchKey != null) {
			watchKey.cancel();
		}
		this.pending.remove(file);
		if (this.filter instanceof ResettableFileListFilter<File> resettableFileListFilter) {
			resettableFileListFilter.remove(file);
		}
	}

	private void processOverflow(WatchEvent<?> event) {
		logger.debug(() -> "Watch event [" + StandardWatchEventKinds.OVERFLOW +
				"] with context [" + event.context() + "]");
		this.pathKeys.values().forEach(WatchKey::cancel);
		this.pathKeys.clear();
		File root = this.directory;
		if (root == null) {
			return;
		}
		Set<File> files;
		if (event.context() instanceof Path path) {
			files = walkDirectory(path, event.kind());
		}
		else {
			files = walkDirectory(root.toPath(), event.kind());
		}
		for (File file : files) {
			trySend(file, WatchEventType.CREATE.name());
		}
	}

	private void flushPending() {
		if (this.pending.isEmpty()) {
			return;
		}
		for (Map.Entry<File, String> entry : Set.copyOf(this.pending.entrySet())) {
			File file = entry.getKey();
			if (!file.exists()) {
				this.pending.remove(file);
				continue;
			}
			if (trySend(file, entry.getValue())) {
				this.pending.remove(file);
			}
		}
	}

	/**
	 * Claim the file with the locker <em>before</em> applying the filter.
	 * A failed lock must not consume a stateful filter such as
	 * {@link AcceptOnceFileListFilter}. If the locker succeeds and the filter
	 * then rejects the file, the lock is released.
	 */
	private boolean trySend(File file, String watchEvent) {
		File eligible = canonicalize(file);
		if (!eligible.exists() || eligible.isDirectory()) {
			return false;
		}
		if (!tryLock(eligible, watchEvent)) {
			return false;
		}
		if (!passesFilter(eligible)) {
			unlock(eligible);
			return false;
		}
		File root = this.directory;
		Assert.state(root != null, "Directory must be resolved before sending");
		Message<File> message = getMessageBuilderFactory()
				.withPayload(eligible)
				.setHeader(FileHeaders.FILENAME, eligible.getName())
				.setHeader(FileHeaders.ORIGINAL_FILE, eligible)
				.setHeader(FileHeaders.RELATIVE_PATH, root.toPath().relativize(eligible.toPath()).toString())
				.setHeader(FileHeaders.WATCH_EVENT, watchEvent)
				.build();
		sendMessage(message);
		return true;
	}

	private boolean tryLock(File file, String watchEvent) {
		FileLocker lockerToUse = this.locker;
		if (lockerToUse == null) {
			return true;
		}
		if (lockerToUse.lock(file)) {
			return true;
		}
		this.pending.putIfAbsent(file, watchEvent);
		return false;
	}

	private void unlock(File file) {
		FileLocker lockerToUse = this.locker;
		if (lockerToUse != null) {
			lockerToUse.unlock(file);
		}
	}

	private boolean passesFilter(File file) {
		FileListFilter<File> filterToUse = this.filter;
		if (filterToUse == null) {
			return true;
		}
		if (filterToUse.supportsSingleFileFiltering()) {
			return filterToUse.accept(file);
		}
		return !filterToUse.filterFiles(new File[] {file}).isEmpty();
	}

	private Set<File> walkDirectory(Path directoryToWalk, WatchEvent.@Nullable Kind<?> kind) {
		Set<File> walkedFiles = new LinkedHashSet<>();
		try {
			registerWatch(directoryToWalk);
			Files.walkFileTree(directoryToWalk, Collections.emptySet(), this.watchMaxDepth,
					new SimpleFileVisitor<>() {

						@Override
						public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs)
								throws IOException {

							if (FileWatchingMessageProducer.this.watchDirPredicate.test(dir)) {
								registerWatch(dir);
								return FileVisitResult.CONTINUE;
							}
							return FileVisitResult.SKIP_SUBTREE;
						}

						@Override
						public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
							FileVisitResult result = super.visitFile(file, attrs);
							if (!StandardWatchEventKinds.ENTRY_MODIFY.equals(kind)) {
								walkedFiles.add(file.toFile());
							}
							return result;
						}

					});
		}
		catch (IOException ex) {
			logger.error(ex, () -> "Failed to walk directory: " + directoryToWalk);
		}
		return walkedFiles;
	}

	private void registerWatch(Path dir) throws IOException {
		if (!this.pathKeys.containsKey(dir)) {
			WatchService watchService = this.watcher;
			Assert.state(watchService != null, "WatchService must be started");
			logger.debug(() -> "registering: " + dir + " for file events");
			WatchKey watchKey = dir.register(watchService, kinds());
			this.pathKeys.putIfAbsent(dir, watchKey);
		}
	}

	private WatchEvent.Kind<?>[] kinds() {
		return Arrays.stream(this.watchEvents)
				.map(FileWatchingMessageProducer::toKind)
				.toArray(WatchEvent.Kind<?>[]::new);
	}

	private void closeWatcherQuietly() {
		this.pathKeys.forEach((path, watchKey) -> watchKey.cancel());
		WatchService watchService = this.watcher;
		if (watchService != null) {
			try {
				watchService.close();
			}
			catch (IOException ex) {
				logger.error(ex, () -> "Failed to close watcher for " + this.directory);
			}
			this.watcher = null;
		}
	}

	private static File canonicalize(File file) {
		try {
			return file.getCanonicalFile();
		}
		catch (IOException ex) {
			return file;
		}
	}

	private static WatchEvent.Kind<Path> toKind(WatchEventType watchEventType) {
		return switch (watchEventType) {
			case CREATE -> StandardWatchEventKinds.ENTRY_CREATE;
			case MODIFY -> StandardWatchEventKinds.ENTRY_MODIFY;
			case DELETE -> StandardWatchEventKinds.ENTRY_DELETE;
		};
	}

	private static String toWatchEventHeader(WatchEvent.Kind<?> kind) {
		if (StandardWatchEventKinds.ENTRY_MODIFY.equals(kind)) {
			return WatchEventType.MODIFY.name();
		}
		return WatchEventType.CREATE.name();
	}

}
