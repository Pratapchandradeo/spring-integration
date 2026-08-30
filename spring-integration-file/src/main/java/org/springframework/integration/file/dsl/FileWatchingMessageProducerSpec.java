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

package org.springframework.integration.file.dsl;

import java.io.File;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;

import org.springframework.core.task.TaskExecutor;
import org.springframework.expression.Expression;
import org.springframework.integration.dsl.ComponentsRegistration;
import org.springframework.integration.dsl.MessageProducerSpec;
import org.springframework.integration.expression.FunctionExpression;
import org.springframework.integration.file.FileLocker;
import org.springframework.integration.file.config.FileListFilterFactoryBean;
import org.springframework.integration.file.filters.ExpressionFileListFilter;
import org.springframework.integration.file.filters.FileListFilter;
import org.springframework.integration.file.inbound.FileReadingMessageSource;
import org.springframework.integration.file.inbound.FileWatchingMessageProducer;
import org.springframework.integration.file.locking.NioFileLocker;
import org.springframework.util.Assert;

/**
 * A {@link MessageProducerSpec} for a {@link FileWatchingMessageProducer}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class FileWatchingMessageProducerSpec
		extends MessageProducerSpec<FileWatchingMessageProducerSpec, FileWatchingMessageProducer>
		implements ComponentsRegistration {

	protected final FileListFilterFactoryBean fileListFilterFactoryBean = new FileListFilterFactoryBean();

	private @Nullable FileLocker locker;

	private @Nullable ExpressionFileListFilter<File> expressionFileListFilter;

	protected FileWatchingMessageProducerSpec(FileWatchingMessageProducer producer) {
		super(producer);
	}

	/**
	 * Specify the input directory.
	 * @param directory the directory to watch.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setDirectory(File)
	 */
	FileWatchingMessageProducerSpec directory(File directory) {
		this.target.setDirectory(directory);
		return _this();
	}

	/**
	 * Specify a SpEL expression for the input directory.
	 * @param directoryExpression the directory expression.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setDirectoryExpression(Expression)
	 */
	FileWatchingMessageProducerSpec directory(Expression directoryExpression) {
		this.target.setDirectoryExpression(directoryExpression);
		return _this();
	}

	/**
	 * Specify whether to create the source directory if it does not exist.
	 * Default {@code true}.
	 * @param autoCreateDirectory whether to create the directory.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setAutoCreateDirectory(boolean)
	 */
	public FileWatchingMessageProducerSpec autoCreateDirectory(boolean autoCreateDirectory) {
		this.target.setAutoCreateDirectory(autoCreateDirectory);
		return _this();
	}

	/**
	 * Specify whether to emit messages for files that already exist when the adapter starts.
	 * Default {@code true}.
	 * @param scanExistingFiles whether to emit existing files.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setScanExistingFiles(boolean)
	 */
	public FileWatchingMessageProducerSpec scanExistingFiles(boolean scanExistingFiles) {
		this.target.setScanExistingFiles(scanExistingFiles);
		return _this();
	}

	/**
	 * The {@link java.nio.file.WatchService} event types.
	 * @param watchEvents the event types.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setWatchEvents
	 */
	public FileWatchingMessageProducerSpec watchEvents(FileReadingMessageSource.WatchEventType... watchEvents) {
		this.target.setWatchEvents(watchEvents);
		return _this();
	}

	/**
	 * Set a depth for the files walk API.
	 * @param watchMaxDepth the walk depth.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setWatchMaxDepth(int)
	 */
	public FileWatchingMessageProducerSpec watchMaxDepth(int watchMaxDepth) {
		this.target.setWatchMaxDepth(watchMaxDepth);
		return _this();
	}

	/**
	 * Set a predicate that decides whether a directory should be watched.
	 * @param watchDirPredicate the directory predicate.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setWatchDirPredicate(Predicate)
	 */
	public FileWatchingMessageProducerSpec watchDirPredicate(Predicate<Path> watchDirPredicate) {
		this.target.setWatchDirPredicate(watchDirPredicate);
		return _this();
	}

	/**
	 * How long to wait between retries of files deferred by a discard-aware filter.
	 * @param pendingRetryDelay the retry delay.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setPendingRetryDelay(Duration)
	 */
	public FileWatchingMessageProducerSpec pendingRetryDelay(Duration pendingRetryDelay) {
		this.target.setPendingRetryDelay(pendingRetryDelay);
		return _this();
	}

	/**
	 * Configure the filter.
	 * @param filter the filter.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setFilter(FileListFilter)
	 */
	public FileWatchingMessageProducerSpec filter(FileListFilter<File> filter) {
		this.fileListFilterFactoryBean.setFilter(filter);
		return _this();
	}

	/**
	 * Configure an {@link ExpressionFileListFilter}.
	 * @param expression the SpEL expression for files filtering.
	 * @return the spec.
	 */
	public FileWatchingMessageProducerSpec filterExpression(String expression) {
		this.expressionFileListFilter = new ExpressionFileListFilter<>(expression);
		return filter(this.expressionFileListFilter);
	}

	/**
	 * Configure an {@link ExpressionFileListFilter}.
	 * @param filterFunction the function for files filtering.
	 * @return the spec.
	 */
	public FileWatchingMessageProducerSpec filterFunction(Function<File, Boolean> filterFunction) {
		this.expressionFileListFilter = new ExpressionFileListFilter<>(new FunctionExpression<>(filterFunction));
		return filter(this.expressionFileListFilter);
	}

	/**
	 * Configure an {@link org.springframework.integration.file.filters.AcceptOnceFileListFilter}
	 * if {@code preventDuplicates == true}.
	 * @param preventDuplicates whether to prevent duplicates.
	 * @return the spec.
	 */
	public FileWatchingMessageProducerSpec preventDuplicates(boolean preventDuplicates) {
		this.fileListFilterFactoryBean.setPreventDuplicates(preventDuplicates);
		return _this();
	}

	/**
	 * Configure an {@link org.springframework.integration.file.filters.IgnoreHiddenFileListFilter}
	 * if {@code ignoreHidden == true}.
	 * @param ignoreHidden whether to ignore hidden files.
	 * @return the spec.
	 */
	public FileWatchingMessageProducerSpec ignoreHidden(boolean ignoreHidden) {
		this.fileListFilterFactoryBean.setIgnoreHidden(ignoreHidden);
		return _this();
	}

	/**
	 * Configure a {@link org.springframework.integration.file.filters.SimplePatternFileListFilter}.
	 * @param pattern the pattern.
	 * @return the spec.
	 */
	public FileWatchingMessageProducerSpec patternFilter(String pattern) {
		this.fileListFilterFactoryBean.setFilenamePattern(pattern);
		return _this();
	}

	/**
	 * Configure a {@link org.springframework.integration.file.filters.RegexPatternFileListFilter}.
	 * @param regex the regex.
	 * @return the spec.
	 */
	public FileWatchingMessageProducerSpec regexFilter(String regex) {
		this.fileListFilterFactoryBean.setFilenameRegex(regex);
		return _this();
	}

	/**
	 * Set a {@link FileLocker} used to guard files against duplicate processing.
	 * @param locker the locker.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setLocker(FileLocker)
	 */
	public FileWatchingMessageProducerSpec locker(FileLocker locker) {
		Assert.isNull(this.locker,
				() -> "The 'locker' (" + this.locker + ") is already configured for the FileWatchingMessageProducer");
		this.locker = locker;
		this.target.setLocker(locker);
		return _this();
	}

	/**
	 * Configure an {@link NioFileLocker}.
	 * @return the spec.
	 * @see #locker(FileLocker)
	 */
	public FileWatchingMessageProducerSpec nioLocker() {
		return locker(new NioFileLocker());
	}

	/**
	 * Configure a task executor for the watch loop.
	 * @param taskExecutor the task executor.
	 * @return the spec.
	 * @see FileWatchingMessageProducer#setTaskExecutor(TaskExecutor)
	 */
	public FileWatchingMessageProducerSpec taskExecutor(TaskExecutor taskExecutor) {
		this.target.setTaskExecutor(taskExecutor);
		return _this();
	}

	@Override
	public Map<Object, @Nullable String> getComponentsToRegister() {
		this.target.setFilter(this.fileListFilterFactoryBean.getObject());
		if (this.expressionFileListFilter != null) {
			return Collections.<Object, @Nullable String>singletonMap(this.expressionFileListFilter, null);
		}
		return Collections.emptyMap();
	}

}
