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
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;

import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.file.FileHeaders;
import org.springframework.integration.file.FileLocker;
import org.springframework.integration.file.filters.AcceptAllFileListFilter;
import org.springframework.integration.file.filters.AcceptOnceFileListFilter;
import org.springframework.integration.file.filters.FileListFilter;
import org.springframework.integration.file.filters.LastModifiedFileListFilter;
import org.springframework.integration.file.inbound.FileReadingMessageSource.WatchEventType;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.ErrorMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class FileWatchingMessageProducerTests implements TestApplicationContextAware {

	@TempDir
	File tempDir;

	private FileWatchingMessageProducer producer;

	@AfterEach
	void tearDown() {
		if (this.producer != null) {
			this.producer.stop();
		}
	}

	@Test
	void emitsExistingFilesOnStart() throws Exception {
		File existing = File.createTempFile("existing", ".txt", this.tempDir);
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.start();

		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(existing.getCanonicalFile());
		assertThat(message.getHeaders().get(FileHeaders.WATCH_EVENT)).isEqualTo(FileWatchingMessageProducer.WATCH_EVENT_INITIAL);
		assertThat(message.getHeaders().get(FileHeaders.FILENAME)).isEqualTo(existing.getName());
		assertThat(message.getHeaders().get(FileHeaders.ORIGINAL_FILE)).isEqualTo(existing.getCanonicalFile());
		assertThat(message.getHeaders().get(FileHeaders.RELATIVE_PATH, String.class)).isEqualTo(existing.getName());
	}

	@Test
	void scanExistingFilesFalseSkipsInitial() throws Exception {
		File.createTempFile("skip", ".txt", this.tempDir);
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.start();

		assertThat(output.receive(300)).isNull();

		File created = File.createTempFile("created", ".txt", this.tempDir);
		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(created.getCanonicalFile());
		assertThat(message.getHeaders().get(FileHeaders.WATCH_EVENT)).isEqualTo(WatchEventType.CREATE.name());
	}

	@Test
	void createIsPushedWithoutPoller() throws Exception {
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.start();

		File created = File.createTempFile("pushed", ".txt", this.tempDir);
		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(created.getCanonicalFile());
	}

	@Test
	void modifyIsDeliveredWithAcceptAllFilter() throws Exception {
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.setWatchEvents(WatchEventType.CREATE, WatchEventType.MODIFY);
		this.producer.setFilter(new AcceptAllFileListFilter<>());
		this.producer.start();

		File created = File.createTempFile("modified", ".txt", this.tempDir);
		assertThat(receive(output)).isNotNull();

		try (FileOutputStream out = new FileOutputStream(created, true)) {
			out.write("more".getBytes(StandardCharsets.UTF_8));
		}

		Message<?> modified = receive(output);
		assertThat(modified).isNotNull();
		assertThat(modified.getPayload()).isEqualTo(created.getCanonicalFile());
		assertThat(modified.getHeaders().get(FileHeaders.WATCH_EVENT)).isEqualTo(WatchEventType.MODIFY.name());
	}

	@Test
	void deleteResetsAcceptOnce() throws Exception {
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.setWatchEvents(WatchEventType.CREATE, WatchEventType.DELETE);
		this.producer.setFilter(new AcceptOnceFileListFilter<>());
		this.producer.start();

		File created = File.createTempFile("recycle", ".txt", this.tempDir);
		assertThat(receive(output)).isNotNull();

		assertThat(created.delete()).isTrue();
		waitUntilDeleted(created);

		File recreated = new File(created.getParentFile(), created.getName());
		assertThat(recreated.createNewFile()).isTrue();

		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(((File) message.getPayload()).getName()).isEqualTo(created.getName());
	}

	@Test
	void watchDirPredicateSkipsSubtree() throws Exception {
		File skipped = new File(this.tempDir, "skipped");
		assertThat(skipped.mkdir()).isTrue();
		File.createTempFile("hidden", ".txt", skipped);

		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setWatchDirPredicate(path -> !path.getFileName().toString().equals("skipped"));
		this.producer.start();

		assertThat(output.receive(300)).isNull();

		File visible = File.createTempFile("visible", ".txt", this.tempDir);
		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(visible.getCanonicalFile());
	}

	@Test
	void lastModifiedRetriesThenSends() throws Exception {
		QueueChannel output = new QueueChannel();
		LastModifiedFileListFilter lastModified = new LastModifiedFileListFilter();
		lastModified.setAge(2);
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.setFilter(lastModified);
		this.producer.setPendingRetryDelay(Duration.ofMillis(100));
		this.producer.start();

		File created = File.createTempFile("aged", ".txt", this.tempDir);
		assertThat(output.receive(800)).isNull();

		Message<?> message = receive(output, 5000);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(created.getCanonicalFile());
	}

	@Test
	@SuppressWarnings("unchecked")
	void lockerIsAttemptedBeforeFilter() throws Exception {
		QueueChannel output = new QueueChannel();
		FileLocker locker = mock();
		FileListFilter<File> filter = mock();
		when(locker.lock(any(File.class))).thenReturn(true);
		when(filter.supportsSingleFileFiltering()).thenReturn(true);
		when(filter.accept(any(File.class))).thenReturn(true);

		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(true);
		this.producer.setLocker(locker);
		this.producer.setFilter(filter);
		File.createTempFile("order", ".txt", this.tempDir);
		this.producer.start();

		assertThat(receive(output)).isNotNull();
		InOrder order = inOrder(locker, filter);
		order.verify(locker).lock(any(File.class));
		order.verify(filter).accept(any(File.class));
	}

	@Test
	@SuppressWarnings("unchecked")
	void failedLockDoesNotInvokeFilter() throws Exception {
		QueueChannel output = new QueueChannel();
		FileLocker locker = mock();
		FileListFilter<File> filter = mock();
		when(locker.lock(any(File.class))).thenReturn(false);
		when(filter.supportsSingleFileFiltering()).thenReturn(true);
		when(filter.accept(any(File.class))).thenReturn(true);

		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(true);
		this.producer.setLocker(locker);
		this.producer.setFilter(filter);
		this.producer.setPendingRetryDelay(Duration.ofMillis(50));
		File.createTempFile("nolock", ".txt", this.tempDir);
		this.producer.start();

		assertThat(output.receive(300)).isNull();
		verify(locker, atLeastOnce()).lock(any(File.class));
		verify(filter, never()).accept(any(File.class));
		verify(filter, never()).filterFiles(any());
	}

	@Test
	void lockerPreventsDeliveryUntilUnlocked() throws Exception {
		QueueChannel output = new QueueChannel();
		AtomicBoolean allow = new AtomicBoolean(false);
		FileLocker locker = new FileLocker() {

			@Override
			public boolean lock(File fileToLock) {
				return allow.get();
			}

			@Override
			public boolean isLockable(File file) {
				return allow.get();
			}

			@Override
			public void unlock(File fileToUnlock) {
			}

		};
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.setLocker(locker);
		this.producer.setPendingRetryDelay(Duration.ofMillis(50));
		this.producer.start();

		File created = File.createTempFile("locked", ".txt", this.tempDir);
		assertThat(output.receive(300)).isNull();

		allow.set(true);
		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(created.getCanonicalFile());
	}

	@Test
	void stopUnblocksTake() {
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.start();

		long started = System.nanoTime();
		this.producer.stop();
		assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));
		assertThat(this.producer.isRunning()).isFalse();
	}

	@Test
	void errorChannelReceivesSendFailure() throws Exception {
		DirectChannel output = new DirectChannel();
		output.subscribe(message -> {
			throw new RuntimeException("fail");
		});
		QueueChannel errors = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setErrorChannel(errors);
		this.producer.setScanExistingFiles(false);
		this.producer.start();

		File.createTempFile("boom", ".txt", this.tempDir);
		Message<?> error = receive(errors);
		assertThat(error).isInstanceOf(ErrorMessage.class);
	}

	@Test
	void relativePathHeaderForNestedFile() throws Exception {
		File nested = new File(this.tempDir, "foo");
		assertThat(nested.mkdir()).isTrue();
		QueueChannel output = new QueueChannel();
		this.producer = producer(this.tempDir, output);
		this.producer.setScanExistingFiles(false);
		this.producer.start();

		File created = File.createTempFile("child", ".txt", nested);
		Message<?> message = receive(output);
		assertThat(message).isNotNull();
		assertThat(message.getHeaders().get(FileHeaders.RELATIVE_PATH, String.class))
				.endsWith("foo" + File.separator + created.getName())
				.contains("foo");
	}

	private FileWatchingMessageProducer producer(File directory, org.springframework.messaging.MessageChannel output) {
		FileWatchingMessageProducer watchingMessageProducer = new FileWatchingMessageProducer();
		watchingMessageProducer.setDirectory(directory);
		watchingMessageProducer.setOutputChannel(output);
		watchingMessageProducer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		watchingMessageProducer.afterPropertiesSet();
		return watchingMessageProducer;
	}

	private static Message<?> receive(QueueChannel channel) {
		return receive(channel, 5000);
	}

	private static Message<?> receive(QueueChannel channel, long timeout) {
		long deadline = System.currentTimeMillis() + timeout;
		Message<?> message = null;
		while (message == null && System.currentTimeMillis() < deadline) {
			message = channel.receive(100);
		}
		return message;
	}

	private static void waitUntilDeleted(File file) throws InterruptedException {
		int n = 0;
		while (file.exists() && n++ < 50) {
			Thread.sleep(50);
		}
	}

}
