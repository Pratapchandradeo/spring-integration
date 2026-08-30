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

package org.springframework.integration.file.config;

import java.io.File;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.TaskExecutor;
import org.springframework.integration.file.FileLocker;
import org.springframework.integration.file.filters.FileListFilter;
import org.springframework.integration.file.inbound.FileReadingMessageSource;
import org.springframework.integration.file.inbound.FileWatchingMessageProducer;
import org.springframework.integration.file.locking.NioFileLocker;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.messaging.MessageChannel;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
class FileMessageDrivenInboundChannelAdapterParserTests {

	@Autowired
	@Qualifier("defaultWatch")
	private FileWatchingMessageProducer defaultWatch;

	@Autowired
	@Qualifier("customWatch")
	private FileWatchingMessageProducer customWatch;

	@Autowired
	@Qualifier("customFilter")
	private FileListFilter<File> customFilter;

	@Autowired
	private TaskExecutor exec;

	@Autowired
	@Qualifier("watchErrors")
	private MessageChannel watchErrors;

	@Test
	void defaultAdapter() {
		assertThat(this.defaultWatch.getComponentType()).isEqualTo("file:message-driven-inbound-channel-adapter");
		assertThat(this.defaultWatch.isAutoStartup()).isFalse();
		assertThat(TestUtils.<Boolean>getPropertyValue(this.defaultWatch, "scanExistingFiles")).isTrue();
		assertThat(TestUtils.<Boolean>getPropertyValue(this.defaultWatch, "autoCreateDirectory")).isTrue();
		FileReadingMessageSource.WatchEventType[] events =
				TestUtils.getPropertyValue(this.defaultWatch, "watchEvents");
		assertThat(events).containsExactly(FileReadingMessageSource.WatchEventType.CREATE);
	}

	@Test
	void customAdapter() {
		assertThat(this.customWatch.isAutoStartup()).isFalse();
		assertThat(this.customWatch.getPhase()).isEqualTo(123);
		assertThat(TestUtils.<Boolean>getPropertyValue(this.customWatch, "scanExistingFiles")).isFalse();
		assertThat(TestUtils.<Boolean>getPropertyValue(this.customWatch, "autoCreateDirectory")).isFalse();
		assertThat(TestUtils.<Integer>getPropertyValue(this.customWatch, "watchMaxDepth")).isEqualTo(2);
		assertThat(TestUtils.<java.time.Duration>getPropertyValue(this.customWatch, "pendingRetryDelay")
				.toMillis()).isEqualTo(250);
		assertThat(TestUtils.<TaskExecutor>getPropertyValue(this.customWatch, "taskExecutor")).isSameAs(this.exec);
		assertThat(this.customWatch.getErrorChannel()).isSameAs(this.watchErrors);
		assertThat(TestUtils.<java.util.Set<FileListFilter<File>>>getPropertyValue(this.customWatch, "filter.fileFilters"))
				.contains(this.customFilter);
		assertThat(TestUtils.<FileLocker>getPropertyValue(this.customWatch, "locker"))
				.isInstanceOf(NioFileLocker.class);
		FileReadingMessageSource.WatchEventType[] events =
				TestUtils.getPropertyValue(this.customWatch, "watchEvents");
		assertThat(events).containsExactlyInAnyOrder(
				FileReadingMessageSource.WatchEventType.MODIFY,
				FileReadingMessageSource.WatchEventType.DELETE);
	}

}
