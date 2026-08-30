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
import java.io.IOException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.file.FileHeaders;
import org.springframework.integration.file.inbound.FileReadingMessageSource;
import org.springframework.integration.file.inbound.FileWatchingMessageProducer;
import org.springframework.messaging.Message;
import org.springframework.messaging.PollableChannel;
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
class FileWatchingDslTests {

	@TempDir
	static File tmpDir;

	@Autowired
	private PollableChannel watchResult;

	@Test
	void messageDrivenAdapterDeliversWithoutPoller() throws IOException {
		File created = File.createTempFile("dsl", ".txt", tmpDir);
		Message<?> message = receive();
		assertThat(message).isNotNull();
		assertThat(((File) message.getPayload()).getName()).isEqualTo(created.getName());
		assertThat(message.getHeaders().get(FileHeaders.WATCH_EVENT))
				.isIn(FileWatchingMessageProducer.WATCH_EVENT_INITIAL, FileReadingMessageSource.WatchEventType.CREATE.name());
	}

	private Message<?> receive() {
		long deadline = System.currentTimeMillis() + 5000;
		Message<?> message = null;
		while (message == null && System.currentTimeMillis() < deadline) {
			message = this.watchResult.receive(100);
		}
		return message;
	}

	@Configuration
	@EnableIntegration
	static class Config {

		@Bean
		public IntegrationFlow watchFlow() {
			return IntegrationFlow
					.from(Files.messageDrivenInboundAdapter(tmpDir)
							.scanExistingFiles(true)
							.watchEvents(FileReadingMessageSource.WatchEventType.CREATE)
							.autoCreateDirectory(true))
					.channel(watchResult())
					.get();
		}

		@Bean
		public PollableChannel watchResult() {
			return new QueueChannel();
		}

	}

}
