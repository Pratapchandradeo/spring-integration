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

package org.springframework.integration.config;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.annotation.InboundChannelAdapter;
import org.springframework.integration.annotation.Poller;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.scheduling.PollingStrategy;
import org.springframework.messaging.Message;
import org.springframework.messaging.PollableChannel;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
@SpringJUnitConfig(PollingStrategyAnnotationTests.Config.class)
@DirtiesContext
public class PollingStrategyAnnotationTests {

	@Autowired
	private PollableChannel out;

	@Test
	void inboundAdapterUsesPollingStrategy() {
		Message<?> message = this.out.receive(10_000);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo("foo");
	}

	@Test
	void pollingStrategyAndFixedDelayAreRejected() {
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(() -> new AnnotationConfigApplicationContext(ConflictingConfig.class).close())
				.withMessageContaining("mutually exclusive");
	}

	@Configuration
	@EnableIntegration
	public static class Config {

		@Bean
		public PollingStrategy annotationStrategy() {
			return (triggerContext, lastMessage) -> Instant.now().plusMillis(20);
		}

		@Bean
		public PollableChannel out() {
			return new QueueChannel();
		}

		@InboundChannelAdapter(channel = "out", poller = @Poller(pollingStrategy = "annotationStrategy"))
		public String source() {
			return "foo";
		}

	}

	@Configuration
	@EnableIntegration
	public static class ConflictingConfig {

		@Bean
		public PollingStrategy annotationStrategy() {
			return (triggerContext, lastMessage) -> Instant.now().plusMillis(20);
		}

		@Bean
		public PollableChannel out() {
			return new QueueChannel();
		}

		@InboundChannelAdapter(channel = "out",
				poller = @Poller(pollingStrategy = "annotationStrategy", fixedDelay = "1000"))
		public String source() {
			return "foo";
		}

	}

}
