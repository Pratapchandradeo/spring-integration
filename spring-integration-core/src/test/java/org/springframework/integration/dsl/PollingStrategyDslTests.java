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

package org.springframework.integration.dsl;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.core.MessageSource;
import org.springframework.integration.scheduling.PollingStrategy;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.GenericMessage;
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
public class PollingStrategyDslTests {

	@Autowired
	private PollableChannel output;

	@Test
	void flowReceivesUsingStrategy() {
		assertThat(this.output.receive(10_000)).isNotNull();
	}

	@Configuration
	@EnableIntegration
	public static class Config {

		@Bean
		public PollingStrategy dslStrategy() {
			return (triggerContext, lastMessage) -> Instant.now().plusMillis(20);
		}

		@Bean
		public IntegrationFlow strategyFlow(PollingStrategy dslStrategy) {
			return IntegrationFlow.from((MessageSource<String>) () -> new GenericMessage<>("dsl"),
							e -> e.poller(Pollers.strategy(dslStrategy).maxMessagesPerPoll(1)))
					.channel(output())
					.get();
		}

		@Bean
		public PollableChannel output() {
			return new QueueChannel();
		}

	}

}
