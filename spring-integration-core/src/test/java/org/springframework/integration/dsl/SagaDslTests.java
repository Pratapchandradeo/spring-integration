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

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.saga.SagaPropagation;
import org.springframework.integration.saga.SagaService;
import org.springframework.integration.saga.SagaStatus;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
public class SagaDslTests {

	@Autowired
	@Qualifier("sagaFlow.input")
	private MessageChannel sagaFlowInput;

	@Autowired
	@Qualifier("sagaResult")
	private PollableChannel sagaResult;

	@Autowired
	private SagaService sagaService;

	@Test
	void dslStartsSagaAndCompletesIt() {
		this.sagaFlowInput.send(new GenericMessage<>("order"));
		Message<?> result = this.sagaResult.receive(10_000);
		assertThat(result).isNotNull();
		assertThat(result.getPayload()).isEqualTo("ORDER");
		String sagaId = (String) result.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID);
		assertThat(sagaId).isNotNull();
		assertThat(this.sagaService.get(sagaId).getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	@Configuration
	@EnableIntegration
	public static class Config {

		@Bean
		public PollableChannel sagaResult() {
			return new QueueChannel();
		}

		@Bean
		public IntegrationFlow sagaFlow() {
			return f -> f
					.saga(s -> s.propagation(SagaPropagation.REQUIRED))
					.<String, String>transform(String::toUpperCase)
					.sagaComplete()
					.channel(sagaResult());
		}

	}

}
