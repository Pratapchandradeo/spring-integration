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

package org.springframework.integration.saga;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.IntegrationPatternType;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.mock;

/**
 * @since 7.2
 */
public class SagaMessageHandlerTests {

	private InMemorySagaService sagaService;

	private DefaultSagaOperations sagaOperations;

	private SagaMessageHandler handler;

	@BeforeEach
	void setup() {
		this.sagaService = new InMemorySagaService();
		this.sagaService.start();
		this.sagaOperations = new DefaultSagaOperations(this.sagaService);
		this.handler = new SagaMessageHandler();
		this.handler.setSagaService(this.sagaService);
		this.handler.setSagaOperations(this.sagaOperations);
		this.handler.setBeanFactory(mock(BeanFactory.class));
		this.handler.setOutputChannel(new QueueChannel());
		this.handler.afterPropertiesSet();
	}

	@AfterEach
	void tearDown() {
		this.sagaService.stop();
	}

	@Test
	void startsSagaAndSetsHeader() {
		Message<?> reply = handle(new GenericMessage<>("order"));
		assertThat(reply.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID)).isNotNull();
		String sagaId = StaticSagaId.get(reply);
		assertThat(this.sagaService.get(sagaId)).isNotNull();
		assertThat(this.sagaService.get(sagaId).getStatus()).isEqualTo(SagaStatus.PENDING);
		assertThat(this.handler.getComponentType()).isEqualTo("saga");
		assertThat(this.handler.getIntegrationPatternType()).isEqualTo(IntegrationPatternType.saga);
	}

	@Test
	void registersCompensationStep() {
		this.handler.setCompensationChannelName("cancelOrder");
		Message<?> reply = handle(new GenericMessage<>("order"));
		String sagaId = StaticSagaId.get(reply);
		assertThat(this.sagaService.get(sagaId).getSteps()).hasSize(1);
		assertThat(this.sagaService.get(sagaId).getSteps().get(0).getCompensationChannelName())
				.isEqualTo("cancelOrder");
	}

	@Test
	void mandatoryWithoutSagaFails() {
		this.handler.setPropagation(SagaPropagation.MANDATORY);
		assertThatExceptionOfType(Exception.class)
				.isThrownBy(() -> handle(new GenericMessage<>("order")))
				.withStackTraceContaining("MANDATORY");
	}

	@Test
	void joinsExistingSaga() {
		SagaContext existing = this.sagaService.begin("existing", null);
		Message<?> request = MessageBuilder.withPayload("order")
				.setHeader(IntegrationMessageHeaderAccessor.SAGA_ID, existing.getSagaId())
				.build();
		Message<?> reply = handle(request);
		assertThat(reply.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID)).isEqualTo("existing");
		assertThat(this.sagaService.get("existing").getStatus()).isEqualTo(SagaStatus.PENDING);
	}

	private Message<?> handle(Message<?> request) {
		QueueChannel output = new QueueChannel();
		this.handler.setOutputChannel(output);
		this.handler.handleMessage(request);
		return output.receive(0);
	}

	private static final class StaticSagaId {

		private StaticSagaId() {
		}

		private static String get(Message<?> message) {
			return message.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID, String.class);
		}

	}

}
