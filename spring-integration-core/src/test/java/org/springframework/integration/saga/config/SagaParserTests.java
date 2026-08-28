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

package org.springframework.integration.saga.config;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.saga.SagaCompletionMode;
import org.springframework.integration.saga.SagaMessageHandler;
import org.springframework.integration.saga.SagaPropagation;
import org.springframework.integration.saga.SagaService;
import org.springframework.integration.saga.SagaStatus;
import org.springframework.integration.test.util.TestUtils;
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
public class SagaParserTests {

	@Autowired
	private BeanFactory beanFactory;

	@Autowired
	private MessageChannel sagaInput;

	@Autowired
	private PollableChannel sagaOutput;

	@Autowired
	private SagaService sagaService;

	@Test
	void parserWiresHandlerAttributes() {
		SagaMessageHandler handler = this.beanFactory.getBean("orderSaga.handler", SagaMessageHandler.class);
		assertThat(handler.getPropagation()).isEqualTo(SagaPropagation.REQUIRED);
		assertThat(handler.getCompletionMode()).isEqualTo(SagaCompletionMode.MANUAL);
		assertThat(TestUtils.<String>getPropertyValue(handler, "compensationChannelName")).isEqualTo("cancelOrder");
		assertThat(TestUtils.<Long>getPropertyValue(handler, "timeout")).isEqualTo(5000L);
	}

	@Test
	void xmlFlowStartsSagaAndSetsHeader() {
		this.sagaInput.send(new GenericMessage<>("order"));
		Message<?> result = this.sagaOutput.receive(10_000);
		assertThat(result).isNotNull();
		String sagaId = (String) result.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID);
		assertThat(sagaId).isNotNull();
		assertThat(this.sagaService.get(sagaId).getStatus()).isEqualTo(SagaStatus.PENDING);
		assertThat(this.sagaService.get(sagaId).getSteps()).hasSize(1);
	}

}
