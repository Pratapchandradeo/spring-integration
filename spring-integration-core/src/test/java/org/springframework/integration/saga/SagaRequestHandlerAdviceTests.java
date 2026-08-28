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

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.mock;

/**
 * @since 7.2
 */
public class SagaRequestHandlerAdviceTests {

	private InMemorySagaService sagaService;

	private DefaultSagaOperations sagaOperations;

	@BeforeEach
	void setup() {
		this.sagaService = new InMemorySagaService();
		this.sagaService.start();
		this.sagaOperations = new DefaultSagaOperations(this.sagaService);
	}

	@AfterEach
	void tearDown() {
		this.sagaService.stop();
	}

	@Test
	void autoCompleteOnSuccessfulInitiator() {
		AbstractReplyProducingMessageHandler handler = handler((String payload) -> payload + "-ok");
		advise(handler, new SagaRequestHandlerAdvice()
				.setPropagation(SagaPropagation.REQUIRED)
				.setCompletionMode(SagaCompletionMode.AUTO));
		QueueChannel output = new QueueChannel();
		handler.setOutputChannel(output);
		handler.handleMessage(new GenericMessage<>("order"));
		Message<?> reply = output.receive(0);
		assertThat(reply).isNotNull();
		String sagaId = (String) reply.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID);
		assertThat(sagaId).isNotNull();
		assertThat(this.sagaService.get(sagaId).getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	@Test
	void compensateOnFailureSendsCompensationForCompletedSteps() {
		QueueChannel cancelOrder = new QueueChannel();
		DirectChannel cancelOrderChannel = new DirectChannel();
		cancelOrderChannel.subscribe(cancelOrder::send);
		this.sagaOperations = operationsWithChannels(cancelOrderChannel);

		List<String> calls = new ArrayList<>();
		AbstractReplyProducingMessageHandler first = handler((String payload) -> {
			calls.add("order");
			return payload;
		});
		advise(first, new SagaRequestHandlerAdvice()
				.setPropagation(SagaPropagation.REQUIRED)
				.setCompletionMode(SagaCompletionMode.MANUAL)
				.setCompensationChannelName("cancelOrder"));

		AbstractReplyProducingMessageHandler second = handler((String payload) -> {
			calls.add("credit");
			throw new IllegalStateException("credit failed");
		});
		advise(second, new SagaRequestHandlerAdvice()
				.setPropagation(SagaPropagation.MANDATORY)
				.setCompletionMode(SagaCompletionMode.MANUAL)
				.setCompensationChannelName("refundCredit"));

		QueueChannel afterFirst = new QueueChannel();
		first.setOutputChannel(afterFirst);
		first.handleMessage(new GenericMessage<>("order"));
		Message<?> mid = afterFirst.receive(0);
		assertThat(mid).isNotNull();

		second.setOutputChannel(new QueueChannel());
		assertThatExceptionOfType(Exception.class)
				.isThrownBy(() -> second.handleMessage(mid))
				.withStackTraceContaining("credit failed");

		assertThat(calls).containsExactly("order", "credit");
		Message<?> compensation = cancelOrder.receive(0);
		assertThat(compensation).isNotNull();
		assertThat(compensation.getPayload()).isEqualTo("order");
		String sagaId = (String) mid.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID);
		assertThat(this.sagaService.get(sagaId).getStatus()).isEqualTo(SagaStatus.COMPENSATED);
	}

	@Test
	void manualCompleteViaActionHandler() {
		SagaContext context = this.sagaService.begin("manual", null);
		SagaActionMessageHandler complete = new SagaActionMessageHandler(SagaAction.COMPLETE);
		complete.setSagaService(this.sagaService);
		complete.setSagaOperations(this.sagaOperations);
		complete.setBeanFactory(mock(BeanFactory.class));
		complete.setOutputChannel(new QueueChannel());
		complete.afterPropertiesSet();
		complete.handleMessage(MessageBuilder.withPayload("done")
				.setHeader(IntegrationMessageHeaderAccessor.SAGA_ID, "manual")
				.build());
		assertThat(context.getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	private AbstractReplyProducingMessageHandler handler(java.util.function.Function<String, Object> function) {
		return new AbstractReplyProducingMessageHandler() {

			@Override
			protected Object handleRequestMessage(Message<?> message) {
				return function.apply((String) message.getPayload());
			}

		};
	}

	private void advise(AbstractReplyProducingMessageHandler handler, SagaRequestHandlerAdvice advice) {
		BeanFactory beanFactory = mock(BeanFactory.class);
		advice.setSagaService(this.sagaService);
		advice.setSagaOperations(this.sagaOperations);
		advice.setBeanFactory(beanFactory);
		advice.afterPropertiesSet();
		handler.setAdviceChain(java.util.List.of(advice));
		handler.setBeanFactory(beanFactory);
		handler.afterPropertiesSet();
	}

	private DefaultSagaOperations operationsWithChannels(DirectChannel cancelOrder) {
		org.springframework.beans.factory.support.StaticListableBeanFactory beanFactory =
				new org.springframework.beans.factory.support.StaticListableBeanFactory();
		beanFactory.addBean("cancelOrder", cancelOrder);
		DefaultSagaOperations operations = new DefaultSagaOperations(this.sagaService);
		operations.setBeanFactory(beanFactory);
		return operations;
	}

}
