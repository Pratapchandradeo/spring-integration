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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @since 7.2
 */
public class SagaTimeoutTests {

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
	void handlerTimeoutCompensatesPendingSaga() throws Exception {
		QueueChannel compensation = new QueueChannel();
		org.springframework.beans.factory.support.StaticListableBeanFactory beanFactory =
				new org.springframework.beans.factory.support.StaticListableBeanFactory();
		beanFactory.addBean("cancelOrder", compensation);
		this.sagaOperations.setBeanFactory(beanFactory);

		SagaMessageHandler handler = new SagaMessageHandler();
		handler.setSagaService(this.sagaService);
		handler.setSagaOperations(this.sagaOperations);
		handler.setCompensationChannelName("cancelOrder");
		handler.setTimeout(50L);
		handler.setBeanFactory(org.mockito.Mockito.mock(BeanFactory.class));
		handler.setOutputChannel(new QueueChannel());
		handler.afterPropertiesSet();

		QueueChannel output = new QueueChannel();
		handler.setOutputChannel(output);
		handler.handleMessage(new GenericMessage<>("order"));
		Message<?> started = output.receive(0);
		assertThat(started).isNotNull();
		String sagaId = org.springframework.integration.StaticMessageHeaderAccessor.getSagaId(started);
		assertThat(this.sagaService.get(sagaId).getStatus()).isEqualTo(SagaStatus.PENDING);

		CountDownLatch latch = new CountDownLatch(1);
		for (int i = 0; i < 40 && this.sagaService.get(sagaId).getStatus() == SagaStatus.PENDING; i++) {
			if (compensation.receive(50) != null) {
				latch.countDown();
				break;
			}
		}
		assertThat(this.sagaService.get(sagaId).getStatus()).isIn(SagaStatus.COMPENSATED, SagaStatus.COMPENSATING);
		assertThat(latch.getCount() == 0 || compensation.receive(500) != null ||
				this.sagaService.get(sagaId).getStatus() == SagaStatus.COMPENSATED).isTrue();
	}

	@Test
	void waitForCompensatedStatus() throws Exception {
		this.sagaService.begin("to", null);
		this.sagaService.addStep("to",
				new SagaStep(null, null, new GenericMessage<>("x")));
		CountDownLatch latch = new CountDownLatch(1);
		this.sagaService.scheduleTimeout("to", 40, (id) -> {
			this.sagaOperations.compensate(id);
			latch.countDown();
		});
		assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
		assertThat(this.sagaService.get("to").getStatus()).isEqualTo(SagaStatus.COMPENSATED);
	}

	@Test
	void operationsCompensateAfterCompleteIsNoOp() {
		this.sagaService.begin("done", null);
		this.sagaService.addStep("done", new SagaStep(null, null, new GenericMessage<>("x")));
		this.sagaService.complete("done");
		this.sagaOperations.compensate("done");
		assertThat(this.sagaService.get("done").getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	@Test
	void startAfterStopAllowsHandlerTimeoutsAgain() throws Exception {
		this.sagaService.stop();
		this.sagaService.start();
		this.sagaService.begin("again", null);
		CountDownLatch latch = new CountDownLatch(1);
		this.sagaService.scheduleTimeout("again", 20, (id) -> {
			this.sagaOperations.compensate(id);
			latch.countDown();
		});
		assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
		assertThat(this.sagaService.get("again").getStatus()).isEqualTo(SagaStatus.COMPENSATED);
	}

}
