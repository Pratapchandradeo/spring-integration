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

package org.springframework.integration.endpoint;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import org.springframework.aop.framework.Advised;
import org.springframework.integration.aop.ReceiveMessageAdvice;
import org.springframework.integration.channel.FluxMessageChannel;
import org.springframework.integration.channel.NullChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.SourcePollingChannelAdapterFactoryBean;
import org.springframework.integration.core.MessageSource;
import org.springframework.integration.dsl.Pollers;
import org.springframework.integration.scheduling.ActiveIdlePollingStrategy;
import org.springframework.integration.scheduling.PollerMetadata;
import org.springframework.integration.scheduling.PollingStrategy;
import org.springframework.integration.scheduling.PollingStrategyAdvice;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.integration.test.util.TestUtils.TestApplicationContext;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.support.PeriodicTrigger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class PollingStrategyEndpointTests {

	private TestApplicationContext context;

	private ThreadPoolTaskScheduler scheduler;

	@BeforeEach
	void setup() {
		this.context = TestUtils.createTestApplicationContext();
		this.context.refresh();
		this.scheduler = new ThreadPoolTaskScheduler();
		this.scheduler.afterPropertiesSet();
	}

	@AfterEach
	void tearDown() {
		this.scheduler.destroy();
		this.context.close();
	}

	@Test
	void adapterPollsWithStrategyAndNoTrigger() throws Exception {
		CountDownLatch latch = new CountDownLatch(1);
		QueueChannel output = new QueueChannel();
		SourcePollingChannelAdapter adapter = adapter(() -> {
			latch.countDown();
			return new GenericMessage<>("foo");
		}, output);
		adapter.setPollingStrategy((triggerContext, lastMessage) -> Instant.now().plusMillis(20));
		adapter.afterPropertiesSet();
		assertThat(TestUtils.<Object>getPropertyValue(adapter, "trigger")).isInstanceOf(PollingStrategyAdvice.class);

		adapter.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(output.receive(10_000)).isNotNull();
		adapter.stop();
	}

	@Test
	void lastMessageIsVisibleToCustomStrategy() throws Exception {
		List<Object> seenPayloads = new ArrayList<>();
		CountDownLatch latch = new CountDownLatch(3);
		AtomicInteger count = new AtomicInteger();
		QueueChannel output = new QueueChannel();
		PollingStrategy strategy = (triggerContext, lastMessage) -> {
			seenPayloads.add(lastMessage != null ? lastMessage.getPayload() : null);
			return Instant.now().plusMillis(15);
		};
		SourcePollingChannelAdapter adapter = adapter(() -> {
			int n = count.incrementAndGet();
			latch.countDown();
			return n % 2 == 0 ? null : new GenericMessage<>("m" + n);
		}, output);
		adapter.setMaxMessagesPerPoll(1);
		adapter.setPollingStrategy(strategy);
		adapter.afterPropertiesSet();
		adapter.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		adapter.stop();
		assertThat(seenPayloads.size()).isGreaterThanOrEqualTo(2);
		assertThat(seenPayloads.get(0)).isEqualTo("m1");
		assertThat(seenPayloads.get(1)).isNull();
	}

	@Test
	void extraReceiveAdviceStillRuns() throws Exception {
		CountDownLatch latch = new CountDownLatch(1);
		AtomicInteger extraCalls = new AtomicInteger();
		QueueChannel output = new QueueChannel();
		SourcePollingChannelAdapter adapter = adapter(() -> {
			latch.countDown();
			return new GenericMessage<>("foo");
		}, output);
		adapter.setPollingStrategy((triggerContext, lastMessage) -> Instant.now().plusMillis(20));
		adapter.setAdviceChain(List.of(new ReceiveMessageAdvice() {

			@Override
			public boolean beforeReceive(Object source) {
				extraCalls.incrementAndGet();
				return true;
			}

			@Override
			public Message<?> afterReceive(Message<?> result, Object source) {
				return result;
			}

		}));
		adapter.afterPropertiesSet();
		adapter.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		adapter.stop();
		assertThat(extraCalls.get()).isGreaterThan(0);
		assertThat(adapter.getMessageSource()).isInstanceOf(Advised.class);
	}

	@Test
	void strategyAndExplicitTriggerAreRejected() {
		SourcePollingChannelAdapter adapter = adapter(() -> new GenericMessage<>("foo"), new NullChannel());
		adapter.setTrigger(new PeriodicTrigger(Duration.ofMillis(10)));
		adapter.setPollingStrategy((triggerContext, lastMessage) -> Instant.now());
		assertThatIllegalStateException()
				.isThrownBy(adapter::afterPropertiesSet)
				.withMessageContaining("mutually exclusive");
	}

	@Test
	void factoryBeanCopiesStrategy() throws Exception {
		PollerMetadata metadata = new PollerMetadata();
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(10, 20);
		metadata.setPollingStrategy(strategy);

		SourcePollingChannelAdapterFactoryBean factoryBean = new SourcePollingChannelAdapterFactoryBean();
		factoryBean.setBeanFactory(this.context.getBeanFactory());
		factoryBean.setBeanName("strategyAdapter");
		factoryBean.setSource(() -> new GenericMessage<>("foo"));
		factoryBean.setOutputChannel(new NullChannel());
		factoryBean.setPollerMetadata(metadata);
		factoryBean.setAutoStartup(false);
		factoryBean.afterPropertiesSet();

		SourcePollingChannelAdapter adapter = factoryBean.getObject();
		assertThat(adapter.getPollingStrategy()).isSameAs(strategy);
		adapter.afterPropertiesSet();
		assertThat(TestUtils.<Object>getPropertyValue(adapter, "trigger")).isInstanceOf(PollingStrategyAdvice.class);
	}

	@Test
	void pollingConsumerUsesStrategy() throws Exception {
		CountDownLatch latch = new CountDownLatch(1);
		QueueChannel input = new QueueChannel();
		input.send(new GenericMessage<>("foo"));
		AtomicReference<Message<?>> handled = new AtomicReference<>();
		PollingConsumer consumer = new PollingConsumer(input, message -> {
			handled.set(message);
			latch.countDown();
		});
		consumer.setBeanFactory(this.context.getBeanFactory());
		consumer.setTaskScheduler(this.scheduler);
		consumer.setPollingStrategy((triggerContext, lastMessage) -> Instant.now().plusMillis(20));
		consumer.afterPropertiesSet();
		consumer.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(handled.get()).isNotNull();
		assertThat(handled.get().getPayload()).isEqualTo("foo");
		consumer.stop();
	}

	@Test
	void dslStrategyProducesMetadataWithoutTrigger() {
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(Duration.ofMillis(10), Duration.ofMillis(20));
		PollerMetadata metadata = Pollers.strategy(strategy).maxMessagesPerPoll(1).getObject();
		assertThat(metadata.getPollingStrategy()).isSameAs(strategy);
		assertThat(metadata.getTrigger()).isNull();
	}

	@Test
	void dslDoesNotAllowStrategyAfterTrigger() {
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(10, 20);
		assertThatIllegalStateException()
				.isThrownBy(() -> Pollers.fixedDelay(100).pollingStrategy(strategy))
				.withMessageContaining("replaces the trigger");
	}

	@Test
	void maxMessagesPerPollUsesLastResult() throws Exception {
		List<Object> seen = new ArrayList<>();
		CountDownLatch scheduled = new CountDownLatch(1);
		AtomicInteger count = new AtomicInteger();
		PollingStrategy strategy = (triggerContext, lastMessage) -> {
			seen.add(lastMessage != null ? lastMessage.getPayload() : null);
			scheduled.countDown();
			return Instant.now().plusSeconds(5);
		};
		QueueChannel output = new QueueChannel();
		SourcePollingChannelAdapter adapter = adapter(() -> {
			int n = count.incrementAndGet();
			return n <= 2 ? new GenericMessage<>("m" + n) : null;
		}, output);
		adapter.setMaxMessagesPerPoll(2);
		adapter.setPollingStrategy(strategy);
		adapter.afterPropertiesSet();
		adapter.start();
		assertThat(scheduled.await(10, TimeUnit.SECONDS)).isTrue();
		adapter.stop();
		assertThat(seen).containsExactly("m2");
	}

	@Test
	void reactiveAdapterUsesStrategy() {
		FluxMessageChannel output = new FluxMessageChannel();
		SourcePollingChannelAdapter adapter = adapter(() -> new GenericMessage<>("reactive"), output);
		adapter.setPollingStrategy((triggerContext, lastMessage) -> Instant.now().plusMillis(20));
		adapter.afterPropertiesSet();
		adapter.start();
		StepVerifier.create(output)
				.expectNextMatches(message -> "reactive".equals(message.getPayload()))
				.thenCancel()
				.verify(Duration.ofSeconds(10));
		adapter.stop();
	}

	@Test
	void metadataRejectsTriggerAndStrategy() {
		PollerMetadata metadata = new PollerMetadata();
		metadata.setTrigger(new PeriodicTrigger(Duration.ofMillis(10)));
		assertThatIllegalStateException()
				.isThrownBy(() -> metadata.setPollingStrategy((triggerContext, lastMessage) -> Instant.now()))
				.withMessageContaining("mutually exclusive");
	}

	private SourcePollingChannelAdapter adapter(MessageSource<?> source, org.springframework.messaging.MessageChannel output) {
		SourcePollingChannelAdapter adapter = new SourcePollingChannelAdapter();
		adapter.setSource(source);
		adapter.setOutputChannel(output);
		adapter.setBeanFactory(this.context.getBeanFactory());
		adapter.setTaskScheduler(this.scheduler);
		return adapter;
	}

}
