/*
 * Copyright 2002-present the original author or authors.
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

package org.springframework.integration.aggregator;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import org.junit.jupiter.api.Test;

import org.springframework.integration.expression.ValueExpression;
import org.springframework.integration.store.SimpleMessageStore;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.support.locks.DefaultLockRegistry;
import org.springframework.integration.support.locks.LockRegistry;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.integration.util.UUIDConverter;
import org.springframework.messaging.Message;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Lock-identity tests for {@link AbstractCorrelatingMessageHandler}.
 *
 * @since 7.2
 */
public class AbstractCorrelatingMessageHandlerLockKeyTests implements TestApplicationContextAware {

	@Test
	public void simpleStoreDerivesCanonicalLockKeysOnInit() {
		AggregatingMessageHandler handler = handler(new SimpleMessageStore());
		handler.afterPropertiesSet();
		assertThat((Boolean) TestUtils.getPropertyValue(handler, "convertGroupIdToUuidLockKey")).isFalse();
	}

	@Test
	public void inboundAndForceCompleteShareCanonicalStringKey() {
		RecordingLockRegistry registry = new RecordingLockRegistry();
		AggregatingMessageHandler handler = handler(new SimpleMessageStore());
		handler.setLockRegistry(registry);
		handler.setReleaseStrategy(group -> false);
		handler.afterPropertiesSet();

		handler.handleMessage(message("foo", "foo"));
		handler.forceComplete(handler.getMessageStore().getMessageGroup("foo"));

		assertThat(registry.obtained).containsExactly("foo", "foo");
	}

	@Test
	public void primitiveCorrelationIdCanonicalizesToString() {
		RecordingLockRegistry registry = new RecordingLockRegistry();
		AggregatingMessageHandler handler = handler(new SimpleMessageStore());
		handler.setLockRegistry(registry);
		handler.setCorrelationStrategy(message -> message.getHeaders().get("cid"));
		handler.setReleaseStrategy(group -> false);
		handler.afterPropertiesSet();

		handler.handleMessage(MessageBuilder.withPayload("p").setHeader("cid", 1).build());
		handler.forceComplete(handler.getMessageStore().getMessageGroup(1));

		assertThat(registry.obtained).containsExactly("1", "1");
	}

	@Test
	public void serializableCorrelationIdUsesUuid() {
		RecordingLockRegistry registry = new RecordingLockRegistry();
		CustomKey key = new CustomKey("x");
		AggregatingMessageHandler handler = handler(new SimpleMessageStore());
		handler.setLockRegistry(registry);
		handler.setCorrelationStrategy(message -> key);
		handler.setReleaseStrategy(group -> false);
		handler.afterPropertiesSet();

		handler.handleMessage(MessageBuilder.withPayload("p").build());
		handler.forceComplete(handler.getMessageStore().getMessageGroup(key));

		String expected = UUIDConverter.getUUID(key).toString();
		assertThat(registry.obtained).containsExactly(expected, expected);
	}

	@Test
	public void forcedUuidConversionUsesHistoricalKeys() {
		RecordingLockRegistry registry = new RecordingLockRegistry();
		AggregatingMessageHandler handler = handler(new SimpleMessageStore());
		handler.setLockRegistry(registry);
		handler.setConvertGroupIdToUuidLockKey(true);
		handler.setReleaseStrategy(group -> false);
		handler.afterPropertiesSet();

		handler.handleMessage(message("foo", "foo"));
		handler.forceComplete(handler.getMessageStore().getMessageGroup("foo"));

		String expected = UUIDConverter.getUUID("foo").toString();
		assertThat(registry.obtained).containsExactly(expected, expected);
	}

	@Test
	public void scheduledExpiryFutureIsCancelledOnNextInbound() {
		ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
		scheduler.afterPropertiesSet();
		try {
			AggregatingMessageHandler handler = handler(new SimpleMessageStore());
			handler.setReleaseStrategy(group -> false);
			handler.setGroupTimeoutExpression(new ValueExpression<>(10000L));
			handler.setTaskScheduler(scheduler);
			handler.afterPropertiesSet();

			handler.handleMessage(message("foo", "foo"));
			Map<String, ScheduledFuture<?>> futures = handler.getExpireGroupScheduledFutures();
			assertThat(futures).containsKey("foo");
			ScheduledFuture<?> scheduled = futures.get("foo");
			assertThat(scheduled != null).isTrue();

			handler.handleMessage(message("bar", "foo"));
			assertThat(scheduled.isCancelled()).isTrue();
			assertThat(futures.get("foo") != scheduled).isTrue();
		}
		finally {
			scheduler.destroy();
		}
	}

	@Test
	public void inboundAndReaperDoNotInterleaveOnSameToken() throws Exception {
		HoldingLockRegistry registry = new HoldingLockRegistry();
		AggregatingMessageHandler handler = handler(new SimpleMessageStore());
		handler.setLockRegistry(registry);
		handler.setReleaseStrategy(group -> false);
		handler.afterPropertiesSet();

		handler.handleMessage(message("foo", "foo"));
		CountDownLatch reaperStarted = new CountDownLatch(1);
		Thread reaper = new Thread(() -> {
			reaperStarted.countDown();
			handler.forceComplete(handler.getMessageStore().getMessageGroup("foo"));
		});
		reaper.start();
		assertThat(reaperStarted.await(2, TimeUnit.SECONDS)).isTrue();
		handler.handleMessage(message("bar", "foo"));
		reaper.join(2000);
		assertThat(registry.maxHolders.get()).isEqualTo(1);
		assertThat(registry.obtainedKeys).containsOnly("foo");
	}

	private static AggregatingMessageHandler handler(SimpleMessageStore store) {
		AggregatingMessageHandler handler =
				new AggregatingMessageHandler(new DefaultAggregatingMessageGroupProcessor(), store);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		return handler;
	}

	private static Message<String> message(String payload, Object correlationId) {
		return MessageBuilder.withPayload(payload).setCorrelationId(correlationId).build();
	}

	@SuppressWarnings("serial")
	private record CustomKey(String value) implements Serializable {
	}

	private static final class RecordingLockRegistry implements LockRegistry<Lock> {

		private final DefaultLockRegistry delegate = new DefaultLockRegistry();

		private final List<Object> obtained = new ArrayList<>();

		@Override
		public Lock obtain(Object lockKey) {
			this.obtained.add(lockKey);
			return this.delegate.obtain(lockKey);
		}

	}

	private static final class HoldingLockRegistry implements LockRegistry<Lock> {

		private final Map<Object, HoldingLock> locks = new java.util.concurrent.ConcurrentHashMap<>();

		private final List<Object> obtainedKeys = new ArrayList<>();

		private final AtomicInteger maxHolders = new AtomicInteger();

		@Override
		public Lock obtain(Object lockKey) {
			this.obtainedKeys.add(lockKey);
			return this.locks.computeIfAbsent(lockKey, key -> new HoldingLock(this.maxHolders));
		}

	}

	private static final class HoldingLock extends ReentrantLock {

		private static final long serialVersionUID = 1L;

		private final AtomicInteger holders = new AtomicInteger();

		private final AtomicInteger maxHolders;

		HoldingLock(AtomicInteger maxHolders) {
			this.maxHolders = maxHolders;
		}

		@Override
		public void lockInterruptibly() throws InterruptedException {
			super.lockInterruptibly();
			this.maxHolders.accumulateAndGet(this.holders.incrementAndGet(), Math::max);
		}

		@Override
		public void unlock() {
			this.holders.decrementAndGet();
			super.unlock();
		}

	}

}
