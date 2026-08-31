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

package org.springframework.integration.scheduling;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import org.springframework.aop.framework.ProxyFactory;
import org.springframework.integration.core.MessageSource;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.scheduling.TriggerContext;
import org.springframework.scheduling.support.SimpleTriggerContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class PollingStrategyTests {

	@Test
	public void initialDelayUsedOnFirstSchedule() {
		Duration initialDelay = Duration.ofMillis(250);
		PollingStrategy strategy = new PollingStrategy() {

			@Override
			public Instant nextExecution(TriggerContext triggerContext, Message<?> lastMessage) {
				throw new AssertionError("nextExecution must not be called for the first schedule");
			}

			@Override
			public Duration getInitialDelay() {
				return initialDelay;
			}

		};
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant before = Instant.now();
		Instant first = advice.nextExecution(context);
		assertThat(first).isNotNull();
		assertThat(first).isBetween(before.plus(initialDelay).minusMillis(50),
				Instant.now().plus(initialDelay).plusMillis(50));
	}

	@Test
	public void lastMessageForwardedToSubsequentSchedule() {
		AtomicReference<Message<?>> seen = new AtomicReference<>();
		PollingStrategy strategy = (triggerContext, lastMessage) -> {
			seen.set(lastMessage);
			return Instant.now().plusMillis(10);
		};
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant first = advice.nextExecution(context);
		assertThat(first).isNotNull();

		Message<String> message = new GenericMessage<>("payload");
		advice.afterReceive(message, new Object());
		context.update(first, first, Instant.now());

		assertThat(advice.nextExecution(context)).isNotNull();
		assertThat(seen.get()).isSameAs(message);
	}

	@Test
	public void nullResultForwardedAsNullLastMessage() {
		AtomicReference<Message<?>> seen = new AtomicReference<>(new GenericMessage<>("sentinel"));
		PollingStrategy strategy = (triggerContext, lastMessage) -> {
			seen.set(lastMessage);
			return Instant.now().plusMillis(10);
		};
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant first = advice.nextExecution(context);
		advice.afterReceive(null, new Object());
		context.update(first, first, Instant.now());

		assertThat(advice.nextExecution(context)).isNotNull();
		assertThat(seen.get()).isNull();
	}

	@Test
	public void beforeReceiveFalseSkipsSource() {
		AtomicBoolean received = new AtomicBoolean();
		PollingStrategy strategy = new PollingStrategy() {

			@Override
			public boolean beforeReceive(TriggerContext triggerContext, Object source) {
				return false;
			}

			@Override
			public Instant nextExecution(TriggerContext triggerContext, Message<?> lastMessage) {
				return Instant.now();
			}

		};
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		MessageSource<Object> source = () -> {
			received.set(true);
			return new GenericMessage<>("should-not-receive");
		};
		@SuppressWarnings("unchecked")
		MessageSource<Object> proxy = (MessageSource<Object>) advisedSource(source, advice);

		assertThat(proxy.receive()).isNull();
		assertThat(received.get()).isFalse();
	}

	@Test
	public void afterReceiveCanReplaceMessage() {
		PollingStrategy strategy = new PollingStrategy() {

			@Override
			public Message<?> afterReceive(TriggerContext triggerContext, Message<?> result, Object source) {
				return new GenericMessage<>("replaced");
			}

			@Override
			public Instant nextExecution(TriggerContext triggerContext, Message<?> lastMessage) {
				return Instant.now();
			}

		};
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		MessageSource<Object> source = () -> new GenericMessage<>("original");
		@SuppressWarnings("unchecked")
		MessageSource<Object> proxy = (MessageSource<Object>) advisedSource(source, advice);

		Message<?> received = proxy.receive();
		assertThat(received).isNotNull();
		assertThat(received.getPayload()).isEqualTo("replaced");
	}

	@Test
	public void afterReceiveCanDiscardMessage() {
		PollingStrategy strategy = new PollingStrategy() {

			@Override
			public Message<?> afterReceive(TriggerContext triggerContext, Message<?> result, Object source) {
				return null;
			}

			@Override
			public Instant nextExecution(TriggerContext triggerContext, Message<?> lastMessage) {
				return Instant.now();
			}

		};
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		MessageSource<Object> source = () -> new GenericMessage<>("original");
		@SuppressWarnings("unchecked")
		MessageSource<Object> proxy = (MessageSource<Object>) advisedSource(source, advice);

		assertThat(proxy.receive()).isNull();
	}

	@Test
	public void nextExecutionNullStopsScheduling() {
		PollingStrategy strategy = (triggerContext, lastMessage) -> null;
		PollingStrategyAdvice advice = new PollingStrategyAdvice(strategy);
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant first = advice.nextExecution(context);
		context.update(first, first, Instant.now());
		assertThat(advice.nextExecution(context)).isNull();
	}

	private static MessageSource<?> advisedSource(MessageSource<?> source, PollingStrategyAdvice advice) {
		ProxyFactory proxyFactory = new ProxyFactory(source);
		proxyFactory.addAdvice(advice);
		return (MessageSource<?>) proxyFactory.getProxy();
	}

}
