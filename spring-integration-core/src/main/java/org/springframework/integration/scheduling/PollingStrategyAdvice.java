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

import java.time.Instant;

import org.jspecify.annotations.Nullable;

import org.springframework.integration.aop.ReceiveMessageAdvice;
import org.springframework.messaging.Message;
import org.springframework.scheduling.Trigger;
import org.springframework.scheduling.TriggerContext;
import org.springframework.util.Assert;

/**
 * Bridges a {@link PollingStrategy} to both a {@link Trigger} and a
 * {@link ReceiveMessageAdvice}.
 * <p>
 * The first {@link #nextExecution(TriggerContext)} uses
 * {@link PollingStrategy#getInitialDelay()}. Subsequent calls delegate to
 * {@link PollingStrategy#nextExecution(TriggerContext, Message)} with the last
 * message returned from {@link #afterReceive(Message, Object)}.
 * <p>
 * This advice mutates schedule state based on the {@code receive()} result.
 * That only works if it runs on the poller thread. Do not configure a
 * poller {@code task-executor} when using a {@link PollingStrategy}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see PollingStrategy
 */
public class PollingStrategyAdvice implements ReceiveMessageAdvice, Trigger {

	private final PollingStrategy pollingStrategy;

	private volatile @Nullable TriggerContext triggerContext;

	private volatile @Nullable Message<?> lastMessage;

	/**
	 * Construct an advice for the given strategy.
	 * @param pollingStrategy the strategy to adapt; must not be {@code null}.
	 */
	public PollingStrategyAdvice(PollingStrategy pollingStrategy) {
		Assert.notNull(pollingStrategy, "'pollingStrategy' must not be null");
		this.pollingStrategy = pollingStrategy;
	}

	/**
	 * Return the adapted strategy.
	 * @return the strategy.
	 */
	public PollingStrategy getPollingStrategy() {
		return this.pollingStrategy;
	}

	@Override
	public boolean beforeReceive(Object source) {
		return this.pollingStrategy.beforeReceive(this.triggerContext, source);
	}

	@Override
	public @Nullable Message<?> afterReceive(@Nullable Message<?> result, Object source) {
		Message<?> message = this.pollingStrategy.afterReceive(this.triggerContext, result, source);
		this.lastMessage = message;
		return message;
	}

	@Override
	public @Nullable Instant nextExecution(TriggerContext triggerContext) {
		this.triggerContext = triggerContext;
		if (triggerContext.lastScheduledExecution() == null) {
			return triggerContext.getClock().instant().plus(this.pollingStrategy.getInitialDelay());
		}
		return this.pollingStrategy.nextExecution(triggerContext, this.lastMessage);
	}

}
