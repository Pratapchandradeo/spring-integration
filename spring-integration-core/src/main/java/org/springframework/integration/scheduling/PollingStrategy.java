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

import org.jspecify.annotations.Nullable;

import org.springframework.messaging.Message;
import org.springframework.scheduling.TriggerContext;

/**
 * A strategy that decides both the next poll time and the before/after
 * {@code receive()} hooks for a polling endpoint.
 * <p>
 * Unlike a plain {@link org.springframework.scheduling.Trigger},
 * {@link #nextExecution(TriggerContext, Message)} also sees the last poll result,
 * so the interval can change based on whether a message was produced.
 * <p>
 * When a {@code PollingStrategy} is configured on a poller, the framework
 * installs a {@link PollingStrategyAdvice} as both the trigger and a
 * {@link org.springframework.integration.aop.ReceiveMessageAdvice}.
 * A {@code PollingStrategy} and a {@link org.springframework.scheduling.Trigger}
 * are mutually exclusive.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see PollingStrategyAdvice
 * @see ActiveIdlePollingStrategy
 */
@FunctionalInterface
public interface PollingStrategy {

	/**
	 * Called before {@code receive()}. Returning {@code false} skips this poll
	 * (the source is not invoked).
	 * @param triggerContext the current trigger context; may be {@code null}
	 * before the first schedule.
	 * @param source the {@code MessageSource} or {@code PollableChannel}.
	 * @return {@code true} to proceed (default).
	 */
	default boolean beforeReceive(@Nullable TriggerContext triggerContext, Object source) {
		return true;
	}

	/**
	 * Called after {@code receive()} (or after a skipped poll, with a {@code null}
	 * result). The returned message is what the endpoint continues with;
	 * {@code null} discards the result.
	 * @param triggerContext the current trigger context; may be {@code null}
	 * before the first schedule.
	 * @param result the received message, or {@code null}.
	 * @param source the {@code MessageSource} or {@code PollableChannel}.
	 * @return the message to process, or {@code null} to discard.
	 */
	default @Nullable Message<?> afterReceive(@Nullable TriggerContext triggerContext, @Nullable Message<?> result,
			Object source) {

		return result;
	}

	/**
	 * Determine the next execution time using the last poll result.
	 * @param triggerContext the current trigger context; never {@code null}
	 * after the first schedule.
	 * @param lastMessage the last message returned from
	 * {@link #afterReceive(TriggerContext, Message, Object)}, or {@code null}
	 * if the previous poll was empty or discarded.
	 * @return the next execution instant, or {@code null} to stop scheduling.
	 */
	@Nullable
	Instant nextExecution(TriggerContext triggerContext, @Nullable Message<?> lastMessage);

	/**
	 * The delay before the first poll.
	 * @return the initial delay; never {@code null}.
	 */
	default Duration getInitialDelay() {
		return Duration.ZERO;
	}

}
