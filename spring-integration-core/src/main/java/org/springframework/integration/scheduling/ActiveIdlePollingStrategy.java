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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import org.jspecify.annotations.Nullable;

import org.springframework.messaging.Message;
import org.springframework.scheduling.TriggerContext;
import org.springframework.util.Assert;

/**
 * A {@link PollingStrategy} that polls at one rate when the previous poll
 * returned a message and another when it did not.
 * <p>
 * This is the strategy equivalent of pairing a
 * {@link org.springframework.integration.util.DynamicPeriodicTrigger} with a
 * {@link org.springframework.integration.aop.SimpleActiveIdleReceiveMessageAdvice}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see PollingStrategy
 * @see org.springframework.integration.aop.SimpleActiveIdleReceiveMessageAdvice
 */
public class ActiveIdlePollingStrategy implements PollingStrategy {

	private volatile Duration activePollPeriod;

	private volatile Duration idlePollPeriod;

	private volatile Duration initialDelay = Duration.ZERO;

	private volatile boolean fixedRate;

	/**
	 * Create a strategy with the given periods in milliseconds.
	 * @param activePollPeriod the period after a message was received; must not be negative.
	 * @param idlePollPeriod the period after an empty poll; must not be negative.
	 */
	public ActiveIdlePollingStrategy(long activePollPeriod, long idlePollPeriod) {
		this(Duration.ofMillis(activePollPeriod), Duration.ofMillis(idlePollPeriod));
	}

	/**
	 * Create a strategy with the given periods.
	 * @param activePollPeriod the period after a message was received; must not be {@code null} or negative.
	 * @param idlePollPeriod the period after an empty poll; must not be {@code null} or negative.
	 */
	public ActiveIdlePollingStrategy(Duration activePollPeriod, Duration idlePollPeriod) {
		Assert.notNull(activePollPeriod, "'activePollPeriod' must not be null");
		Assert.notNull(idlePollPeriod, "'idlePollPeriod' must not be null");
		Assert.isTrue(!activePollPeriod.isNegative(), "'activePollPeriod' must not be negative");
		Assert.isTrue(!idlePollPeriod.isNegative(), "'idlePollPeriod' must not be negative");
		this.activePollPeriod = activePollPeriod;
		this.idlePollPeriod = idlePollPeriod;
	}

	/**
	 * Set the period used after a message is received.
	 * @param activePollPeriod the period; must not be {@code null} or negative.
	 */
	public void setActivePollPeriod(Duration activePollPeriod) {
		Assert.notNull(activePollPeriod, "'activePollPeriod' must not be null");
		Assert.isTrue(!activePollPeriod.isNegative(), "'activePollPeriod' must not be negative");
		this.activePollPeriod = activePollPeriod;
	}

	/**
	 * Set the period used after an empty poll.
	 * @param idlePollPeriod the period; must not be {@code null} or negative.
	 */
	public void setIdlePollPeriod(Duration idlePollPeriod) {
		Assert.notNull(idlePollPeriod, "'idlePollPeriod' must not be null");
		Assert.isTrue(!idlePollPeriod.isNegative(), "'idlePollPeriod' must not be negative");
		this.idlePollPeriod = idlePollPeriod;
	}

	/**
	 * Set the delay before the first poll. Defaults to zero.
	 * @param initialDelay the initial delay; must not be {@code null} or negative.
	 */
	public void setInitialDelay(Duration initialDelay) {
		Assert.notNull(initialDelay, "'initialDelay' must not be null");
		Assert.isTrue(!initialDelay.isNegative(), "'initialDelay' must not be negative");
		this.initialDelay = initialDelay;
	}

	/**
	 * Specify whether the interval is measured between scheduled start times
	 * ({@code true}) rather than between completion times ({@code false}, the default).
	 * @param fixedRate the fixed-rate flag.
	 */
	public void setFixedRate(boolean fixedRate) {
		this.fixedRate = fixedRate;
	}

	/**
	 * Return the period used after a message is received.
	 * @return the active period.
	 */
	public Duration getActivePollPeriod() {
		return this.activePollPeriod;
	}

	/**
	 * Return the period used after an empty poll.
	 * @return the idle period.
	 */
	public Duration getIdlePollPeriod() {
		return this.idlePollPeriod;
	}

	@Override
	public Duration getInitialDelay() {
		return this.initialDelay;
	}

	/**
	 * Return whether this strategy uses fixed-rate scheduling.
	 * @return the fixed-rate flag.
	 */
	public boolean isFixedRate() {
		return this.fixedRate;
	}

	@Override
	public @Nullable Instant nextExecution(TriggerContext triggerContext, @Nullable Message<?> lastMessage) {
		Duration duration = lastMessage == null ? this.idlePollPeriod : this.activePollPeriod;
		Instant lastScheduled = triggerContext.lastScheduledExecution();
		Clock clock = triggerContext.getClock();
		if (lastScheduled == null) {
			return clock.instant().plus(this.initialDelay);
		}
		else if (this.fixedRate) {
			return lastScheduled.plus(duration);
		}
		Instant lastCompletion = triggerContext.lastCompletion();
		if (lastCompletion == null) {
			return clock.instant().plus(duration);
		}
		return lastCompletion.plus(duration);
	}

}
