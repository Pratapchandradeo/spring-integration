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

import org.junit.jupiter.api.Test;

import org.springframework.messaging.support.GenericMessage;
import org.springframework.scheduling.support.SimpleTriggerContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class ActiveIdlePollingStrategyTests {

	@Test
	public void activePeriodAfterMessage() {
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(Duration.ofMillis(100), Duration.ofSeconds(5));
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant scheduled = Instant.parse("2026-01-01T00:00:00Z");
		Instant completion = scheduled.plusMillis(10);
		context.update(scheduled, scheduled, completion);

		Instant next = strategy.nextExecution(context, new GenericMessage<>("busy"));
		assertThat(next).isEqualTo(completion.plusMillis(100));
	}

	@Test
	public void idlePeriodAfterEmptyPoll() {
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(100, 5_000);
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant scheduled = Instant.parse("2026-01-01T00:00:00Z");
		Instant completion = scheduled.plusMillis(10);
		context.update(scheduled, scheduled, completion);

		Instant next = strategy.nextExecution(context, null);
		assertThat(next).isEqualTo(completion.plusSeconds(5));
	}

	@Test
	public void initialDelayUsedWhenNoPreviousSchedule() {
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(Duration.ofMillis(100), Duration.ofSeconds(5));
		strategy.setInitialDelay(Duration.ofSeconds(2));
		SimpleTriggerContext context = new SimpleTriggerContext();

		Instant before = Instant.now();
		Instant next = strategy.nextExecution(context, null);
		assertThat(next).isBetween(before.plusSeconds(2).minusMillis(50), Instant.now().plusSeconds(2).plusMillis(50));
		assertThat(strategy.getInitialDelay()).isEqualTo(Duration.ofSeconds(2));
	}

	@Test
	public void fixedRateUsesLastScheduledTime() {
		ActiveIdlePollingStrategy strategy = new ActiveIdlePollingStrategy(Duration.ofSeconds(1), Duration.ofSeconds(10));
		strategy.setFixedRate(true);
		SimpleTriggerContext context = new SimpleTriggerContext();
		Instant scheduled = Instant.parse("2026-01-01T00:00:00Z");
		context.update(scheduled, scheduled, scheduled.plusMillis(250));

		Instant next = strategy.nextExecution(context, new GenericMessage<>("busy"));
		assertThat(next).isEqualTo(scheduled.plusSeconds(1));
		assertThat(strategy.isFixedRate()).isTrue();
	}

	@Test
	public void rejectsNegativePeriods() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new ActiveIdlePollingStrategy(Duration.ofMillis(-1), Duration.ZERO));
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new ActiveIdlePollingStrategy(Duration.ZERO, Duration.ofMillis(-1)));
	}

}
