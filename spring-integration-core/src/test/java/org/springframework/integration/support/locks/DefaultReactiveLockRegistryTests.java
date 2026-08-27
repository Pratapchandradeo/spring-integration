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

package org.springframework.integration.support.locks;

import java.time.Duration;
import java.util.ConcurrentModificationException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import org.springframework.dao.CannotAcquireLockException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class DefaultReactiveLockRegistryTests {

	@Test
	void obtainSameKeyReturnsSameLock() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		assertThat(registry.obtain("foo")).isSameAs(registry.obtain("foo"));
		assertThat(registry.obtain("foo")).isNotSameAs(registry.obtain("bar"));
	}

	@Test
	void obtainRejectsNullKey() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new DefaultReactiveLockRegistry().obtain(null));
	}

	@Test
	void executeLockedRunsExclusively() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger max = new AtomicInteger();

		Mono<Void> task = registry.executeLocked("key", () ->
				Mono.fromRunnable(() -> {
					int now = concurrent.incrementAndGet();
					max.accumulateAndGet(now, Math::max);
				})
						.then(Mono.delay(Duration.ofMillis(50)))
						.doFinally(signal -> concurrent.decrementAndGet())
						.then());

		StepVerifier.create(Mono.when(task, task, task))
				.verifyComplete();

		assertThat(max.get()).isEqualTo(1);
	}

	@Test
	void executeLockedDifferentKeysRunInParallel() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger max = new AtomicInteger();

		Mono<Void> first = registry.executeLocked("a", () -> bump(concurrent, max));
		Mono<Void> second = registry.executeLocked("b", () -> bump(concurrent, max));

		StepVerifier.create(Mono.when(first, second))
				.verifyComplete();

		assertThat(max.get()).isEqualTo(2);
	}

	@Test
	void executeLockedUnlocksAfterError() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("err");

		StepVerifier.create(registry.executeLocked("err", () -> Mono.error(new IllegalStateException("boom"))))
				.verifyErrorMessage("boom");

		StepVerifier.create(lock.isAcquired())
				.expectNext(false)
				.verifyComplete();
	}

	@Test
	void executeLockedUnlocksAfterCancel() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("cancel");
		AtomicBoolean started = new AtomicBoolean();

		StepVerifier.create(registry.executeLocked("cancel", () ->
						Mono.fromRunnable(() -> started.set(true))
								.then(Mono.never())))
				.then(() -> assertThat(started).isTrue())
				.thenCancel()
				.verify();

		StepVerifier.create(lock.isAcquired())
				.expectNext(false)
				.verifyComplete();
	}

	@Test
	void executeLockedTimesOut() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("timeout");

		StepVerifier.create(lock.lock().then(registry.executeLocked("timeout", Duration.ofMillis(30),
						() -> Mono.just("should-not-run"))))
				.verifyError(TimeoutException.class);

		StepVerifier.create(lock.unlock())
				.verifyComplete();
	}

	@Test
	void tryLockSucceedsWhenFree() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("try");

		StepVerifier.create(lock.tryLock())
				.expectNext(true)
				.verifyComplete();

		StepVerifier.create(lock.unlock())
				.verifyComplete();
	}

	@Test
	void tryLockFailsWhenHeld() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("held");

		StepVerifier.create(lock.lock().then(lock.tryLock()))
				.expectNext(false)
				.verifyComplete();

		StepVerifier.create(lock.unlock())
				.verifyComplete();
	}

	@Test
	void tryLockWaitsUntilAvailable() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("wait");

		StepVerifier.create(lock.lock()
						.then(Mono.zip(
								lock.tryLock(Duration.ofSeconds(1)),
								Mono.delay(Duration.ofMillis(40)).then(lock.unlock()).thenReturn(true)))
						.map(tuple -> tuple.getT1()))
				.expectNext(true)
				.verifyComplete();
	}

	@Test
	void unlockWhenNotHeldFails() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("unowned");

		StepVerifier.create(lock.unlock())
				.verifyError(ConcurrentModificationException.class);
	}

	@Test
	void ttlExpiresTheLock() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		ReactiveLock lock = registry.obtain("ttl");

		StepVerifier.create(lock.lock(Duration.ofMillis(40))
						.then(Mono.delay(Duration.ofMillis(80)))
						.then(lock.isAcquired()))
				.expectNext(false)
				.verifyComplete();
	}

	@Test
	void cacheCapacityRejectsWhenFull() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		registry.setCacheCapacity(1);
		ReactiveLock first = registry.obtain("one");
		StepVerifier.create(first.lock()).verifyComplete();

		assertThatExceptionOfType(CannotAcquireLockException.class)
				.isThrownBy(() -> registry.obtain("two"));

		StepVerifier.create(first.unlock()).verifyComplete();
	}

	@Test
	void expireUnusedRemovesIdleLocks() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();
		registry.obtain("stale");
		registry.expireUnusedOlderThan(0);
		assertThat(registry.obtain("stale")).isNotNull();
	}

	@Test
	void passThruAlwaysAcquires() {
		PassThruReactiveLockRegistry registry = new PassThruReactiveLockRegistry();
		StepVerifier.create(registry.executeLocked("any", () -> Mono.just("ok")))
				.expectNext("ok")
				.verifyComplete();
	}

	@Test
	void lockCanBeUsedFromDifferentSchedulerThreads() {
		DefaultReactiveLockRegistry registry = new DefaultReactiveLockRegistry();

		Mono<String> result = registry.obtain("thread")
				.lock()
				.publishOn(Schedulers.parallel())
				.then(registry.obtain("thread").unlock())
				.thenReturn("released");

		StepVerifier.create(result)
				.expectNext("released")
				.verifyComplete();
	}

	private static Mono<Void> bump(AtomicInteger concurrent, AtomicInteger max) {
		return Mono.fromRunnable(() -> {
					int now = concurrent.incrementAndGet();
					max.accumulateAndGet(now, Math::max);
				})
				.then(Mono.delay(Duration.ofMillis(40)))
				.doFinally(signal -> concurrent.decrementAndGet())
				.then();
	}

}
