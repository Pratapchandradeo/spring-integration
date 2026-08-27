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

package org.springframework.integration.redis.util;

import java.time.Duration;
import java.util.ConcurrentModificationException;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.integration.redis.RedisContainerTest;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class ReactiveRedisLockRegistryTests implements RedisContainerTest {

	private final String registryKey = UUID.randomUUID().toString();

	private static LettuceConnectionFactory redisConnectionFactory;

	@BeforeAll
	static void setupConnections() {
		redisConnectionFactory = RedisContainerTest.connectionFactory();
	}

	@BeforeEach
	@AfterEach
	void cleanup() {
		new StringRedisTemplate(redisConnectionFactory).delete(this.registryKey + ":*");
	}

	@Test
	void executeLockedRunsExclusively() {
		ReactiveRedisLockRegistry registry = newRegistry();
		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger max = new AtomicInteger();

		Mono<Void> task = registry.executeLocked("order", () ->
				Mono.fromRunnable(() -> {
					int now = concurrent.incrementAndGet();
					max.accumulateAndGet(now, Math::max);
				})
						.then(Mono.delay(Duration.ofMillis(40)))
						.doFinally(signal -> concurrent.decrementAndGet())
						.then());

		StepVerifier.create(Mono.when(task, task))
				.verifyComplete();

		assertThat(max.get()).isEqualTo(1);
		registry.destroy();
	}

	@Test
	void twoRegistriesCompeteForTheSameKey() {
		ReactiveRedisLockRegistry first = newRegistry();
		ReactiveRedisLockRegistry second =
				new ReactiveRedisLockRegistry(redisConnectionFactory, this.registryKey);
		second.setIdleBetweenTries(Duration.ofMillis(20));

		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger max = new AtomicInteger();

		StepVerifier.create(Mono.when(
						first.executeLocked("shared", () -> bump(concurrent, max)),
						second.executeLocked("shared", () -> bump(concurrent, max))))
				.verifyComplete();

		assertThat(max.get()).isEqualTo(1);
		first.destroy();
		second.destroy();
	}

	@Test
	void tryLockFailsWhenHeld() {
		ReactiveRedisLockRegistry first = newRegistry();
		ReactiveRedisLockRegistry second =
				new ReactiveRedisLockRegistry(redisConnectionFactory, this.registryKey);

		StepVerifier.create(first.obtain("held").lock()
						.then(second.obtain("held").tryLock()))
				.expectNext(false)
				.verifyComplete();

		StepVerifier.create(first.obtain("held").unlock())
				.verifyComplete();
		first.destroy();
		second.destroy();
	}

	@Test
	void executeLockedTimesOutWhenHeld() {
		ReactiveRedisLockRegistry registry = newRegistry();
		StepVerifier.create(registry.obtain("timeout").lock()
						.then(registry.executeLocked("timeout", Duration.ofMillis(40),
								() -> Mono.just("nope"))))
				.verifyError(TimeoutException.class);

		StepVerifier.create(registry.obtain("timeout").unlock())
				.verifyComplete();
		registry.destroy();
	}

	@Test
	void unlockAfterExpiryFails() {
		ReactiveRedisLockRegistry registry =
				new ReactiveRedisLockRegistry(redisConnectionFactory, this.registryKey, Duration.ofMillis(40));
		ReactiveRedisLockRegistry other =
				new ReactiveRedisLockRegistry(redisConnectionFactory, this.registryKey, Duration.ofSeconds(2));
		StepVerifier.create(registry.obtain("expire").lock()
						.then(Mono.delay(Duration.ofMillis(80)))
						.then(other.obtain("expire").lock())
						.then(registry.obtain("expire").unlock()))
				.verifyError(ConcurrentModificationException.class);
		StepVerifier.create(other.obtain("expire").unlock())
				.verifyComplete();
		registry.destroy();
		other.destroy();
	}

	@Test
	void renewExtendsOwnership() {
		ReactiveRedisLockRegistry registry =
				new ReactiveRedisLockRegistry(redisConnectionFactory, this.registryKey, Duration.ofSeconds(1));
		StepVerifier.create(registry.obtain("renew").lock()
						.then(Mono.delay(Duration.ofMillis(100)))
						.then(registry.renewLock("renew", Duration.ofSeconds(3)))
						.then(Mono.delay(Duration.ofMillis(200)))
						.then(registry.obtain("renew").isAcquired()))
				.expectNext(true)
				.verifyComplete();

		StepVerifier.create(registry.obtain("renew").unlock())
				.verifyComplete();
		registry.destroy();
	}

	private ReactiveRedisLockRegistry newRegistry() {
		ReactiveRedisLockRegistry registry =
				new ReactiveRedisLockRegistry(redisConnectionFactory, this.registryKey);
		registry.setIdleBetweenTries(Duration.ofMillis(20));
		return registry;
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
