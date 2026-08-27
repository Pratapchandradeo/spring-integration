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

package org.springframework.integration.r2dbc.lock;

import java.time.Duration;
import java.util.ConcurrentModificationException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import io.r2dbc.h2.H2ConnectionConfiguration;
import io.r2dbc.h2.H2ConnectionFactory;
import io.r2dbc.spi.ConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import org.springframework.r2dbc.core.DatabaseClient;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class R2dbcLockRegistryTests {

	private ConnectionFactory connectionFactory;

	private DefaultR2dbcLockRepository repository;

	private R2dbcLockRegistry registry;

	@BeforeEach
	void setup() {
		this.connectionFactory = new H2ConnectionFactory(H2ConnectionConfiguration.builder()
				.inMemory("r2dbc-lock-tests")
				.username("sa")
				.password("")
				.option("DB_CLOSE_DELAY=-1")
				.build());

		DatabaseClient.create(this.connectionFactory)
				.sql("""
						CREATE TABLE IF NOT EXISTS INT_LOCK (
							LOCK_KEY CHAR(36) NOT NULL,
							REGION VARCHAR(100) NOT NULL,
							CLIENT_ID CHAR(36),
							CREATED_DATE TIMESTAMP NOT NULL,
							EXPIRED_AFTER TIMESTAMP NOT NULL,
							constraint INT_LOCK_PK primary key (LOCK_KEY, REGION)
						)
						""")
				.then()
				.then(DatabaseClient.create(this.connectionFactory).sql("DELETE FROM INT_LOCK").then())
				.block();

		this.repository = new DefaultR2dbcLockRepository(this.connectionFactory);
		this.repository.setCheckDatabaseOnStart(true);
		this.repository.afterPropertiesSet();
		this.repository.start();
		this.registry = new R2dbcLockRegistry(this.repository);
		this.registry.setIdleBetweenTries(Duration.ofMillis(20));
	}

	@AfterEach
	void tearDown() {
		if (this.repository != null) {
			this.repository.close();
			this.repository.stop();
		}
	}

	@Test
	void executeLockedRunsExclusively() {
		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger max = new AtomicInteger();

		Mono<Void> task = this.registry.executeLocked("order-1", () ->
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
	}

	@Test
	void twoRegistriesCompeteForTheSameKey() {
		DefaultR2dbcLockRepository otherRepository =
				new DefaultR2dbcLockRepository(this.connectionFactory);
		otherRepository.setCheckDatabaseOnStart(false);
		otherRepository.afterPropertiesSet();
		R2dbcLockRegistry otherRegistry = new R2dbcLockRegistry(otherRepository);
		otherRegistry.setIdleBetweenTries(Duration.ofMillis(20));

		AtomicInteger concurrent = new AtomicInteger();
		AtomicInteger max = new AtomicInteger();

		Mono<Void> first = this.registry.executeLocked("shared", () -> bump(concurrent, max));
		Mono<Void> second = otherRegistry.executeLocked("shared", () -> bump(concurrent, max));

		StepVerifier.create(Mono.when(first, second))
				.verifyComplete();

		assertThat(max.get()).isEqualTo(1);
		otherRepository.close();
	}

	@Test
	void tryLockFailsWhenHeldByAnotherClient() {
		DefaultR2dbcLockRepository otherRepository =
				new DefaultR2dbcLockRepository(this.connectionFactory);
		otherRepository.setCheckDatabaseOnStart(false);
		otherRepository.afterPropertiesSet();
		R2dbcLockRegistry otherRegistry = new R2dbcLockRegistry(otherRepository);

		StepVerifier.create(this.registry.obtain("held").lock()
						.then(otherRegistry.obtain("held").tryLock()))
				.expectNext(false)
				.verifyComplete();

		StepVerifier.create(this.registry.obtain("held").unlock())
				.verifyComplete();
		otherRepository.close();
	}

	@Test
	void executeLockedTimesOutWhenHeld() {
		StepVerifier.create(this.registry.obtain("timeout").lock()
						.then(this.registry.executeLocked("timeout", Duration.ofMillis(40),
								() -> Mono.just("nope"))))
				.verifyError(TimeoutException.class);

		StepVerifier.create(this.registry.obtain("timeout").unlock())
				.verifyComplete();
	}

	@Test
	void unlockAfterExpiryFails() {
		R2dbcLockRegistry shortTtlRegistry = new R2dbcLockRegistry(this.repository, Duration.ofMillis(30));
		DefaultR2dbcLockRepository otherRepository = new DefaultR2dbcLockRepository(this.connectionFactory);
		otherRepository.setCheckDatabaseOnStart(false);
		otherRepository.afterPropertiesSet();
		R2dbcLockRegistry otherRegistry = new R2dbcLockRegistry(otherRepository, Duration.ofSeconds(2));
		otherRegistry.setIdleBetweenTries(Duration.ofMillis(20));

		StepVerifier.create(shortTtlRegistry.obtain("expire").lock()
						.then(Mono.delay(Duration.ofMillis(80)))
						.then(otherRegistry.obtain("expire").lock())
						.then(shortTtlRegistry.obtain("expire").unlock()))
				.verifyError(ConcurrentModificationException.class);

		StepVerifier.create(otherRegistry.obtain("expire").unlock())
				.verifyComplete();
		otherRepository.close();
	}

	@Test
	void renewExtendsOwnership() {
		R2dbcLockRegistry shortTtlRegistry = new R2dbcLockRegistry(this.repository, Duration.ofSeconds(1));
		StepVerifier.create(shortTtlRegistry.obtain("renew").lock()
						.then(Mono.delay(Duration.ofMillis(100)))
						.then(shortTtlRegistry.renewLock("renew", Duration.ofSeconds(3)))
						.then(Mono.delay(Duration.ofMillis(200)))
						.then(shortTtlRegistry.obtain("renew").isAcquired()))
				.expectNext(true)
				.verifyComplete();

		StepVerifier.create(shortTtlRegistry.obtain("renew").unlock())
				.verifyComplete();
	}

	@Test
	void isAcquiredReflectsStoreState() {
		StepVerifier.create(this.registry.obtain("probe").lock()
						.then(this.registry.obtain("probe").isAcquired()))
				.expectNext(true)
				.verifyComplete();

		StepVerifier.create(this.registry.obtain("probe").unlock()
						.then(this.registry.obtain("probe").isAcquired()))
				.expectNext(false)
				.verifyComplete();
	}

	@Test
	void customInsertQueryStillAcquires() {
		this.repository.setInsertQuery(this.repository.getInsertQuery());
		this.repository.afterPropertiesSet();
		StepVerifier.create(this.registry.executeLocked("custom", () -> Mono.just("ok")))
				.expectNext("ok")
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
