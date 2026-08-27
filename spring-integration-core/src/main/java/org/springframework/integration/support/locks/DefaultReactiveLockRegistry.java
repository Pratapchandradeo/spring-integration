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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import org.springframework.dao.CannotAcquireLockException;
import org.springframework.util.Assert;

/**
 * Default in-process {@link ReactiveLockRegistry}.
 * Each lock key maps to its own {@link ReactiveLock}.
 * Locks are not reentrant and ownership is not bound to a {@link Thread}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public final class DefaultReactiveLockRegistry implements ExpirableReactiveLockRegistry<ReactiveLock> {

	private static final int DEFAULT_CAPACITY = 100_000;

	private static final Duration DEFAULT_IDLE = Duration.ofMillis(10);

	private final ConcurrentHashMap<String, DefaultReactiveLock> locks = new ConcurrentHashMap<>();

	private volatile Duration idleBetweenTries = DEFAULT_IDLE;

	private volatile int cacheCapacity = DEFAULT_CAPACITY;

	/**
	 * Specify a {@link Duration} to wait between acquire attempts.
	 * Defaults to 10 milliseconds.
	 * @param idleBetweenTries the idle duration between acquire attempts
	 */
	public void setIdleBetweenTries(Duration idleBetweenTries) {
		Assert.notNull(idleBetweenTries, "'idleBetweenTries' must not be null");
		this.idleBetweenTries = idleBetweenTries;
	}

	/**
	 * Set the capacity of cached locks.
	 * @param cacheCapacity the capacity of cached locks (default 100_000)
	 */
	public void setCacheCapacity(int cacheCapacity) {
		Assert.isTrue(cacheCapacity > 0, "'cacheCapacity' must be greater than 0");
		this.cacheCapacity = cacheCapacity;
		if (this.locks.size() > cacheCapacity) {
			expireUnusedOlderThan(0);
		}
	}

	@Override
	public ReactiveLock obtain(Object lockKey) {
		Assert.notNull(lockKey, "'lockKey' must not be null");
		String key = lockKey.toString();
		DefaultReactiveLock lock = this.locks.computeIfAbsent(key, DefaultReactiveLock::new);
		if (!lock.isAcquiredInThisProcess() && this.locks.size() > this.cacheCapacity) {
			this.locks.entrySet().removeIf(entry ->
					entry.getValue() != lock && !entry.getValue().isAcquiredInThisProcess());
			if (this.locks.size() > this.cacheCapacity && !lock.isAcquiredInThisProcess()) {
				this.locks.remove(key, lock);
				throw new CannotAcquireLockException("There are already " +
						this.cacheCapacity + " unique reactive locks acquired from " + this +
						". Cannot obtain more at the moment.");
			}
		}
		return lock;
	}

	@Override
	public void expireUnusedOlderThan(long age) {
		long now = System.currentTimeMillis();
		this.locks.entrySet()
				.removeIf(entry -> now - entry.getValue().getLastUsed() >= age
						&& !entry.getValue().isAcquiredInThisProcess());
	}

	private final class DefaultReactiveLock implements ReactiveLock {

		private final String key;

		private final AtomicBoolean acquired = new AtomicBoolean();

		private final AtomicReference<@Nullable Disposable> ttlSubscription = new AtomicReference<>();

		private volatile long lastUsed = System.currentTimeMillis();

		DefaultReactiveLock(String key) {
			this.key = key;
		}

		@Override
		public Mono<Void> lock() {
			return lock(Duration.ZERO);
		}

		@Override
		public Mono<Void> lock(Duration ttl) {
			return tryAcquire(ttl)
					.filter(Boolean::booleanValue)
					.repeatWhenEmpty(repeat ->
							repeat.delayElements(DefaultReactiveLockRegistry.this.idleBetweenTries))
					.then();
		}

		@Override
		public Mono<Boolean> tryLock() {
			return tryAcquire(Duration.ZERO).defaultIfEmpty(false);
		}

		@Override
		public Mono<Boolean> tryLock(Duration waitTime) {
			return tryLock(waitTime, Duration.ZERO);
		}

		@Override
		public Mono<Boolean> tryLock(Duration waitTime, Duration ttl) {
			Assert.notNull(waitTime, "'waitTime' must not be null");
			Assert.notNull(ttl, "'ttl' must not be null");
			if (waitTime.isZero() || waitTime.isNegative()) {
				return tryAcquire(ttl).defaultIfEmpty(false);
			}
			return tryAcquire(ttl)
					.filter(Boolean::booleanValue)
					.repeatWhenEmpty(repeat ->
							repeat.delayElements(DefaultReactiveLockRegistry.this.idleBetweenTries))
					.map(ignored -> true)
					.timeout(waitTime, Mono.just(false));
		}

		@Override
		public Mono<Void> unlock() {
			return Mono.defer(() -> {
				cancelTtl();
				if (!this.acquired.compareAndSet(true, false)) {
					return Mono.error(new ConcurrentModificationException(
							"Lock was released due to expiration or is not held by this client. " +
									"The integrity of data protected by this lock may have been compromised."));
				}
				this.lastUsed = System.currentTimeMillis();
				return Mono.empty();
			});
		}

		@Override
		public Mono<Boolean> isAcquired() {
			return Mono.fromSupplier(this.acquired::get);
		}

		private Mono<Boolean> tryAcquire(Duration ttl) {
			return Mono.defer(() -> {
				if (!DefaultReactiveLockRegistry.this.locks.containsKey(this.key)) {
					return Mono.error(new IllegalStateException(
							"The lock '" + this.key + "' was evicted from the exhausted cache. " +
									"Obtain a fresh one from " + DefaultReactiveLockRegistry.this));
				}
				if (this.acquired.compareAndSet(false, true)) {
					this.lastUsed = System.currentTimeMillis();
					scheduleTtl(ttl);
					return Mono.just(true);
				}
				return Mono.empty();
			});
		}

		private void scheduleTtl(Duration ttl) {
			cancelTtl();
			if (ttl.isZero() || ttl.isNegative()) {
				return;
			}
			this.ttlSubscription.set(Mono.delay(ttl)
					.subscribe(ignored -> {
						this.acquired.set(false);
						this.lastUsed = System.currentTimeMillis();
					}));
		}

		private void cancelTtl() {
			Disposable disposable = this.ttlSubscription.getAndSet(null);
			if (disposable != null) {
				disposable.dispose();
			}
		}

		private boolean isAcquiredInThisProcess() {
			return this.acquired.get();
		}

		private long getLastUsed() {
			return this.lastUsed;
		}

	}

}
