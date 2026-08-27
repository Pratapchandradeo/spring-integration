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
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.integration.support.locks.ExpirableReactiveLockRegistry;
import org.springframework.integration.support.locks.ReactiveLock;
import org.springframework.integration.support.locks.RenewableReactiveLockRegistry;
import org.springframework.integration.util.UUIDConverter;
import org.springframework.util.Assert;

/**
 * An {@link ExpirableReactiveLockRegistry} using a shared database to coordinate locks
 * over R2DBC. Uses the same {@code INT_LOCK} table as {@code JdbcLockRegistry}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class R2dbcLockRegistry
		implements ExpirableReactiveLockRegistry<ReactiveLock>, RenewableReactiveLockRegistry<ReactiveLock> {

	private static final int DEFAULT_IDLE = 100;

	private static final int DEFAULT_CAPACITY = 100_000;

	/**
	 * Default value for the time-to-live property.
	 */
	public static final Duration DEFAULT_TTL = Duration.ofSeconds(10);

	private final Map<String, R2dbcLock> locks = new ConcurrentHashMap<>();

	private final R2dbcLockRepository client;

	private final Duration ttl;

	private volatile Duration idleBetweenTries = Duration.ofMillis(DEFAULT_IDLE);

	private volatile int cacheCapacity = DEFAULT_CAPACITY;

	/**
	 * Construct an instance based on the provided {@link R2dbcLockRepository}.
	 * @param client the {@link R2dbcLockRepository} to rely on
	 */
	public R2dbcLockRegistry(R2dbcLockRepository client) {
		this(client, DEFAULT_TTL);
	}

	/**
	 * Create a lock registry with the supplied lock expiration.
	 * @param client the {@link R2dbcLockRepository} to rely on
	 * @param expireAfter the expiration
	 */
	public R2dbcLockRegistry(R2dbcLockRepository client, Duration expireAfter) {
		Assert.notNull(client, "'client' must not be null");
		Assert.notNull(expireAfter, "'expireAfter' must not be null");
		this.client = client;
		this.ttl = expireAfter;
	}

	/**
	 * Specify a {@link Duration} to delay between lock record insert/update attempts.
	 * Defaults to 100 milliseconds.
	 * @param idleBetweenTries the idle duration between insert/update attempts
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
		Assert.isInstanceOf(String.class, lockKey);
		String lockKeyToUse = (String) lockKey;
		R2dbcLock r2dbcLock = this.locks.computeIfAbsent(lockKeyToUse, R2dbcLock::new);
		if (!r2dbcLock.isAcquiredInThisProcess() && this.locks.size() > this.cacheCapacity) {
			this.locks.entrySet().removeIf(entry ->
					entry.getValue() != r2dbcLock && !entry.getValue().isAcquiredInThisProcess());
			if (this.locks.size() > this.cacheCapacity && !r2dbcLock.isAcquiredInThisProcess()) {
				this.locks.remove(lockKeyToUse, r2dbcLock);
				throw new CannotAcquireLockException("There are already " +
						this.cacheCapacity + " unique R2DBC locks acquired in the application " +
						"from " + this + ". Cannot obtain more at the moment.");
			}
		}
		return r2dbcLock;
	}

	protected String pathFor(String input) {
		return UUIDConverter.getUUID(input).toString();
	}

	@Override
	public void expireUnusedOlderThan(long age) {
		long now = System.currentTimeMillis();
		Iterator<Entry<String, R2dbcLock>> iterator = this.locks.entrySet().iterator();
		while (iterator.hasNext()) {
			R2dbcLock lock = iterator.next().getValue();
			if (now - lock.getLastUsed() >= age && !lock.isAcquiredInThisProcess()) {
				iterator.remove();
			}
		}
	}

	@Override
	public Mono<Void> renewLock(Object lockKey) {
		return renewLock(lockKey, this.ttl);
	}

	@Override
	public Mono<Void> renewLock(Object lockKey, Duration ttl) {
		R2dbcLock r2dbcLock = (R2dbcLock) obtain(lockKey);
		return r2dbcLock.renew(ttl)
				.flatMap(renewed -> {
					if (!renewed) {
						return Mono.error(new IllegalStateException("Could not renew lock for: " + lockKey));
					}
					return Mono.empty();
				});
	}

	@Override
	public String toString() {
		return "R2dbcLockRegistry{" +
				"client=" + this.client +
				'}';
	}

	private final class R2dbcLock implements ReactiveLock {

		private final String key;

		private final String path;

		private final AtomicBoolean localAcquired = new AtomicBoolean();

		private volatile long lastUsed = System.currentTimeMillis();

		R2dbcLock(String key) {
			this.key = key;
			this.path = pathFor(key);
		}

		private long getLastUsed() {
			return this.lastUsed;
		}

		@Override
		public Mono<Void> lock() {
			return lock(R2dbcLockRegistry.this.ttl);
		}

		@Override
		public Mono<Void> lock(Duration ttl) {
			return tryAcquire(ttl)
					.filter(Boolean::booleanValue)
					.repeatWhenEmpty(repeat ->
							repeat.delayElements(R2dbcLockRegistry.this.idleBetweenTries))
					.then();
		}

		@Override
		public Mono<Boolean> tryLock() {
			return tryAcquire(R2dbcLockRegistry.this.ttl).defaultIfEmpty(false);
		}

		@Override
		public Mono<Boolean> tryLock(Duration waitTime) {
			return tryLock(waitTime, R2dbcLockRegistry.this.ttl);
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
							repeat.delayElements(R2dbcLockRegistry.this.idleBetweenTries))
					.map(ignored -> true)
					.timeout(waitTime, Mono.just(false));
		}

		@Override
		public Mono<Void> unlock() {
			return R2dbcLockRegistry.this.client.delete(this.path)
					.retryWhen(Retry.indefinitely().filter(R2dbcLock.this::isTransient))
					.doFinally(signal -> {
						this.localAcquired.set(false);
						this.lastUsed = System.currentTimeMillis();
					})
					.flatMap(deleted -> {
						if (deleted) {
							return Mono.empty();
						}
						return Mono.error(new ConcurrentModificationException(
								"Lock was released in the store due to expiration. " +
										"The integrity of data protected by this lock may have been compromised."));
					})
					.onErrorMap(ex -> !(ex instanceof ConcurrentModificationException)
									&& !(ex instanceof TransientDataAccessException),
							ex -> new DataAccessResourceFailureException(
									"Failed to release lock for: " + this.key, ex))
					.then();
		}

		@Override
		public Mono<Boolean> isAcquired() {
			return R2dbcLockRegistry.this.client.isAcquired(this.path);
		}

		private Mono<Boolean> tryAcquire(Duration ttl) {
			return Mono.defer(() -> {
				if (!R2dbcLockRegistry.this.locks.containsKey(this.key)) {
					return Mono.error(new IllegalStateException(
							"The lock '" + this.key + "' was evicted from the exhausted cache " +
									"due to its unused period for " +
									(System.currentTimeMillis() - this.lastUsed) +
									" milliseconds. Obtain a fresh one from " + R2dbcLockRegistry.this));
				}
				if (!this.localAcquired.compareAndSet(false, true)) {
					return Mono.empty();
				}
				return R2dbcLockRegistry.this.client.acquire(this.path, ttl)
						.onErrorResume(this::isTransient, ex -> Mono.empty())
						.doOnNext(acquired -> {
							if (acquired) {
								this.lastUsed = System.currentTimeMillis();
							}
							else {
								this.localAcquired.set(false);
							}
						})
						.doOnError(ex -> this.localAcquired.set(false))
						.filter(Boolean::booleanValue);
			});
		}

		private Mono<Boolean> renew(Duration ttl) {
			return R2dbcLockRegistry.this.client.renew(this.path, ttl)
					.retryWhen(Retry.indefinitely().filter(this::isTransient))
					.doOnNext(renewed -> {
						if (renewed) {
							this.lastUsed = System.currentTimeMillis();
						}
					})
					.onErrorMap(ex -> !(ex instanceof TransientDataAccessException),
							ex -> new DataAccessResourceFailureException(
									"Failed to renew lock for: " + this.key, ex));
		}

		private boolean isTransient(Throwable ex) {
			return ex instanceof TransientDataAccessException;
		}

		private boolean isAcquiredInThisProcess() {
			return this.localAcquired.get();
		}

	}

}
