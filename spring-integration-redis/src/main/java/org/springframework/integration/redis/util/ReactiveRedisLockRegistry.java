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
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import reactor.core.publisher.Mono;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.integration.support.locks.ExpirableReactiveLockRegistry;
import org.springframework.integration.support.locks.ReactiveLock;
import org.springframework.integration.support.locks.RenewableReactiveLockRegistry;
import org.springframework.util.Assert;

/**
 * Implementation of {@link ExpirableReactiveLockRegistry} providing a distributed lock using Redis.
 * Locks are stored under the key {@code registryKey:lockKey}.
 * This is the non-blocking counterpart of {@link RedisLockRegistry}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public final class ReactiveRedisLockRegistry
		implements ExpirableReactiveLockRegistry<ReactiveLock>, RenewableReactiveLockRegistry<ReactiveLock>,
		DisposableBean {

	private static final long DEFAULT_EXPIRE_AFTER = 60000L;

	private static final int DEFAULT_CAPACITY = 100_000;

	private static final int DEFAULT_IDLE = 100;

	private static final String OBTAIN_LOCK_SCRIPT = """
			local lockClientId = redis.call('GET', KEYS[1])
			if lockClientId == ARGV[1] then
				redis.call('PEXPIRE', KEYS[1], ARGV[2])
				return true
			elseif not lockClientId then
				redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
				return true
			end
			return false
			""";

	private static final String RENEW_SCRIPT = """
			if (redis.call('GET', KEYS[1]) == ARGV[1]) then
				redis.call('PEXPIRE', KEYS[1], ARGV[2])
				return true
			end
			return false
			""";

	private static final String UNLINK_UNLOCK_SCRIPT = """
			local lockClientId = redis.call('GET', KEYS[1])
			if lockClientId == ARGV[1] then
				redis.call('UNLINK', KEYS[1])
				return true
			end
			return false
			""";

	private static final RedisScript<Boolean> OBTAIN_LOCK_REDIS_SCRIPT =
			new DefaultRedisScript<>(OBTAIN_LOCK_SCRIPT, Boolean.class);

	private static final RedisScript<Boolean> RENEW_REDIS_SCRIPT =
			new DefaultRedisScript<>(RENEW_SCRIPT, Boolean.class);

	private static final RedisScript<Boolean> UNLINK_UNLOCK_REDIS_SCRIPT =
			new DefaultRedisScript<>(UNLINK_UNLOCK_SCRIPT, Boolean.class);

	private final Map<String, ReactiveRedisLock> locks = new ConcurrentHashMap<>();

	private final String clientId = UUID.randomUUID().toString();

	private final String registryKey;

	private final ReactiveStringRedisTemplate redisTemplate;

	private final Duration expireAfter;

	private volatile Duration idleBetweenTries = Duration.ofMillis(DEFAULT_IDLE);

	private volatile int cacheCapacity = DEFAULT_CAPACITY;

	/**
	 * Create a lock registry with the default (60 second) lock expiration.
	 * @param connectionFactory the connection factory
	 * @param registryKey the key prefix for locks
	 */
	public ReactiveRedisLockRegistry(ReactiveRedisConnectionFactory connectionFactory, String registryKey) {
		this(connectionFactory, registryKey, DEFAULT_EXPIRE_AFTER);
	}

	/**
	 * Create a lock registry with the supplied lock expiration.
	 * @param connectionFactory the connection factory
	 * @param registryKey the key prefix for locks
	 * @param expireAfter the expiration in milliseconds
	 */
	public ReactiveRedisLockRegistry(ReactiveRedisConnectionFactory connectionFactory, String registryKey,
			long expireAfter) {

		this(connectionFactory, registryKey, Duration.ofMillis(expireAfter));
	}

	/**
	 * Create a lock registry with the supplied lock expiration.
	 * @param connectionFactory the connection factory
	 * @param registryKey the key prefix for locks
	 * @param expireAfter the expiration
	 */
	public ReactiveRedisLockRegistry(ReactiveRedisConnectionFactory connectionFactory, String registryKey,
			Duration expireAfter) {

		Assert.notNull(connectionFactory, "'connectionFactory' cannot be null");
		Assert.notNull(registryKey, "'registryKey' cannot be null");
		Assert.notNull(expireAfter, "'expireAfter' cannot be null");
		this.redisTemplate = new ReactiveStringRedisTemplate(connectionFactory);
		this.registryKey = registryKey;
		this.expireAfter = expireAfter;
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

	/**
	 * Specify a {@link Duration} to delay between obtainLock attempts.
	 * Defaults to 100 milliseconds.
	 * @param idleBetweenTries the idle duration between obtainLock attempts
	 */
	public void setIdleBetweenTries(Duration idleBetweenTries) {
		Assert.notNull(idleBetweenTries, "'idleBetweenTries' must not be null");
		this.idleBetweenTries = idleBetweenTries;
	}

	@Override
	public ReactiveLock obtain(Object lockKey) {
		Assert.isInstanceOf(String.class, lockKey);
		String path = (String) lockKey;
		ReactiveRedisLock redisLock = this.locks.computeIfAbsent(path, ReactiveRedisLock::new);
		if (!redisLock.isAcquiredInThisProcess() && this.locks.size() > this.cacheCapacity) {
			this.locks.entrySet().removeIf(entry ->
					entry.getValue() != redisLock && !entry.getValue().isAcquiredInThisProcess());
			if (this.locks.size() > this.cacheCapacity && !redisLock.isAcquiredInThisProcess()) {
				this.locks.remove(path, redisLock);
				throw new CannotAcquireLockException("There are already " +
						this.cacheCapacity + " unique Redis locks acquired in the application " +
						"from " + this + ". Cannot obtain more at the moment.");
			}
		}
		return redisLock;
	}

	@Override
	public void expireUnusedOlderThan(long age) {
		long now = System.currentTimeMillis();
		Iterator<Entry<String, ReactiveRedisLock>> iterator = this.locks.entrySet().iterator();
		while (iterator.hasNext()) {
			ReactiveRedisLock lock = iterator.next().getValue();
			if (now - lock.getLastUsed() >= age && !lock.isAcquiredInThisProcess()) {
				iterator.remove();
			}
		}
	}

	@Override
	public Mono<Void> renewLock(Object lockKey) {
		return renewLock(lockKey, this.expireAfter);
	}

	@Override
	public Mono<Void> renewLock(Object lockKey, Duration ttl) {
		ReactiveRedisLock redisLock = (ReactiveRedisLock) obtain(lockKey);
		return redisLock.renew(ttl)
				.flatMap(renewed -> {
					if (!renewed) {
						return Mono.error(new IllegalStateException("Could not renew lock for: " + lockKey));
					}
					return Mono.empty();
				});
	}

	@Override
	public void destroy() {
		this.locks.clear();
	}

	@Override
	public String toString() {
		return "ReactiveRedisLockRegistry{" +
				"registryKey='" + this.registryKey + '\'' +
				", clientId='" + this.clientId + '\'' +
				'}';
	}

	private final class ReactiveRedisLock implements ReactiveLock {

		private final String key;

		private final String lockKey;

		private final AtomicBoolean localAcquired = new AtomicBoolean();

		private volatile long lastUsed = System.currentTimeMillis();

		private ReactiveRedisLock(String path) {
			this.key = path;
			this.lockKey = ReactiveRedisLockRegistry.this.registryKey + ':' + path;
		}

		private long getLastUsed() {
			return this.lastUsed;
		}

		@Override
		public Mono<Void> lock() {
			return lock(ReactiveRedisLockRegistry.this.expireAfter);
		}

		@Override
		public Mono<Void> lock(Duration ttl) {
			return tryAcquire(ttl)
					.filter(Boolean::booleanValue)
					.repeatWhenEmpty(repeat ->
							repeat.delayElements(ReactiveRedisLockRegistry.this.idleBetweenTries))
					.then();
		}

		@Override
		public Mono<Boolean> tryLock() {
			return tryAcquire(ReactiveRedisLockRegistry.this.expireAfter).defaultIfEmpty(false);
		}

		@Override
		public Mono<Boolean> tryLock(Duration waitTime) {
			return tryLock(waitTime, ReactiveRedisLockRegistry.this.expireAfter);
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
							repeat.delayElements(ReactiveRedisLockRegistry.this.idleBetweenTries))
					.map(ignored -> true)
					.timeout(waitTime, Mono.just(false));
		}

		@Override
		public Mono<Void> unlock() {
			return ReactiveRedisLockRegistry.this.redisTemplate
					.execute(UNLINK_UNLOCK_REDIS_SCRIPT, Collections.singletonList(this.lockKey),
							List.of(ReactiveRedisLockRegistry.this.clientId))
					.next()
					.defaultIfEmpty(false)
					.doFinally(signal -> {
						this.localAcquired.set(false);
						this.lastUsed = System.currentTimeMillis();
					})
					.flatMap(deleted -> {
						if (Boolean.TRUE.equals(deleted)) {
							return Mono.empty();
						}
						return Mono.error(new ConcurrentModificationException(
								"Lock was released in the store due to expiration. " +
										"The integrity of data protected by this lock may have been compromised."));
					});
		}

		@Override
		public Mono<Boolean> isAcquired() {
			return ReactiveRedisLockRegistry.this.redisTemplate.opsForValue()
					.get(this.lockKey)
					.map(ReactiveRedisLockRegistry.this.clientId::equals)
					.defaultIfEmpty(false);
		}

		private Mono<Boolean> tryAcquire(Duration ttl) {
			return Mono.defer(() -> {
				if (!ReactiveRedisLockRegistry.this.locks.containsKey(this.key)) {
					return Mono.error(new IllegalStateException(
							"The lock '" + this.key + "' was evicted from the exhausted cache. " +
									"Obtain a fresh one from " + ReactiveRedisLockRegistry.this));
				}
				if (!this.localAcquired.compareAndSet(false, true)) {
					return Mono.empty();
				}
				return obtainLock(ttl)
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

		private Mono<Boolean> obtainLock(Duration ttl) {
			return ReactiveRedisLockRegistry.this.redisTemplate
					.execute(OBTAIN_LOCK_REDIS_SCRIPT, Collections.singletonList(this.lockKey),
							List.of(ReactiveRedisLockRegistry.this.clientId, String.valueOf(ttl.toMillis())))
					.next()
					.defaultIfEmpty(false);
		}

		private Mono<Boolean> renew(Duration ttl) {
			return ReactiveRedisLockRegistry.this.redisTemplate
					.execute(RENEW_REDIS_SCRIPT, Collections.singletonList(this.lockKey),
							List.of(ReactiveRedisLockRegistry.this.clientId, String.valueOf(ttl.toMillis())))
					.next()
					.defaultIfEmpty(false)
					.doOnNext(renewed -> {
						if (renewed) {
							this.lastUsed = System.currentTimeMillis();
						}
					});
		}

		private boolean isAcquiredInThisProcess() {
			return this.localAcquired.get();
		}

	}

}
