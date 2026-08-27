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

import reactor.core.publisher.Mono;

/**
 * A non-blocking lock handle.
 * Ownership is represented by a client token rather than a {@link Thread}, so
 * acquire and release may happen on different threads of a reactive pipeline.
 * <p>
 * Locks obtained from a {@link ReactiveLockRegistry} are not reentrant.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see ReactiveLockRegistry
 * @see LockRegistry
 */
public interface ReactiveLock {

	/**
	 * Acquire this lock, waiting until it becomes available.
	 * @return a {@link Mono} that completes when the lock is held
	 */
	Mono<Void> lock();

	/**
	 * Acquire this lock with a specific time-to-live, waiting until it becomes available.
	 * @param ttl the time-to-live for the lock status data
	 * @return a {@link Mono} that completes when the lock is held
	 */
	Mono<Void> lock(Duration ttl);

	/**
	 * Try to acquire this lock immediately.
	 * @return a {@link Mono} emitting {@code true} if the lock was acquired
	 */
	Mono<Boolean> tryLock();

	/**
	 * Try to acquire this lock, waiting up to the given duration.
	 * @param waitTime the maximum time to wait for the lock
	 * @return a {@link Mono} emitting {@code true} if the lock was acquired
	 */
	Mono<Boolean> tryLock(Duration waitTime);

	/**
	 * Try to acquire this lock with a specific time-to-live, waiting up to the given duration.
	 * @param waitTime the maximum time to wait for the lock
	 * @param ttl the time-to-live for the lock status data
	 * @return a {@link Mono} emitting {@code true} if the lock was acquired
	 */
	Mono<Boolean> tryLock(Duration waitTime, Duration ttl);

	/**
	 * Release this lock if the current client still owns it.
	 * Completes empty when the lock is released.
	 * Errors with {@link java.util.ConcurrentModificationException} if ownership
	 * has expired or the lock is not held by this client.
	 * @return a {@link Mono} that completes when the unlock attempt finishes
	 */
	Mono<Void> unlock();

	/**
	 * Indicate whether this client currently holds the lock.
	 * @return a {@link Mono} emitting {@code true} if the lock is held
	 */
	Mono<Boolean> isAcquired();

}
