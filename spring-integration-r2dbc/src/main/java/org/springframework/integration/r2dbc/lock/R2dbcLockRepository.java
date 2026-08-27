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

import java.io.Closeable;
import java.time.Duration;

import reactor.core.publisher.Mono;

/**
 * Encapsulation of the SQL needed for reactive locks.
 * A {@link R2dbcLockRegistry} needs a reference to this repository.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public interface R2dbcLockRepository extends Closeable {

	/**
	 * Check if a lock is held by this repository.
	 * @param lock the lock to check
	 * @return whether the lock is acquired
	 */
	Mono<Boolean> isAcquired(String lock);

	/**
	 * Remove a lock from this repository.
	 * @param lock the lock to remove
	 * @return whether the lock was deleted
	 */
	Mono<Boolean> delete(String lock);

	/**
	 * Remove all the expired locks.
	 * @return a {@link Mono} that completes when expired locks are removed
	 */
	Mono<Void> deleteExpired();

	/**
	 * Acquire a lock for a key with a specific time-to-live value.
	 * @param lock the key for the lock to acquire
	 * @param ttl the custom time-to-live value
	 * @return whether the lock was acquired
	 */
	Mono<Boolean> acquire(String lock, Duration ttl);

	/**
	 * Renew the lease for a lock with a specific time-to-live value.
	 * @param lock the key for the lock to renew
	 * @param ttl the custom time-to-live value
	 * @return whether the lock was renewed
	 */
	Mono<Boolean> renew(String lock, Duration ttl);

	@Override
	void close();

}
