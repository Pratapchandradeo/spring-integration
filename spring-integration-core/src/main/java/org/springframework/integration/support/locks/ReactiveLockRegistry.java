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
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import reactor.core.publisher.Mono;

/**
 * Strategy for maintaining a registry of shared reactive locks.
 * This is the non-blocking counterpart of {@link LockRegistry}.
 * <p>
 * Prefer {@link #executeLocked(Object, Supplier)} over raw {@link ReactiveLock#lock()}
 * plus {@link ReactiveLock#unlock()} so that cancellation, error and successful
 * completion all release the lock.
 *
 * @param <L> the expected class of the lock implementation
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see LockRegistry
 * @see ReactiveLock
 */
@FunctionalInterface
public interface ReactiveLockRegistry<L extends ReactiveLock> {

	/**
	 * Obtain the lock associated with the parameter object.
	 * @param lockKey the object with which the lock is associated
	 * @return the associated lock
	 */
	L obtain(Object lockKey);

	/**
	 * Perform the provided reactive task while the lock for the key is held.
	 * The lock is released when the returned {@link Mono} completes, errors or is cancelled.
	 * @param lockKey the lock key to use
	 * @param exclusive the exclusive work to execute while locked
	 * @param <T> the type of the result
	 * @return a {@link Mono} emitting the result of the exclusive work
	 */
	default <T> Mono<T> executeLocked(Object lockKey, Supplier<Mono<? extends T>> exclusive) {
		ReactiveLock lock = obtain(lockKey);
		return Mono.usingWhen(
				lock.lock().thenReturn(lock),
				acquired -> Mono.defer(exclusive),
				ReactiveLock::unlock,
				(acquired, err) -> acquired.unlock(),
				ReactiveLock::unlock);
	}

	/**
	 * Perform the provided reactive task while the lock for the key is held,
	 * waiting up to {@code waitLockDuration} to acquire it.
	 * @param lockKey the lock key to use
	 * @param waitLockDuration the maximum time to wait for the lock
	 * @param exclusive the exclusive work to execute while locked
	 * @param <T> the type of the result
	 * @return a {@link Mono} emitting the result of the exclusive work
	 */
	default <T> Mono<T> executeLocked(Object lockKey, Duration waitLockDuration,
			Supplier<Mono<? extends T>> exclusive) {

		ReactiveLock lock = obtain(lockKey);
		return lock.tryLock(waitLockDuration)
				.flatMap(acquired -> {
					if (!acquired) {
						return Mono.error(new TimeoutException(
								"The lock [%s] was not acquired in time: %s".formatted(lockKey, waitLockDuration)));
					}
					return Mono.usingWhen(
							Mono.just(lock),
							ignored -> Mono.defer(exclusive),
							ReactiveLock::unlock,
							(ignored, err) -> lock.unlock(),
							ReactiveLock::unlock);
				});
	}

}
