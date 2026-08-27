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

import org.springframework.scheduling.TaskScheduler;

/**
 * A {@link ReactiveLockRegistry} that supports renewal of the time to live of a lock.
 *
 * @param <L> the expected class of the lock implementation
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see RenewableLockRegistry
 */
public interface RenewableReactiveLockRegistry<L extends ReactiveLock> extends ReactiveLockRegistry<L> {

	/**
	 * Renew the time to live of the lock associated with the parameter object.
	 * The lock must be held by this client.
	 * @param lockKey the object with which the lock is associated
	 * @return a {@link Mono} that completes when renewal finishes
	 */
	Mono<Void> renewLock(Object lockKey);

	/**
	 * Renew the time to live of the lock associated with the parameter object
	 * with a specific value.
	 * The lock must be held by this client.
	 * @param lockKey the object with which the lock is associated
	 * @param ttl the specific time-to-live for the lock status data
	 * @return a {@link Mono} that completes when renewal finishes
	 */
	Mono<Void> renewLock(Object lockKey, Duration ttl);

	/**
	 * Set the {@link TaskScheduler} to use for the renewal task.
	 * When set, it is used to periodically renew the lock so that it does not expire
	 * while exclusive work is still running.
	 * The renewal work itself must stay non-blocking.
	 * @param renewalTaskScheduler the renew task scheduler
	 */
	default void setRenewalTaskScheduler(TaskScheduler renewalTaskScheduler) {
	}

}
