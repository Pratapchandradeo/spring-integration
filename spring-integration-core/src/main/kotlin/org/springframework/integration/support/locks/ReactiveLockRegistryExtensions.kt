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

package org.springframework.integration.support.locks

import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.reactor.mono
import java.time.Duration
import java.util.function.Supplier

/**
 * Coroutine extensions for [ReactiveLockRegistry] and [ReactiveLock].
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */

/**
 * Perform [exclusive] while the lock for [lockKey] is held.
 */
suspend fun <T : Any> ReactiveLockRegistry<*>.withLock(lockKey: Any, exclusive: suspend () -> T): T =
	executeLocked(lockKey, Supplier { mono { exclusive() } }).awaitSingle()

/**
 * Perform [exclusive] while the lock for [lockKey] is held, waiting up to [waitLockDuration].
 */
suspend fun <T : Any> ReactiveLockRegistry<*>.withLock(
	lockKey: Any,
	waitLockDuration: Duration,
	exclusive: suspend () -> T
): T = executeLocked(lockKey, waitLockDuration, Supplier { mono { exclusive() } }).awaitSingle()

/**
 * Acquire this lock, suspending until it becomes available.
 */
suspend fun ReactiveLock.lockAwait() {
	lock().awaitSingleOrNull()
}

/**
 * Acquire this lock with a specific time-to-live, suspending until it becomes available.
 */
suspend fun ReactiveLock.lockAwait(ttl: Duration) {
	lock(ttl).awaitSingleOrNull()
}

/**
 * Try to acquire this lock immediately.
 */
suspend fun ReactiveLock.tryLockAwait(): Boolean = tryLock().awaitSingle()

/**
 * Try to acquire this lock, suspending up to [waitTime].
 */
suspend fun ReactiveLock.tryLockAwait(waitTime: Duration): Boolean = tryLock(waitTime).awaitSingle()

/**
 * Try to acquire this lock with a specific time-to-live, suspending up to [waitTime].
 */
suspend fun ReactiveLock.tryLockAwait(waitTime: Duration, ttl: Duration): Boolean =
	tryLock(waitTime, ttl).awaitSingle()

/**
 * Release this lock if the current client still owns it.
 */
suspend fun ReactiveLock.unlockAwait() {
	unlock().awaitSingleOrNull()
}

/**
 * Indicate whether this client currently holds the lock.
 */
suspend fun ReactiveLock.isAcquiredAwait(): Boolean = isAcquired().awaitSingle()
