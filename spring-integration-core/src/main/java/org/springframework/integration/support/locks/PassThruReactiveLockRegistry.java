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
 * A {@link ReactiveLockRegistry} implementation which has no effect.
 * Used when locking itself must be conditional but an extra {@code if} would clutter the code.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see PassThruLockRegistry
 */
public final class PassThruReactiveLockRegistry implements ReactiveLockRegistry<ReactiveLock> {

	@Override
	public ReactiveLock obtain(Object lockKey) {
		return new PassThruReactiveLock();
	}

	private static final class PassThruReactiveLock implements ReactiveLock {

		@Override
		public Mono<Void> lock() {
			return Mono.empty();
		}

		@Override
		public Mono<Void> lock(Duration ttl) {
			return Mono.empty();
		}

		@Override
		public Mono<Boolean> tryLock() {
			return Mono.just(true);
		}

		@Override
		public Mono<Boolean> tryLock(Duration waitTime) {
			return Mono.just(true);
		}

		@Override
		public Mono<Boolean> tryLock(Duration waitTime, Duration ttl) {
			return Mono.just(true);
		}

		@Override
		public Mono<Void> unlock() {
			return Mono.empty();
		}

		@Override
		public Mono<Boolean> isAcquired() {
			return Mono.just(true);
		}

	}

}
