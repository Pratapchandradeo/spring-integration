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

/**
 * A {@link ReactiveLockRegistry} that supports the removal of aged locks
 * that are not currently locked.
 *
 * @param <L> the expected class of the lock implementation
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see ExpirableLockRegistry
 */
public interface ExpirableReactiveLockRegistry<L extends ReactiveLock> extends ReactiveLockRegistry<L> {

	/**
	 * Remove locks last acquired more than {@code age} milliseconds ago that are not currently locked.
	 * @param age the time since the lock was last obtained
	 */
	void expireUnusedOlderThan(long age);

}
