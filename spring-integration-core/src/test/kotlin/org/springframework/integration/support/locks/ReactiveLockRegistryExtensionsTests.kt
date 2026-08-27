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

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicInteger

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class ReactiveLockRegistryExtensionsTests {

	@Test
	fun executeLockedSuspendsExclusively() {
		runBlocking {
			val registry = DefaultReactiveLockRegistry()
			val concurrent = AtomicInteger()
			val max = AtomicInteger()

			val result = registry.withLock("co") {
				val now = concurrent.incrementAndGet()
				max.accumulateAndGet(now, Integer::max)
				delay(30)
				concurrent.decrementAndGet()
				"done"
			}

			assertThat(result).isEqualTo("done")
			assertThat(max.get()).isEqualTo(1)
		}
	}

	@Test
	fun lockAwaitAndUnlockAwait() {
		runBlocking {
			val registry = DefaultReactiveLockRegistry()
			val lock = registry.obtain("await")
			lock.lockAwait()
			assertThat(lock.isAcquiredAwait()).isTrue()
			lock.unlockAwait()
			assertThat(lock.isAcquiredAwait()).isFalse()
		}
	}

	@Test
	fun tryLockAwaitWhenFree() {
		runBlocking {
			val registry = DefaultReactiveLockRegistry()
			val lock = registry.obtain("try")
			assertThat(lock.tryLockAwait()).isTrue()
			lock.unlockAwait()
		}
	}

}
