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

package org.springframework.integration.saga;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.integration.support.locks.DefaultLockRegistry;
import org.springframework.integration.support.locks.LockRegistry;
import org.springframework.integration.support.management.ManageableLifecycle;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * In-memory {@link SagaService}. State is not persisted and is lost on JVM failure.
 * Not suitable for clustered production use.
 * {@link #start()} creates the timeout scheduler; {@link #stop()} shuts it down
 * and clears in-memory state. A subsequent {@link #start()} creates a new scheduler.
 * The service is a {@link org.springframework.context.SmartLifecycle} and starts
 * automatically with the application context.
 *
 * @since 7.2
 */
public class InMemorySagaService implements SagaService, SmartLifecycle, ManageableLifecycle, DisposableBean {

	private final ConcurrentMap<String, SagaContext> sagas = new ConcurrentHashMap<>();

	private final ConcurrentMap<String, ScheduledFuture<?>> timeouts = new ConcurrentHashMap<>();

	private final LockRegistry<?> lockRegistry = new DefaultLockRegistry();

	private final Lock lifecycleLock = new ReentrantLock();

	private volatile @Nullable ScheduledExecutorService scheduler;

	private volatile boolean running;

	@Override
	public SagaContext begin(@Nullable String sagaId, @Nullable String parentSagaId) {
		String idToUse = StringUtils.hasText(sagaId) ? sagaId : UUID.randomUUID().toString();
		return doWithLock(idToUse, () -> {
			if (this.sagas.containsKey(idToUse)) {
				throw new SagaException("A saga with id '" + idToUse + "' already exists");
			}
			SagaContext context = new SagaContext(idToUse, parentSagaId);
			this.sagas.put(idToUse, context);
			return context;
		});
	}

	@Override
	public @Nullable SagaContext get(String sagaId) {
		Assert.hasText(sagaId, "'sagaId' must not be empty");
		return this.sagas.get(sagaId);
	}

	@Override
	public SagaResolution resolve(@Nullable String sagaId, SagaPropagation propagation) {
		Assert.notNull(propagation, "'propagation' must not be null");
		String existingId = sagaId;
		boolean hasSaga = StringUtils.hasText(existingId) && this.sagas.containsKey(existingId);
		return switch (propagation) {
			case REQUIRED -> {
				if (hasSaga) {
					yield SagaResolution.participating(required(Objects.requireNonNull(existingId)), false);
				}
				yield SagaResolution.participating(begin(existingId, null), true);
			}
			case REQUIRES_NEW -> SagaResolution.participating(begin(null, existingId), true);
			case MANDATORY -> {
				if (!hasSaga) {
					throw new SagaException("Saga propagation MANDATORY requires an existing saga");
				}
				yield SagaResolution.participating(required(Objects.requireNonNull(existingId)), false);
			}
			case SUPPORTS -> {
				if (hasSaga) {
					yield SagaResolution.participating(required(Objects.requireNonNull(existingId)), false);
				}
				yield SagaResolution.skip();
			}
			case NOT_SUPPORTED -> SagaResolution.skip();
			case NEVER -> {
				if (hasSaga) {
					throw new SagaException("Saga propagation NEVER cannot run inside an existing saga");
				}
				yield SagaResolution.skip();
			}
		};
	}

	@Override
	public void addStep(String sagaId, SagaStep step) {
		doWithLock(sagaId, () -> {
			SagaContext context = required(sagaId);
			assertPending(context, "add a step");
			context.addStep(step);
			return null;
		});
	}

	@Override
	public SagaContext complete(String sagaId) {
		return doWithLock(sagaId, () -> {
			SagaContext context = required(sagaId);
			assertPending(context, "complete");
			context.setStatus(SagaStatus.COMPLETED);
			cancelTimeout(sagaId);
			return context;
		});
	}

	@Override
	public List<SagaStep> compensate(String sagaId) {
		return doWithLock(sagaId, () -> {
			SagaContext context = required(sagaId);
			if (context.getStatus() != SagaStatus.PENDING) {
				return Collections.emptyList();
			}
			context.setStatus(SagaStatus.COMPENSATING);
			cancelTimeout(sagaId);
			List<SagaStep> steps = new ArrayList<>(context.getSteps());
			Collections.reverse(steps);
			return steps;
		});
	}

	@Override
	public void markCompensated(String sagaId) {
		doWithLock(sagaId, () -> {
			SagaContext context = required(sagaId);
			if (context.getStatus() != SagaStatus.COMPENSATING && context.getStatus() != SagaStatus.COMPENSATED) {
				throw new SagaException("Cannot mark saga '" + sagaId + "' compensated from status " +
						context.getStatus());
			}
			context.setStatus(SagaStatus.COMPENSATED);
			return null;
		});
	}

	@Override
	public void markFailed(String sagaId) {
		doWithLock(sagaId, () -> {
			required(sagaId).setStatus(SagaStatus.FAILED);
			cancelTimeout(sagaId);
			return null;
		});
	}

	@Override
	public void remove(String sagaId) {
		doWithLock(sagaId, () -> {
			cancelTimeout(sagaId);
			this.sagas.remove(sagaId);
			return null;
		});
	}

	@Override
	public void scheduleTimeout(String sagaId, long timeout, Consumer<String> timeoutCallback) {
		Assert.hasText(sagaId, "'sagaId' must not be empty");
		Assert.isTrue(timeout > 0, "'timeout' must be positive");
		Assert.notNull(timeoutCallback, "'timeoutCallback' must not be null");
		this.lifecycleLock.lock();
		try {
			ScheduledExecutorService schedulerToUse = this.scheduler;
			if (!this.running || schedulerToUse == null) {
				throw new SagaException("InMemorySagaService is not running");
			}
			cancelTimeout(sagaId);
			ScheduledFuture<?> future = schedulerToUse.schedule(() -> fireTimeout(sagaId, timeoutCallback),
					timeout, TimeUnit.MILLISECONDS);
			this.timeouts.put(sagaId, future);
		}
		finally {
			this.lifecycleLock.unlock();
		}
	}

	@Override
	public void cancelTimeout(String sagaId) {
		ScheduledFuture<?> future = this.timeouts.remove(sagaId);
		if (future != null) {
			future.cancel(false);
		}
	}

	@Override
	public boolean isAutoStartup() {
		return true;
	}

	@Override
	public void start() {
		this.lifecycleLock.lock();
		try {
			if (!this.running) {
				this.scheduler = createScheduler();
				this.running = true;
			}
		}
		finally {
			this.lifecycleLock.unlock();
		}
	}

	@Override
	public void stop() {
		this.lifecycleLock.lock();
		try {
			this.running = false;
			ScheduledExecutorService schedulerToStop = this.scheduler;
			this.scheduler = null;
			this.timeouts.forEach((id, future) -> future.cancel(false));
			this.timeouts.clear();
			this.sagas.clear();
			if (schedulerToStop != null) {
				schedulerToStop.shutdownNow();
			}
		}
		finally {
			this.lifecycleLock.unlock();
		}
	}

	@Override
	public boolean isRunning() {
		return this.running;
	}

	@Override
	public void destroy() {
		stop();
	}

	private void fireTimeout(String sagaId, Consumer<String> timeoutCallback) {
		this.timeouts.remove(sagaId);
		if (!this.running) {
			return;
		}
		boolean stillPending = doWithLock(sagaId, () -> {
			SagaContext context = this.sagas.get(sagaId);
			return context != null && context.getStatus() == SagaStatus.PENDING;
		});
		if (stillPending) {
			timeoutCallback.accept(sagaId);
		}
	}

	private static ScheduledExecutorService createScheduler() {
		return Executors.newSingleThreadScheduledExecutor((runnable) -> {
			Thread thread = new Thread(runnable, "saga-timeout");
			thread.setDaemon(true);
			return thread;
		});
	}

	private SagaContext required(String sagaId) {
		SagaContext context = this.sagas.get(sagaId);
		if (context == null) {
			throw new SagaException("No saga found with id '" + sagaId + "'");
		}
		return context;
	}

	private static void assertPending(SagaContext context, String action) {
		if (context.getStatus() != SagaStatus.PENDING) {
			throw new SagaException("Cannot " + action + " for saga '" + context.getSagaId() +
					"' in status " + context.getStatus());
		}
	}

	private <T> T doWithLock(String sagaId, Supplier<T> action) {
		Assert.hasText(sagaId, "'sagaId' must not be empty");
		try {
			return this.lockRegistry.executeLocked(sagaId, action::get);
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			throw new SagaException("Interrupted while locking saga '" + sagaId + "'", ex);
		}
	}

}
