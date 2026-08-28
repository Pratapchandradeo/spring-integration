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

import java.util.List;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

/**
 * Coordinator SPI for saga instances.
 * Implementations manage lifecycle, step registration and timeouts.
 * Sending compensation or completion messages is the responsibility of
 * {@link SagaOperations}.
 *
 * @since 7.2
 */
public interface SagaService {

	/**
	 * Start a new saga.
	 * @param sagaId the identifier to use; generated when {@code null}.
	 * @param parentSagaId optional parent identifier for {@link SagaPropagation#REQUIRES_NEW}.
	 * @return the new context.
	 */
	SagaContext begin(@Nullable String sagaId, @Nullable String parentSagaId);

	/**
	 * Return the saga with the given id, or {@code null} if it does not exist.
	 * @param sagaId the saga identifier.
	 * @return the context or {@code null}.
	 */
	@Nullable
	SagaContext get(String sagaId);

	/**
	 * Resolve a saga according to the supplied propagation.
	 * @param sagaId the saga id from the message; may be {@code null}.
	 * @param propagation the propagation mode.
	 * @return the resolution.
	 */
	SagaResolution resolve(@Nullable String sagaId, SagaPropagation propagation);

	/**
	 * Register a compensation/completion step on the saga.
	 * @param sagaId the saga identifier.
	 * @param step the step.
	 */
	void addStep(String sagaId, SagaStep step);

	/**
	 * Mark the saga completed.
	 * @param sagaId the saga identifier.
	 * @return the completed context.
	 */
	SagaContext complete(String sagaId);

	/**
	 * Transition the saga to {@link SagaStatus#COMPENSATING} and return the
	 * registered steps in reverse order for compensation.
	 * @param sagaId the saga identifier.
	 * @return steps to compensate; empty if the saga is not {@link SagaStatus#PENDING}
	 * (already completed, compensating, compensated or failed).
	 */
	List<SagaStep> compensate(String sagaId);

	/**
	 * Mark compensation as finished.
	 * @param sagaId the saga identifier.
	 */
	void markCompensated(String sagaId);

	/**
	 * Mark the saga as failed.
	 * @param sagaId the saga identifier.
	 */
	void markFailed(String sagaId);

	/**
	 * Remove a saga instance.
	 * @param sagaId the saga identifier.
	 */
	void remove(String sagaId);

	/**
	 * Schedule a timeout callback if the saga is still {@link SagaStatus#PENDING}.
	 * @param sagaId the saga identifier.
	 * @param timeout the timeout in milliseconds.
	 * @param timeoutCallback invoked with the saga id when the timeout fires.
	 */
	void scheduleTimeout(String sagaId, long timeout, Consumer<String> timeoutCallback);

	/**
	 * Cancel a previously scheduled timeout.
	 * @param sagaId the saga identifier.
	 */
	void cancelTimeout(String sagaId);

}
