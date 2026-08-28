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

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;

/**
 * Mutable state of a single saga instance.
 *
 * @since 7.2
 */
public class SagaContext implements Serializable {

	@Serial
	private static final long serialVersionUID = 1L;

	private final String sagaId;

	private final @Nullable String parentSagaId;

	private volatile SagaStatus status = SagaStatus.PENDING;

	@SuppressWarnings("serial")
	private final List<SagaStep> steps = new ArrayList<>();

	private final long createdAt = System.currentTimeMillis();

	/**
	 * Construct a new pending saga.
	 * @param sagaId the saga identifier.
	 * @param parentSagaId the parent saga identifier when started with
	 * {@link SagaPropagation#REQUIRES_NEW}; may be {@code null}.
	 */
	public SagaContext(String sagaId, @Nullable String parentSagaId) {
		Assert.hasText(sagaId, "'sagaId' must not be empty");
		this.sagaId = sagaId;
		this.parentSagaId = parentSagaId;
	}

	public String getSagaId() {
		return this.sagaId;
	}

	public @Nullable String getParentSagaId() {
		return this.parentSagaId;
	}

	public SagaStatus getStatus() {
		return this.status;
	}

	void setStatus(SagaStatus status) {
		Assert.notNull(status, "'status' must not be null");
		this.status = status;
	}

	void addStep(SagaStep step) {
		Assert.notNull(step, "'step' must not be null");
		this.steps.add(step);
	}

	/**
	 * Return an unmodifiable snapshot of registered steps in registration order.
	 * @return the steps.
	 */
	public List<SagaStep> getSteps() {
		return Collections.unmodifiableList(new ArrayList<>(this.steps));
	}

	public long getCreatedAt() {
		return this.createdAt;
	}

	@Override
	public String toString() {
		return "SagaContext[sagaId=" + this.sagaId + ", parentSagaId=" + this.parentSagaId +
				", status=" + this.status + ", steps=" + this.steps.size() + "]";
	}

}
