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

import org.jspecify.annotations.Nullable;

import org.springframework.integration.events.IntegrationEvent;

/**
 * Published when a saga fails, including compensation failure.
 *
 * @since 7.2
 */
@SuppressWarnings("serial")
public class SagaFailedEvent extends IntegrationEvent {

	@Serial
	private static final long serialVersionUID = 1L;

	private final String sagaId;

	/**
	 * Construct an event.
	 * @param source the publisher.
	 * @param sagaId the saga identifier.
	 * @param cause the failure cause.
	 */
	public SagaFailedEvent(Object source, String sagaId, @Nullable Throwable cause) {
		super(source, cause);
		this.sagaId = sagaId;
	}

	public String getSagaId() {
		return this.sagaId;
	}

}
