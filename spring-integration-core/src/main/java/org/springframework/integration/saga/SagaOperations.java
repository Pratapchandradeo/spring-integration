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

import org.springframework.messaging.Message;

/**
 * High-level saga operations that update coordinator state and send
 * compensation or completion messages.
 *
 * @since 7.2
 */
public interface SagaOperations {

	/**
	 * Notify listeners that a saga has started.
	 * @param context the new saga context.
	 */
	void notifyStarted(SagaContext context);

	/**
	 * Complete the saga identified by the {@code sagaId} header.
	 * @param message the message carrying the saga id.
	 */
	void complete(Message<?> message);

	/**
	 * Complete the saga with the given id.
	 * @param sagaId the saga identifier.
	 */
	void complete(String sagaId);

	/**
	 * Compensate the saga identified by the {@code sagaId} header.
	 * @param message the message carrying the saga id.
	 */
	void compensate(Message<?> message);

	/**
	 * Compensate the saga with the given id.
	 * @param sagaId the saga identifier.
	 */
	void compensate(String sagaId);

}
