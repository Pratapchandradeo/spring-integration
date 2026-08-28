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

import org.springframework.messaging.Message;
import org.springframework.messaging.MessagingException;

/**
 * Exception thrown for saga lifecycle or propagation failures.
 *
 * @since 7.2
 */
@SuppressWarnings("serial")
public class SagaException extends MessagingException {

	@Serial
	private static final long serialVersionUID = 1L;

	/**
	 * Construct an exception with the supplied description.
	 * @param description the description.
	 */
	public SagaException(String description) {
		super(description);
	}

	/**
	 * Construct an exception with the supplied description and cause.
	 * @param description the description.
	 * @param cause the cause.
	 */
	public SagaException(String description, @Nullable Throwable cause) {
		super(description, cause);
	}

	/**
	 * Construct an exception associated with a failed message.
	 * @param message the failed message.
	 * @param description the description.
	 */
	public SagaException(Message<?> message, String description) {
		super(message, description);
	}

	/**
	 * Construct an exception associated with a failed message and cause.
	 * @param message the failed message.
	 * @param description the description.
	 * @param cause the cause.
	 */
	public SagaException(Message<?> message, String description, @Nullable Throwable cause) {
		super(message, description, cause);
	}

}
