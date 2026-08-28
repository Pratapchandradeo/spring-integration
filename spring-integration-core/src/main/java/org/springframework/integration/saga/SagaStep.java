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

import org.jspecify.annotations.Nullable;

import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * A registered participant step in a saga, including optional compensation
 * and completion destinations and the message to replay to those destinations.
 *
 * @since 7.2
 */
public class SagaStep implements Serializable {

	@Serial
	private static final long serialVersionUID = 1L;

	private final @Nullable String compensationChannelName;

	private final @Nullable String completionChannelName;

	@SuppressWarnings("serial")
	private final Message<?> message;

	/**
	 * Construct a step.
	 * @param compensationChannelName the compensation channel bean name; may be {@code null}.
	 * @param completionChannelName the completion channel bean name; may be {@code null}.
	 * @param message the message to send to those channels.
	 */
	public SagaStep(@Nullable String compensationChannelName, @Nullable String completionChannelName,
			Message<?> message) {

		Assert.notNull(message, "'message' must not be null");
		this.compensationChannelName = compensationChannelName;
		this.completionChannelName = completionChannelName;
		this.message = message;
	}

	public @Nullable String getCompensationChannelName() {
		return this.compensationChannelName;
	}

	public @Nullable String getCompletionChannelName() {
		return this.completionChannelName;
	}

	public Message<?> getMessage() {
		return this.message;
	}

}
