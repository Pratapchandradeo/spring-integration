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

import org.jspecify.annotations.Nullable;

/**
 * Result of resolving a saga for a message according to {@link SagaPropagation}.
 *
 * @param context the saga context when participating; {@code null} when skipped.
 * @param started {@code true} if this resolution created the saga.
 * @param skipped {@code true} if the call should proceed without saga participation.
 *
 * @since 7.2
 */
public record SagaResolution(@Nullable SagaContext context, boolean started, boolean skipped) {

	/**
	 * A resolution that does not participate in a saga.
	 * @return the skipped resolution.
	 */
	public static SagaResolution skip() {
		return new SagaResolution(null, false, true);
	}

	/**
	 * A resolution that joins or starts a saga.
	 * @param context the saga context.
	 * @param started whether this call started the saga.
	 * @return the participating resolution.
	 */
	public static SagaResolution participating(SagaContext context, boolean started) {
		return new SagaResolution(context, started, false);
	}

}
