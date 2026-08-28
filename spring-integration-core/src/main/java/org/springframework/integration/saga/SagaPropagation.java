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

/**
 * Saga context propagation modes, analogous to transaction propagation.
 *
 * @author Spring
 *
 * @since 7.2
 */
public enum SagaPropagation {

	/**
	 * Join an existing saga or start a new one if none is present.
	 */
	REQUIRED,

	/**
	 * Always start a new saga. The current saga (if any) becomes the parent.
	 */
	REQUIRES_NEW,

	/**
	 * A saga must already be present; otherwise fail.
	 */
	MANDATORY,

	/**
	 * Join an existing saga if present; otherwise run without a saga.
	 */
	SUPPORTS,

	/**
	 * Run without a saga even if one is present on the message.
	 */
	NOT_SUPPORTED,

	/**
	 * Fail if a saga is already present.
	 */
	NEVER

}
