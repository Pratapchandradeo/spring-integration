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

package org.springframework.integration.pulsar.dsl;

import org.springframework.pulsar.core.PulsarOperations;
import org.springframework.pulsar.listener.PulsarMessageListenerContainer;

/**
 * Factory class for Apache Pulsar components in the Java DSL.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public final class Pulsar {

	private Pulsar() {
	}

	/**
	 * Create an inbound adapter spec around a fully configured listener container.
	 * @param container the container
	 * @param <T> the record type
	 * @return the spec
	 */
	public static <T> PulsarMessageProducerSpec inboundChannelAdapter(PulsarMessageListenerContainer container) {
		return new PulsarMessageProducerSpec(container);
	}

	/**
	 * Create an outbound adapter spec around a {@link PulsarOperations} (typically a
	 * {@code PulsarTemplate}).
	 * @param pulsarOperations the operations
	 * @param <T> the payload type
	 * @return the spec
	 */
	public static <T> PulsarMessageHandlerSpec outboundChannelAdapter(PulsarOperations<T> pulsarOperations) {
		return new PulsarMessageHandlerSpec(pulsarOperations);
	}

}
