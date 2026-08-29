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

package org.springframework.integration.pulsar.support;

/**
 * Headers specific to Spring Integration Apache Pulsar components.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public final class PulsarIntegrationHeaders {

	private PulsarIntegrationHeaders() {
	}

	/**
	 * Header name for the Spring Pulsar {@code Acknowledgement} when the inbound
	 * container is configured with {@code AckMode.MANUAL}.
	 * <p>
	 * The header value is {@code org.springframework.pulsar.listener.Acknowledgement}.
	 * Call {@code acknowledge()} or {@code nack()} on that object. This is not
	 * {@link org.springframework.integration.IntegrationMessageHeaderAccessor#ACKNOWLEDGMENT_CALLBACK}.
	 */
	public static final String ACKNOWLEDGMENT = "pulsar_acknowledgment";

}
