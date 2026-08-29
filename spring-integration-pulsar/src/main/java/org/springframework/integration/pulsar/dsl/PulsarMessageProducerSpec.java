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

import org.apache.pulsar.client.api.Schema;

import org.springframework.integration.dsl.MessageProducerSpec;
import org.springframework.integration.pulsar.inbound.PulsarMessageProducer;
import org.springframework.pulsar.listener.PulsarMessageListenerContainer;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;

/**
 * A {@link MessageProducerSpec} for {@link PulsarMessageProducer}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public class PulsarMessageProducerSpec extends MessageProducerSpec<PulsarMessageProducerSpec, PulsarMessageProducer<?>> {

	@SuppressWarnings({"rawtypes", "unchecked"})
	protected PulsarMessageProducerSpec(PulsarMessageListenerContainer container) {
		super(new PulsarMessageProducer(container));
	}

	/**
	 * Set the header mapper.
	 * @param headerMapper the mapper
	 * @return this spec
	 */
	public PulsarMessageProducerSpec headerMapper(PulsarHeaderMapper headerMapper) {
		this.target.setHeaderMapper(headerMapper);
		return this;
	}

	/**
	 * Emit the native Pulsar message as the payload.
	 * @param receiveRaw whether to emit the raw message
	 * @return this spec
	 */
	public PulsarMessageProducerSpec receiveRaw(boolean receiveRaw) {
		this.target.setReceiveRaw(receiveRaw);
		return this;
	}

	/**
	 * Bind the native Pulsar message as {@code sourceData}.
	 * @param bindSourceRecord whether to bind the source record
	 * @return this spec
	 */
	public PulsarMessageProducerSpec bindSourceRecord(boolean bindSourceRecord) {
		this.target.setBindSourceRecord(bindSourceRecord);
		return this;
	}

	/**
	 * Set the schema on the container if the user has not already set one.
	 * @param schema the schema
	 * @return this spec
	 */
	@SuppressWarnings({"rawtypes", "unchecked"})
	public PulsarMessageProducerSpec schema(Schema schema) {
		this.target.setSchema(schema);
		return this;
	}

}
