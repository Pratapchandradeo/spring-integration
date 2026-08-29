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

package org.springframework.integration.pulsar;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.springframework.pulsar.core.ConsumerBuilderCustomizer;
import org.springframework.pulsar.core.DefaultPulsarConsumerFactory;
import org.springframework.pulsar.core.DefaultPulsarProducerFactory;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.pulsar.listener.DefaultPulsarMessageListenerContainer;
import org.springframework.pulsar.listener.PulsarContainerProperties;
import org.springframework.pulsar.test.support.PulsarTestContainerSupport;

/**
 * Shared Testcontainers wiring for Apache Pulsar integration tests.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public abstract class PulsarIntegrationTestSupport implements PulsarTestContainerSupport {

	protected PulsarClient newClient() throws Exception {
		return PulsarClient.builder().serviceUrl(PulsarTestContainerSupport.getPulsarBrokerUrl()).build();
	}

	protected static <T> PulsarTemplate<T> newTemplate(PulsarClient client) {
		return new PulsarTemplate<>(new DefaultPulsarProducerFactory<>(client));
	}

	protected static <T> DefaultPulsarMessageListenerContainer<T> newContainer(PulsarClient client, String topic,
			String subscription, Schema<T> schema) {

		DefaultPulsarConsumerFactory<T> consumerFactory = new DefaultPulsarConsumerFactory<>(client,
				List.of((ConsumerBuilderCustomizer<T>) (builder) -> {
					builder.topic(topic);
					builder.subscriptionName(subscription);
					builder.subscriptionInitialPosition(
							org.apache.pulsar.client.api.SubscriptionInitialPosition.Earliest);
					builder.ackTimeout(1, TimeUnit.SECONDS);
				}));
		PulsarContainerProperties properties = new PulsarContainerProperties();
		properties.setSchema(schema);
		properties.setAckMode(AckMode.RECORD);
		return new DefaultPulsarMessageListenerContainer<>(consumerFactory, properties);
	}

	protected static String uniqueName(String prefix) {
		return prefix + "-" + UUID.randomUUID();
	}

}
