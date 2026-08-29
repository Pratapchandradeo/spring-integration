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

package org.springframework.integration.pulsar.inbound;

import java.time.Duration;

import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.handler.AbstractMessageHandler;
import org.springframework.integration.pulsar.PulsarIntegrationTestSupport;
import org.springframework.integration.pulsar.support.PulsarIntegrationHeaders;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.pulsar.listener.Acknowledgement;
import org.springframework.pulsar.listener.DefaultPulsarMessageListenerContainer;
import org.springframework.pulsar.support.PulsarHeaders;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Testcontainers tests for {@link PulsarMessageProducer}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
class PulsarMessageProducerIntegrationTests extends PulsarIntegrationTestSupport
		implements TestApplicationContextAware {

	@Test
	void containerSmokeTestDeliversWithoutSiProducer() throws Exception {
		String topic = uniqueName("smoke");
		String subscription = uniqueName("sub");
		try (PulsarClient client = newClient()) {
			QueueChannel output = new QueueChannel();
			DefaultPulsarMessageListenerContainer<String> container = newContainer(client, topic, subscription,
					Schema.STRING);
			container.setupMessageListener(
					(org.springframework.pulsar.listener.PulsarRecordMessageListener<String>) (consumer, msg) ->
							output.send(new org.springframework.messaging.support.GenericMessage<>(msg.getValue())));
			container.start();
			try {
				assertThat(container.isRunning()).isTrue();
				PulsarTemplate<String> template = newTemplate(client);
				template.send(topic, "smoke");
				assertThat(output.receive(15_000)).isNotNull().extracting(Message::getPayload).isEqualTo("smoke");
			}
			finally {
				container.stop();
			}
		}
	}

	@Test
	void consumeStringWithTopicAndMessageIdHeaders() throws Exception {
		String topic = uniqueName("in");
		String subscription = uniqueName("sub");
		try (PulsarClient client = newClient()) {
			QueueChannel output = new QueueChannel();
			DefaultPulsarMessageListenerContainer<String> container = newContainer(client, topic, subscription,
					Schema.STRING);
			PulsarMessageProducer<String> producer = producer(container, output);
			startAndWait(producer, container);
			try {
				PulsarTemplate<String> template = newTemplate(client);
				template.send(topic, "hi");
				Message<?> received = output.receive(15_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("hi");
				assertThat(received.getHeaders().get(PulsarHeaders.TOPIC_NAME)).isNotNull();
				assertThat(received.getHeaders().get(PulsarHeaders.MESSAGE_ID)).isNotNull();
			}
			finally {
				producer.stop();
			}
		}
	}

	@Test
	void errorChannelAcksSoNoRedelivery() throws Exception {
		String topic = uniqueName("in-err");
		String subscription = uniqueName("sub");
		try (PulsarClient client = newClient()) {
			DirectChannel output = new DirectChannel();
			output.subscribe(new AbstractMessageHandler() {

				@Override
				protected void handleMessageInternal(Message<?> message) {
					throw new MessageHandlingException(message, "downstream");
				}

			});
			QueueChannel errorChannel = new QueueChannel();
			DefaultPulsarMessageListenerContainer<String> container = newContainer(client, topic, subscription,
					Schema.STRING);
			PulsarMessageProducer<String> producer = producer(container, output);
			producer.setErrorChannel(errorChannel);
			startAndWait(producer, container);
			try {
				newTemplate(client).send(topic, "x");
				assertThat(errorChannel.receive(10_000)).isInstanceOf(ErrorMessage.class);
				Awaitility.await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(5))
						.untilAsserted(() -> assertThat(errorChannel.receive(0)).isNull());
			}
			finally {
				producer.stop();
			}
		}
	}

	@Test
	void stopThenStartDeliversOnlyAfterRestart() throws Exception {
		String topic = uniqueName("in-life");
		String subscription = uniqueName("sub");
		try (PulsarClient client = newClient()) {
			QueueChannel output = new QueueChannel();
			DefaultPulsarMessageListenerContainer<String> container = newContainer(client, topic, subscription,
					Schema.STRING);
			PulsarMessageProducer<String> producer = producer(container, output);
			startAndWait(producer, container);
			PulsarTemplate<String> template = newTemplate(client);
			try {
				template.send(topic, "first");
				assertThat(output.receive(10_000)).isNotNull().extracting(Message::getPayload).isEqualTo("first");
				producer.stop();
				template.send(topic, "second");
				assertThat(output.receive(2_000)).isNull();
				producer.start();
				assertThat(output.receive(10_000)).isNotNull().extracting(Message::getPayload).isEqualTo("second");
			}
			finally {
				producer.stop();
			}
		}
	}

	@Test
	void manualAckWithoutAcknowledgeIsRedelivered() throws Exception {
		String topic = uniqueName("in-man");
		String subscription = uniqueName("sub");
		try (PulsarClient client = newClient()) {
			QueueChannel output = new QueueChannel();
			DefaultPulsarMessageListenerContainer<String> container = newContainer(client, topic, subscription,
					Schema.STRING);
			container.getContainerProperties().setAckMode(AckMode.MANUAL);
			PulsarMessageProducer<String> producer = producer(container, output);
			startAndWait(producer, container);
			try {
				newTemplate(client).send(topic, "manual");
				Message<?> first = output.receive(10_000);
				assertThat(first).isNotNull();
				assertThat(first.getPayload()).isEqualTo("manual");
				Message<?> redelivered = output.receive(8_000);
				assertThat(redelivered).isNotNull();
				assertThat(redelivered.getPayload()).isEqualTo("manual");
				Acknowledgement acknowledgement = redelivered.getHeaders()
						.get(PulsarIntegrationHeaders.ACKNOWLEDGMENT, Acknowledgement.class);
				assertThat(acknowledgement).isNotNull();
				acknowledgement.acknowledge();
				assertThat(output.receive(3_000)).isNull();
			}
			finally {
				producer.stop();
			}
		}
	}

	private PulsarMessageProducer<String> producer(DefaultPulsarMessageListenerContainer<String> container,
			org.springframework.messaging.MessageChannel output) {

		PulsarMessageProducer<String> producer = new PulsarMessageProducer<>(container);
		producer.setOutputChannel(output);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		producer.setHeaderMapper(new org.springframework.pulsar.support.header.ToStringPulsarHeaderMapper());
		return producer;
	}

	private static void startAndWait(PulsarMessageProducer<String> producer,
			DefaultPulsarMessageListenerContainer<String> container) {

		producer.afterPropertiesSet();
		producer.start();
		org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10))
				.untilAsserted(() -> {
					assertThat(producer.isRunning()).isTrue();
					assertThat(container.isRunning()).isTrue();
				});
	}

}
