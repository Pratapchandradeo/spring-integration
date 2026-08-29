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

package org.springframework.integration.pulsar.outbound;

import java.util.concurrent.TimeUnit;

import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.junit.jupiter.api.Test;

import org.springframework.expression.common.LiteralExpression;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.pulsar.PulsarIntegrationTestSupport;
import org.springframework.integration.pulsar.support.PulsarSendFailureException;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.pulsar.core.PulsarTemplate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Testcontainers tests for {@link PulsarMessageHandler}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
class PulsarMessageHandlerIntegrationTests extends PulsarIntegrationTestSupport
		implements TestApplicationContextAware {

	@Test
	void sendAndConsumeString() throws Exception {
		String topic = uniqueName("out");
		try (PulsarClient client = newClient()) {
			PulsarTemplate<String> template = newTemplate(client);
			PulsarMessageHandler<String> handler = handler(template);
			handler.setTopic(topic);

			handler.handleMessage(new GenericMessage<>("hello")).block();

			try (Consumer<String> consumer = client.newConsumer(Schema.STRING)
					.topic(topic)
					.subscriptionName(uniqueName("sub"))
					.subscriptionType(SubscriptionType.Shared)
					.subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
					.subscribe()) {
				assertThat(consumer.receive(10, TimeUnit.SECONDS).getValue()).isEqualTo("hello");
			}
		}
	}

	@Test
	void topicExpressionRoutesToHeaderTopic() throws Exception {
		String topic = uniqueName("out-expr");
		try (PulsarClient client = newClient()) {
			PulsarTemplate<String> template = newTemplate(client);
			PulsarMessageHandler<String> handler = handler(template);
			handler.setTopicExpression(
					new org.springframework.expression.spel.standard.SpelExpressionParser()
							.parseExpression("headers['dest']"));

			handler.handleMessage(MessageBuilder.withPayload("routed").setHeader("dest", topic).build()).block();

			try (Consumer<String> consumer = client.newConsumer(Schema.STRING)
					.topic(topic)
					.subscriptionName(uniqueName("sub"))
					.subscriptionType(SubscriptionType.Shared)
					.subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
					.subscribe()) {
				assertThat(consumer.receive(10, TimeUnit.SECONDS).getValue()).isEqualTo("routed");
			}
		}
	}

	@Test
	void syncSuccessChannelReceivesMessageId() throws Exception {
		String topic = uniqueName("out-sync");
		try (PulsarClient client = newClient()) {
			PulsarTemplate<String> template = newTemplate(client);
			QueueChannel success = new QueueChannel();
			PulsarMessageHandler<String> handler = handler(template);
			handler.setTopic(topic);
			handler.setSync(true);
			handler.setSendSuccessChannel(success);

			handler.handleMessage(new GenericMessage<>("sync")).block();

			Message<?> successMessage = success.receive(5_000);
			assertThat(successMessage).isNotNull();
			assertThat(successMessage.getPayload()).isInstanceOf(MessageId.class);
		}
	}

	@Test
	void closedClientPublishesSendFailure() throws Exception {
		String topic = uniqueName("out-fail");
		PulsarClient client = newClient();
		PulsarTemplate<String> template = newTemplate(client);
		client.close();
		QueueChannel failure = new QueueChannel();
		PulsarMessageHandler<String> handler = handler(template);
		handler.setTopic(topic);
		handler.setSendFailureChannel(failure);

		handler.handleMessage(new GenericMessage<>("nope"))
				.onErrorResume((ex) -> reactor.core.publisher.Mono.empty())
				.block();

		Message<?> error = failure.receive(5_000);
		assertThat(error).isInstanceOf(ErrorMessage.class);
		assertThat(error.getPayload()).isInstanceOf(PulsarSendFailureException.class);
		assertThat(((PulsarSendFailureException) error.getPayload()).getTopic()).isEqualTo(topic);
	}

	@Test
	void keyExpressionVisibleOnConsumedMessage() throws Exception {
		String topic = uniqueName("out-key");
		try (PulsarClient client = newClient()) {
			PulsarTemplate<String> template = newTemplate(client);
			PulsarMessageHandler<String> handler = handler(template);
			handler.setTopic(topic);
			handler.setKeyExpression(new LiteralExpression("k"));

			handler.handleMessage(new GenericMessage<>("keyed")).block();

			try (Consumer<String> consumer = client.newConsumer(Schema.STRING)
					.topic(topic)
					.subscriptionName(uniqueName("sub"))
					.subscriptionType(SubscriptionType.Shared)
					.subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
					.subscribe()) {
				assertThat(consumer.receive(10, TimeUnit.SECONDS).getKey()).isEqualTo("k");
			}
		}
	}

	private PulsarMessageHandler<String> handler(PulsarTemplate<String> template) {
		PulsarMessageHandler<String> handler = new PulsarMessageHandler<>(template);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		handler.afterPropertiesSet();
		return handler;
	}

}
