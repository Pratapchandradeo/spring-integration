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

import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.junit.jupiter.api.Test;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.pulsar.PulsarIntegrationTestSupport;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.pulsar.listener.DefaultPulsarMessageListenerContainer;
import org.springframework.pulsar.support.PulsarHeaders;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Java DSL smoke test for Apache Pulsar adapters.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
class PulsarDslTests extends PulsarIntegrationTestSupport {

	@Test
	void outboundToInboundRoundTrip() throws Exception {
		String topic = uniqueName("dsl");
		String subscription = uniqueName("sub");
		try (PulsarClient client = newClient()) {
			AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
			context.registerBean(PulsarClient.class, () -> client);
			context.registerBean("topic", String.class, () -> topic);
			context.registerBean("subscription", String.class, () -> subscription);
			context.register(DslConfig.class);
			context.refresh();
			try {
				MessageChannel input = context.getBean("pulsarOut.input", MessageChannel.class);
				QueueChannel output = context.getBean("fromPulsar", QueueChannel.class);
				input.send(new GenericMessage<>("hello"));
				Message<?> received = output.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("hello");
				assertThat(received.getHeaders().get(PulsarHeaders.TOPIC_NAME)).isNotNull();
			}
			finally {
				DefaultPulsarMessageListenerContainer<?> container = context.getBean(
						DefaultPulsarMessageListenerContainer.class);
				context.close();
				assertThat(container.isRunning()).isFalse();
			}
		}
	}

	@Configuration
	@EnableIntegration
	static class DslConfig {

		@Bean
		PulsarTemplate<String> pulsarTemplate(PulsarClient client) {
			return PulsarIntegrationTestSupport.newTemplate(client);
		}

		@Bean
		DefaultPulsarMessageListenerContainer<String> container(PulsarClient client, String topic, String subscription) {
			return PulsarIntegrationTestSupport.newContainer(client, topic, subscription, Schema.STRING);
		}

		@Bean
		IntegrationFlow pulsarOut(PulsarTemplate<String> pulsarTemplate, String topic) {
			return f -> f.handle(Pulsar.outboundChannelAdapter(pulsarTemplate).topic(topic));
		}

		@Bean
		QueueChannel fromPulsar() {
			return new QueueChannel();
		}

		@Bean
		IntegrationFlow pulsarIn(DefaultPulsarMessageListenerContainer<String> container, QueueChannel fromPulsar) {
			return IntegrationFlow.from(Pulsar.inboundChannelAdapter(container).bindSourceRecord(true))
					.channel(fromPulsar)
					.get();
		}

	}

}
