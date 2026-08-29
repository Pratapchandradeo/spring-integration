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

import java.util.concurrent.atomic.AtomicReference;

import org.apache.pulsar.client.api.Consumer;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.handler.AbstractMessageHandler;
import org.springframework.integration.pulsar.support.PulsarIntegrationHeaders;
import org.springframework.integration.pulsar.support.PulsarRawMessageErrorMessageStrategy;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.pulsar.listener.Acknowledgement;
import org.springframework.pulsar.listener.PulsarAcknowledgingMessageListener;
import org.springframework.pulsar.listener.PulsarContainerProperties;
import org.springframework.pulsar.listener.PulsarMessageListenerContainer;
import org.springframework.pulsar.listener.PulsarRecordMessageListener;
import org.springframework.pulsar.support.PulsarHeaders;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link PulsarMessageProducer}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
class PulsarMessageProducerTests implements TestApplicationContextAware {

	@SuppressWarnings("rawtypes")
	private static PulsarMessageListenerContainer container(AckMode ackMode) {
		org.springframework.pulsar.listener.AbstractPulsarMessageListenerContainer container =
				mock(org.springframework.pulsar.listener.AbstractPulsarMessageListenerContainer.class);
		PulsarContainerProperties properties = new PulsarContainerProperties("topic");
		properties.setAckMode(ackMode);
		org.mockito.Mockito.when(container.getContainerProperties()).thenReturn(properties);
		return container;
	}

	@Test
	void existingListenerRejected() {
		org.springframework.pulsar.listener.AbstractPulsarMessageListenerContainer<?> container =
				mock(org.springframework.pulsar.listener.AbstractPulsarMessageListenerContainer.class);
		PulsarContainerProperties properties = new PulsarContainerProperties("topic");
		properties.setMessageListener(mock(PulsarRecordMessageListener.class));
		org.mockito.Mockito.when(container.getContainerProperties()).thenReturn(properties);

		assertThatIllegalArgumentException()
				.isThrownBy(() -> new PulsarMessageProducer<>(container))
				.withMessageContaining("already have a listener");
	}

	@Test
	void recordModeInstallsRecordListener() {
		PulsarMessageListenerContainer container = container(AckMode.RECORD);
		PulsarMessageProducer<String> producer = producer(container, new QueueChannel());
		producer.afterPropertiesSet();

		ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
		verify(container).setupMessageListener(captor.capture());
		assertThat(captor.getValue()).isInstanceOf(PulsarAcknowledgingMessageListener.class);
	}

	@Test
	@SuppressWarnings("unchecked")
	void manualModePutsAcknowledgmentHeader() {
		PulsarMessageListenerContainer container = container(AckMode.MANUAL);
		QueueChannel output = new QueueChannel();
		PulsarMessageProducer<String> producer = producer(container, output);
		producer.afterPropertiesSet();

		ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
		verify(container).setupMessageListener(captor.capture());
		assertThat(captor.getValue()).isInstanceOf(PulsarAcknowledgingMessageListener.class);

		Acknowledgement acknowledgement = mock(Acknowledgement.class);
		org.apache.pulsar.client.api.Message<String> pulsarMessage = pulsarMessage("hi");
		((PulsarAcknowledgingMessageListener<String>) captor.getValue())
				.received(mock(Consumer.class), pulsarMessage, acknowledgement);

		Message<?> received = output.receive(0);
		assertThat(received).isNotNull();
		assertThat(received.getHeaders().get(PulsarIntegrationHeaders.ACKNOWLEDGMENT)).isSameAs(acknowledgement);
		assertThat(received.getPayload()).isEqualTo("hi");
	}

	@Test
	@SuppressWarnings("unchecked")
	void receiveRawEmitsNativeMessage() {
		PulsarMessageListenerContainer container = container(AckMode.RECORD);
		QueueChannel output = new QueueChannel();
		PulsarMessageProducer<String> producer = producer(container, output);
		producer.setReceiveRaw(true);
		producer.afterPropertiesSet();

		org.apache.pulsar.client.api.Message<String> pulsarMessage = pulsarMessage("hi");
		deliver(container, pulsarMessage);

		Message<?> received = output.receive(0);
		assertThat(received).isNotNull();
		assertThat(received.getPayload()).isSameAs(pulsarMessage);
	}

	@Test
	@SuppressWarnings("unchecked")
	void bindSourceRecordPutsSourceData() {
		PulsarMessageListenerContainer container = container(AckMode.RECORD);
		QueueChannel output = new QueueChannel();
		PulsarMessageProducer<String> producer = producer(container, output);
		producer.setBindSourceRecord(true);
		producer.afterPropertiesSet();

		org.apache.pulsar.client.api.Message<String> pulsarMessage = pulsarMessage("hi");
		deliver(container, pulsarMessage);

		Message<?> received = output.receive(0);
		assertThat(received).isNotNull();
		assertThat(received.getHeaders().get(org.springframework.integration.IntegrationMessageHeaderAccessor.SOURCE_DATA))
				.isSameAs(pulsarMessage);
	}

	@Test
	void startStopDelegateToContainer() {
		PulsarMessageListenerContainer container = container(AckMode.RECORD);
		PulsarMessageProducer<String> producer = producer(container, new QueueChannel());
		producer.afterPropertiesSet();
		producer.start();
		producer.stop();
		verify(container).start();
		verify(container).stop();
	}

	@Test
	void pauseResumeTracksLocalFlag() {
		PulsarMessageListenerContainer container = container(AckMode.RECORD);
		PulsarMessageProducer<String> producer = producer(container, new QueueChannel());
		producer.afterPropertiesSet();

		producer.pause();
		assertThat(producer.isPaused()).isTrue();
		verify(container).pause();

		producer.resume();
		assertThat(producer.isPaused()).isFalse();
		verify(container).resume();
	}

	@Test
	void defaultErrorStrategyInstalled() {
		PulsarMessageProducer<String> producer = producer(container(AckMode.RECORD), new QueueChannel());
		Object strategy = org.springframework.integration.test.util.TestUtils.getPropertyValue(producer,
				"errorMessageStrategy");
		assertThat(strategy).isInstanceOf(PulsarRawMessageErrorMessageStrategy.class);
	}

	@Test
	@SuppressWarnings("unchecked")
	void errorChannelCarriesRawDataWithoutBindSourceRecord() {
		PulsarMessageListenerContainer container = container(AckMode.RECORD);
		DirectChannel output = new DirectChannel();
		output.subscribe(new AbstractMessageHandler() {

			@Override
			protected void handleMessageInternal(Message<?> message) {
				throw new MessageHandlingException(message, "downstream");
			}

		});
		QueueChannel errorChannel = new QueueChannel();
		PulsarMessageProducer<String> producer = producer(container, output);
		producer.setErrorChannel(errorChannel);
		producer.afterPropertiesSet();

		org.apache.pulsar.client.api.Message<String> pulsarMessage = pulsarMessage("boom");
		deliver(container, pulsarMessage);

		Message<?> error = errorChannel.receive(0);
		assertThat(error).isInstanceOf(ErrorMessage.class);
		assertThat(error.getHeaders().get(PulsarHeaders.RAW_DATA)).isSameAs(pulsarMessage);
	}

	@Test
	void componentType() {
		assertThat(producer(container(AckMode.RECORD), new QueueChannel()).getComponentType())
				.isEqualTo("pulsar:inbound-channel-adapter");
	}

	private PulsarMessageProducer<String> producer(PulsarMessageListenerContainer container, org.springframework.messaging.MessageChannel output) {
		PulsarMessageProducer<String> producer = new PulsarMessageProducer<>(container);
		producer.setOutputChannel(output);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		PulsarHeaderMapper mapper = mock(PulsarHeaderMapper.class);
		given(mapper.toSpringHeaders(any())).willReturn(new org.springframework.messaging.MessageHeaders(java.util.Map.of()));
		producer.setHeaderMapper(mapper);
		return producer;
	}

	@SuppressWarnings("unchecked")
	private static org.apache.pulsar.client.api.Message<String> pulsarMessage(String value) {
		org.apache.pulsar.client.api.Message<String> message = mock(org.apache.pulsar.client.api.Message.class);
		given(message.getValue()).willReturn(value);
		PulsarHeaderMapper mapperUsedAtRuntime = null; // headers come from mapper.toSpringHeaders
		given(message.getProperties()).willReturn(java.util.Map.of());
		return message;
	}

	@SuppressWarnings("unchecked")
	private static void deliver(PulsarMessageListenerContainer container,
			org.apache.pulsar.client.api.Message<String> pulsarMessage) {

		ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
		verify(container).setupMessageListener(captor.capture());
		((PulsarRecordMessageListener<String>) captor.getValue())
				.received(mock(Consumer.class), pulsarMessage);
	}

}
