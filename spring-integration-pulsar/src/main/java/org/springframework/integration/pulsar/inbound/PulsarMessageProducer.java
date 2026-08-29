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

import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Schema;
import org.jspecify.annotations.Nullable;

import org.springframework.core.AttributeAccessor;
import org.springframework.integration.context.OrderlyShutdownCapable;
import org.springframework.integration.core.Pausable;
import org.springframework.integration.endpoint.MessageProducerSupport;
import org.springframework.integration.pulsar.support.PulsarHeaderMapperUtils;
import org.springframework.integration.pulsar.support.PulsarIntegrationHeaders;
import org.springframework.integration.pulsar.support.PulsarRawMessageErrorMessageStrategy;
import org.springframework.integration.support.ErrorMessageUtils;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.pulsar.listener.Acknowledgement;
import org.springframework.pulsar.listener.PulsarAcknowledgingMessageListener;
import org.springframework.pulsar.listener.PulsarContainerProperties;
import org.springframework.pulsar.listener.PulsarMessageListenerContainer;
import org.springframework.pulsar.listener.PulsarRecordMessageListener;
import org.springframework.pulsar.support.PulsarHeaders;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;
import org.springframework.util.Assert;

/**
 * Message-driven inbound adapter that consumes Apache Pulsar records through a Spring
 * Pulsar {@link PulsarMessageListenerContainer} and publishes them to an Integration
 * {@code outputChannel}.
 * <p>
 * The constructor takes a fully configured container. This adapter installs the listener,
 * forces {@code autoStartup=false}, and starts/stops the container from
 * {@link #doStart()} / {@link #doStop()}.
 * <p>
 * Acknowledgment mode is read only from
 * {@code container.getContainerProperties().getAckMode()}. There is no
 * {@code setAckMode} on this class.
 * <p>
 * When an {@code errorChannel} is configured, a downstream exception is published as an
 * {@code ErrorMessage} and the listener returns normally, so {@link AckMode#RECORD} /
 * {@link AckMode#BATCH} <em>ack</em> the record. Operators who need nack-on-failure must
 * use {@link AckMode#MANUAL} (and nack themselves) or a container
 * {@code PulsarConsumerErrorHandler}.
 * <p>
 * For {@link AckMode#MANUAL} the Spring Pulsar {@link Acknowledgement} is copied onto
 * {@link PulsarIntegrationHeaders#ACKNOWLEDGMENT}.
 *
 * @param <T> the record payload type
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public class PulsarMessageProducer<T> extends MessageProducerSupport
		implements Pausable, OrderlyShutdownCapable {

	private static final ThreadLocal<AttributeAccessor> ATTRIBUTES_HOLDER = new ThreadLocal<>();

	private final PulsarMessageListenerContainer container;

	private PulsarHeaderMapper headerMapper;

	private boolean receiveRaw;

	private boolean bindSourceRecord;

	private volatile boolean paused;

	/**
	 * Create an instance around the given listener container.
	 * @param container a container that does not already have a listener
	 */
	@SuppressWarnings("this-escape")
	public PulsarMessageProducer(PulsarMessageListenerContainer container) {
		Assert.notNull(container, "'container' must not be null");
		Assert.isNull(container.getContainerProperties().getMessageListener(),
				"Container must not already have a listener");
		this.container = container;
		this.container.setAutoStartup(false);
		this.headerMapper = PulsarHeaderMapperUtils.defaultMapper(getClass().getClassLoader());
		setErrorMessageStrategy(new PulsarRawMessageErrorMessageStrategy());
	}

	/**
	 * Set the header mapper used to copy Pulsar metadata and properties onto Spring
	 * Integration headers.
	 * @param headerMapper the mapper
	 */
	public void setHeaderMapper(PulsarHeaderMapper headerMapper) {
		Assert.notNull(headerMapper, "'headerMapper' must not be null");
		this.headerMapper = headerMapper;
	}

	/**
	 * When {@code true}, the Spring Integration message payload is the native Pulsar
	 * {@link org.apache.pulsar.client.api.Message} rather than {@code getValue()}.
	 * @param receiveRaw whether to emit the raw Pulsar message
	 */
	public void setReceiveRaw(boolean receiveRaw) {
		this.receiveRaw = receiveRaw;
	}

	/**
	 * When {@code true}, the native Pulsar message is copied onto
	 * {@link org.springframework.integration.IntegrationMessageHeaderAccessor#SOURCE_DATA}.
	 * @param bindSourceRecord whether to bind the source record
	 */
	public void setBindSourceRecord(boolean bindSourceRecord) {
		this.bindSourceRecord = bindSourceRecord;
	}

	/**
	 * Write the schema onto the container properties if the user has not already set one.
	 * @param schema the schema
	 */
	public void setSchema(Schema<T> schema) {
		Assert.notNull(schema, "'schema' must not be null");
		PulsarContainerProperties properties = this.container.getContainerProperties();
		if (properties.getSchema() == null) {
			properties.setSchema(schema);
		}
	}

	@Override
	public String getComponentType() {
		return "pulsar:inbound-channel-adapter";
	}

	@Override
	protected void onInit() {
		super.onInit();
		this.container.setupMessageListener(new IntegrationAcknowledgingListener());
	}

	@Override
	protected void doStart() {
		this.container.start();
	}

	@Override
	protected void doStop() {
		this.container.stop();
	}

	@Override
	public void pause() {
		this.container.pause();
		this.paused = true;
	}

	@Override
	public void resume() {
		this.container.resume();
		this.paused = false;
	}

	@Override
	public boolean isPaused() {
		return this.paused;
	}

	@Override
	public int beforeShutdown() {
		this.container.stop();
		return getPhase();
	}

	@Override
	public int afterShutdown() {
		return getPhase();
	}

	private Message<?> toSpringMessage(org.apache.pulsar.client.api.Message<T> pulsarMessage,
			@Nullable Acknowledgement acknowledgement) {

		Object payload = this.receiveRaw ? pulsarMessage : pulsarMessage.getValue();
		org.springframework.messaging.MessageHeaders mappedHeaders;
		try {
			mappedHeaders = this.headerMapper.toSpringHeaders(pulsarMessage);
		}
		catch (RuntimeException ex) {
			if (this.logger.isWarnEnabled()) {
				this.logger.warn(ex, "Failed to map Pulsar headers; delivering payload without mapped headers");
			}
			mappedHeaders = new org.springframework.messaging.MessageHeaders(java.util.Map.of());
		}
		MessageBuilder<Object> builder = MessageBuilder.withPayload(payload).copyHeaders(mappedHeaders);
		if (acknowledgement != null) {
			builder.setHeader(PulsarIntegrationHeaders.ACKNOWLEDGMENT, acknowledgement);
		}
		if (this.bindSourceRecord) {
			builder.setHeader(org.springframework.integration.IntegrationMessageHeaderAccessor.SOURCE_DATA,
					pulsarMessage);
		}
		return builder.build();
	}

	private void setAttributesIfNecessary(org.apache.pulsar.client.api.Message<T> record,
			@Nullable Message<?> message) {

		if (getErrorChannel() != null) {
			AttributeAccessor attributes = ATTRIBUTES_HOLDER.get();
			if (attributes == null) {
				attributes = ErrorMessageUtils.getAttributeAccessor(null, null);
				ATTRIBUTES_HOLDER.set(attributes);
			}
			attributes.setAttribute(ErrorMessageUtils.INPUT_MESSAGE_CONTEXT_KEY, message);
			attributes.setAttribute(PulsarHeaders.RAW_DATA, record);
		}
	}

	@Override
	protected AttributeAccessor getErrorMessageAttributes(@Nullable Message<?> message) {
		AttributeAccessor attributes = ATTRIBUTES_HOLDER.get();
		if (attributes == null) {
			return super.getErrorMessageAttributes(message);
		}
		return attributes;
	}

	private void doSendMessage(Message<?> message, org.apache.pulsar.client.api.Message<T> record) {
		try {
			setAttributesIfNecessary(record, message);
			sendMessage(message);
		}
		finally {
			ATTRIBUTES_HOLDER.remove();
		}
	}

	@SuppressWarnings("serial")
	private final class IntegrationAcknowledgingListener implements PulsarAcknowledgingMessageListener<T> {

		@Override
		public void received(Consumer<T> consumer, org.apache.pulsar.client.api.Message<T> msg) {
			received(consumer, msg, null);
		}

		@Override
		public void received(Consumer<T> consumer, org.apache.pulsar.client.api.Message<T> msg,
				@Nullable Acknowledgement acknowledgement) {

			Message<?> springMessage = toSpringMessage(msg, acknowledgement);
			doSendMessage(springMessage, msg);
		}

	}

}
