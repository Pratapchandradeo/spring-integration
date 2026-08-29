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

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Schema;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.common.LiteralExpression;
import org.springframework.integration.context.IntegrationContextUtils;
import org.springframework.integration.expression.ExpressionUtils;
import org.springframework.integration.handler.AbstractReactiveMessageHandler;
import org.springframework.integration.pulsar.support.PulsarHeaderMapperUtils;
import org.springframework.integration.pulsar.support.PulsarSendFailureException;
import org.springframework.integration.support.DefaultErrorMessageStrategy;
import org.springframework.integration.support.ErrorMessageStrategy;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.core.DestinationResolutionException;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.pulsar.core.PulsarOperations;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;
import org.springframework.util.Assert;

/**
 * One-way outbound adapter that publishes Spring Integration {@link Message}s to Apache Pulsar
 * via {@link PulsarOperations} ({@code PulsarTemplate}).
 * <p>
 * This class extends {@link AbstractReactiveMessageHandler} so it can be used from
 * {@code IntegrationFlow.handle(...)} through {@code ReactiveMessageHandlerAdapter}.
 * Internally it calls the <em>imperative</em> Spring Pulsar send APIs
 * ({@code send} / {@code sendAsync}). It does not depend on {@code spring-pulsar-reactive}.
 * <p>
 * Topic, key and ordering-key may be literals or SpEL expressions evaluated against the
 * request message. When the payload is already a native {@code org.apache.pulsar.client.api.Message},
 * its value is sent and Spring Integration headers are not remapped.
 *
 * @param <T> the payload type
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public class PulsarMessageHandler<T> extends AbstractReactiveMessageHandler {

	private final PulsarOperations<T> pulsarOperations;

	@SuppressWarnings("NullAway.Init")
	private EvaluationContext evaluationContext;

	private @Nullable Expression topicExpression;

	private @Nullable Expression keyExpression;

	private @Nullable Expression orderingKeyExpression;

	@SuppressWarnings("rawtypes")
	private @Nullable Schema schema;

	private PulsarHeaderMapper headerMapper;

	private boolean sync;

	private @Nullable Duration sendTimeout;

	private @Nullable MessageChannel sendSuccessChannel;

	private @Nullable String sendSuccessChannelName;

	private @Nullable MessageChannel sendFailureChannel;

	private @Nullable String sendFailureChannelName;

	private ErrorMessageStrategy errorMessageStrategy = new DefaultErrorMessageStrategy();

	/**
	 * Create an instance that publishes through the given {@link PulsarOperations}.
	 * @param pulsarOperations the Spring Pulsar operations (typically a {@code PulsarTemplate})
	 */
	public PulsarMessageHandler(PulsarOperations<T> pulsarOperations) {
		Assert.notNull(pulsarOperations, "'pulsarOperations' must not be null");
		this.pulsarOperations = pulsarOperations;
		this.headerMapper = PulsarHeaderMapperUtils.defaultMapper(getClass().getClassLoader());
	}

	/**
	 * Set a literal destination topic.
	 * @param topic the topic
	 */
	public void setTopic(String topic) {
		Assert.hasText(topic, "'topic' must not be empty");
		setTopicExpression(new LiteralExpression(topic));
	}

	/**
	 * Set a SpEL expression resolved against the request message to a topic {@link String}.
	 * @param topicExpression the expression
	 */
	public void setTopicExpression(Expression topicExpression) {
		Assert.notNull(topicExpression, "'topicExpression' must not be null");
		this.topicExpression = topicExpression;
	}

	/**
	 * Set a SpEL expression resolved to the Pulsar message key ({@link String} or {@code byte[]}).
	 * @param keyExpression the expression
	 */
	public void setKeyExpression(@Nullable Expression keyExpression) {
		this.keyExpression = keyExpression;
	}

	/**
	 * Set a SpEL expression resolved to the Pulsar ordering key ({@code byte[]}).
	 * @param orderingKeyExpression the expression
	 */
	public void setOrderingKeyExpression(@Nullable Expression orderingKeyExpression) {
		this.orderingKeyExpression = orderingKeyExpression;
	}

	/**
	 * Set the schema used for the send. When unset, Spring Pulsar resolves a schema from the payload.
	 * @param schema the schema
	 */
	@SuppressWarnings("rawtypes")
	public void setSchema(@Nullable Schema schema) {
		this.schema = schema;
	}

	/**
	 * Set the header mapper used to copy Spring Integration headers onto Pulsar properties.
	 * @param headerMapper the mapper
	 */
	public void setHeaderMapper(PulsarHeaderMapper headerMapper) {
		Assert.notNull(headerMapper, "'headerMapper' must not be null");
		this.headerMapper = headerMapper;
	}

	/**
	 * When {@code true}, use blocking {@code send()}; otherwise {@code sendAsync()}.
	 * Success, failure and timeout handling apply in both modes.
	 * @param sync whether to send synchronously
	 */
	public void setSync(boolean sync) {
		this.sync = sync;
	}

	/**
	 * Optional timeout applied to the send {@link Mono} for both sync and async paths.
	 * @param sendTimeout the timeout, or {@code null} for no extra timeout
	 */
	public void setSendTimeout(@Nullable Duration sendTimeout) {
		this.sendTimeout = sendTimeout;
	}

	/**
	 * Channel that receives a {@link Message} whose payload is the assigned {@link MessageId}
	 * after a successful send.
	 * @param sendSuccessChannel the success channel
	 */
	public void setSendSuccessChannel(@Nullable MessageChannel sendSuccessChannel) {
		this.sendSuccessChannel = sendSuccessChannel;
	}

	/**
	 * Bean name of the send-success channel.
	 * @param sendSuccessChannelName the bean name
	 */
	public void setSendSuccessChannelName(@Nullable String sendSuccessChannelName) {
		this.sendSuccessChannelName = sendSuccessChannelName;
	}

	/**
	 * Channel that receives an {@link ErrorMessage} whose payload is a
	 * {@link PulsarSendFailureException} after a failed send.
	 * @param sendFailureChannel the failure channel
	 */
	public void setSendFailureChannel(@Nullable MessageChannel sendFailureChannel) {
		this.sendFailureChannel = sendFailureChannel;
	}

	/**
	 * Bean name of the send-failure channel. When unset and the send fails, the global
	 * {@code errorChannel} is used if this handler is in an application context.
	 * @param sendFailureChannelName the bean name
	 */
	public void setSendFailureChannelName(@Nullable String sendFailureChannelName) {
		this.sendFailureChannelName = sendFailureChannelName;
	}

	/**
	 * Strategy used to build the {@link ErrorMessage} published to the failure channel.
	 * @param errorMessageStrategy the strategy
	 */
	public void setErrorMessageStrategy(ErrorMessageStrategy errorMessageStrategy) {
		Assert.notNull(errorMessageStrategy, "'errorMessageStrategy' must not be null");
		this.errorMessageStrategy = errorMessageStrategy;
	}

	@Override
	public String getComponentType() {
		return "pulsar:outbound-channel-adapter";
	}

	@Override
	protected void onInit() {
		super.onInit();
		this.evaluationContext = ExpressionUtils.createStandardEvaluationContext(getBeanFactory());
	}

	@Override
	protected Mono<Void> handleMessageInternal(Message<?> message) {
		String topic = resolveTopic(message);
		Mono<MessageId> send = doSend(message, topic);
		if (this.sendTimeout != null) {
			send = send.timeout(this.sendTimeout);
		}
		return send
				.doOnSuccess((id) -> publishSuccess(message, id))
				.doOnError((ex) -> publishFailure(message, topic, ex))
				.then();
	}

	@SuppressWarnings("unchecked")
	private Mono<MessageId> doSend(Message<?> message, @Nullable String topic) {
		boolean nativePayload = message.getPayload() instanceof org.apache.pulsar.client.api.Message<?>;
		T payload = extractPayload(message);
		PulsarOperations.SendMessageBuilder<T> builder = this.pulsarOperations.newMessage(payload);
		if (topic != null) {
			builder.withTopic(topic);
		}
		if (this.schema != null) {
			builder.withSchema(this.schema);
		}
		if (!nativePayload) {
			builder.withMessageCustomizer((typed) -> {
				applyKey(typed, message);
				applyOrderingKey(typed, message);
				Map<String, String> properties = this.headerMapper.toPulsarHeaders(message.getHeaders());
				properties.forEach(typed::property);
			});
		}
		if (this.sync) {
			return Mono.fromCallable(builder::send)
					.subscribeOn(Schedulers.boundedElastic());
		}
		return Mono.fromFuture(builder::sendAsync);
	}

	@SuppressWarnings("unchecked")
	private T extractPayload(Message<?> message) {
		Object payload = message.getPayload();
		if (payload instanceof org.apache.pulsar.client.api.Message<?> pulsarMessage) {
			return (T) pulsarMessage.getValue();
		}
		return (T) payload;
	}

	private @Nullable String resolveTopic(Message<?> message) {
		if (this.topicExpression == null) {
			return null;
		}
		return this.topicExpression.getValue(this.evaluationContext, message, String.class);
	}

	private void applyKey(org.apache.pulsar.client.api.TypedMessageBuilder<T> typed, Message<?> message) {
		if (this.keyExpression == null) {
			return;
		}
		Object key = this.keyExpression.getValue(this.evaluationContext, message);
		if (key == null) {
			return;
		}
		if (key instanceof String stringKey) {
			typed.key(stringKey);
		}
		else if (key instanceof byte[] keyBytes) {
			typed.keyBytes(keyBytes);
		}
		else {
			throw new MessageHandlingException(message,
					"Pulsar message key must be a String or byte[], not " + key.getClass().getName());
		}
	}

	private void applyOrderingKey(org.apache.pulsar.client.api.TypedMessageBuilder<T> typed, Message<?> message) {
		if (this.orderingKeyExpression == null) {
			return;
		}
		Object orderingKey = this.orderingKeyExpression.getValue(this.evaluationContext, message);
		if (orderingKey == null) {
			return;
		}
		if (orderingKey instanceof byte[] orderingKeyBytes) {
			typed.orderingKey(orderingKeyBytes);
		}
		else if (orderingKey instanceof String orderingKeyString) {
			typed.orderingKey(orderingKeyString.getBytes());
		}
		else {
			throw new MessageHandlingException(message,
					"Pulsar ordering key must be a byte[] or String, not " + orderingKey.getClass().getName());
		}
	}

	private void publishSuccess(Message<?> request, MessageId messageId) {
		MessageChannel successChannel = getSendSuccessChannel();
		if (successChannel != null) {
			successChannel.send(getMessageBuilderFactory().withPayload(messageId).build());
		}
	}

	private void publishFailure(Message<?> request, @Nullable String topic, Throwable ex) {
		MessageChannel failureChannel = getSendFailureChannel();
		if (failureChannel != null) {
			Throwable cause = ex instanceof TimeoutException ? ex : (ex.getCause() != null ? ex.getCause() : ex);
			PulsarSendFailureException failure = new PulsarSendFailureException(request, topic, cause);
			failureChannel.send(this.errorMessageStrategy.buildErrorMessage(failure, null));
		}
	}

	private @Nullable MessageChannel getSendSuccessChannel() {
		if (this.sendSuccessChannel != null) {
			return this.sendSuccessChannel;
		}
		if (this.sendSuccessChannelName != null) {
			this.sendSuccessChannel = getChannelResolver().resolveDestination(this.sendSuccessChannelName);
			return this.sendSuccessChannel;
		}
		return null;
	}

	private @Nullable MessageChannel getSendFailureChannel() {
		if (this.sendFailureChannel != null) {
			return this.sendFailureChannel;
		}
		String name = this.sendFailureChannelName;
		if (name == null) {
			name = IntegrationContextUtils.ERROR_CHANNEL_BEAN_NAME;
		}
		try {
			this.sendFailureChannel = getChannelResolver().resolveDestination(name);
			return this.sendFailureChannel;
		}
		catch (DestinationResolutionException ex) {
			return null;
		}
	}

}
