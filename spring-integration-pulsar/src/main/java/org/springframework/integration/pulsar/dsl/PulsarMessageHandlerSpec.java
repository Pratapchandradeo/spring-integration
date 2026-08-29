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

import java.time.Duration;
import java.util.function.Function;

import org.apache.pulsar.client.api.Schema;

import org.springframework.expression.Expression;
import org.springframework.integration.dsl.ReactiveMessageHandlerSpec;
import org.springframework.integration.expression.FunctionExpression;
import org.springframework.integration.pulsar.outbound.PulsarMessageHandler;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.pulsar.core.PulsarOperations;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;

/**
 * A {@link ReactiveMessageHandlerSpec} for {@link PulsarMessageHandler}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public class PulsarMessageHandlerSpec extends ReactiveMessageHandlerSpec<PulsarMessageHandlerSpec, PulsarMessageHandler<?>> {

	@SuppressWarnings({"rawtypes", "unchecked"})
	protected PulsarMessageHandlerSpec(PulsarOperations<?> pulsarOperations) {
		super(new PulsarMessageHandler(pulsarOperations));
	}

	/**
	 * Set a literal destination topic.
	 * @param topic the topic
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec topic(String topic) {
		this.reactiveMessageHandler.setTopic(topic);
		return this;
	}

	/**
	 * Set a SpEL topic expression.
	 * @param topicExpression the expression
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec topicExpression(String topicExpression) {
		return topicExpression(PARSER.parseExpression(topicExpression));
	}

	/**
	 * Set a topic {@link Expression}.
	 * @param topicExpression the expression
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec topicExpression(Expression topicExpression) {
		this.reactiveMessageHandler.setTopicExpression(topicExpression);
		return this;
	}

	/**
	 * Set a function used to resolve the topic.
	 * @param topicFunction the function
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec topicFunction(Function<Message<?>, String> topicFunction) {
		return topicExpression(new FunctionExpression<>(topicFunction));
	}

	/**
	 * Set a SpEL key expression.
	 * @param keyExpression the expression
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec keyExpression(String keyExpression) {
		return keyExpression(PARSER.parseExpression(keyExpression));
	}

	/**
	 * Set a key {@link Expression}.
	 * @param keyExpression the expression
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec keyExpression(Expression keyExpression) {
		this.reactiveMessageHandler.setKeyExpression(keyExpression);
		return this;
	}

	/**
	 * Set a function used to resolve the key.
	 * @param keyFunction the function
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec keyFunction(Function<Message<?>, Object> keyFunction) {
		return keyExpression(new FunctionExpression<>(keyFunction));
	}

	/**
	 * Set the schema used for the send.
	 * @param schema the schema
	 * @return this spec
	 */
	@SuppressWarnings("rawtypes")
	public PulsarMessageHandlerSpec schema(Schema schema) {
		this.reactiveMessageHandler.setSchema(schema);
		return this;
	}

	/**
	 * Set the header mapper.
	 * @param headerMapper the mapper
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec headerMapper(PulsarHeaderMapper headerMapper) {
		this.reactiveMessageHandler.setHeaderMapper(headerMapper);
		return this;
	}

	/**
	 * Send with blocking {@code send()} when {@code true}.
	 * @param sync whether to send synchronously
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec sync(boolean sync) {
		this.reactiveMessageHandler.setSync(sync);
		return this;
	}

	/**
	 * Set the send timeout.
	 * @param sendTimeout the timeout
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec sendTimeout(Duration sendTimeout) {
		this.reactiveMessageHandler.setSendTimeout(sendTimeout);
		return this;
	}

	/**
	 * Set the send-success channel.
	 * @param sendSuccessChannel the channel
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec sendSuccessChannel(MessageChannel sendSuccessChannel) {
		this.reactiveMessageHandler.setSendSuccessChannel(sendSuccessChannel);
		return this;
	}

	/**
	 * Set the send-failure channel.
	 * @param sendFailureChannel the channel
	 * @return this spec
	 */
	public PulsarMessageHandlerSpec sendFailureChannel(MessageChannel sendFailureChannel) {
		this.reactiveMessageHandler.setSendFailureChannel(sendFailureChannel);
		return this;
	}

}
