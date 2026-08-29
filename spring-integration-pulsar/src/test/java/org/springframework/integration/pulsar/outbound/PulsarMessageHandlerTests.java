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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import reactor.core.publisher.Mono;

import org.springframework.expression.common.LiteralExpression;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.expression.FunctionExpression;
import org.springframework.integration.pulsar.support.PulsarSendFailureException;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.pulsar.core.PulsarOperations;
import org.springframework.pulsar.core.TypedMessageBuilderCustomizer;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link PulsarMessageHandler}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
class PulsarMessageHandlerTests implements TestApplicationContextAware {

	@SuppressWarnings("unchecked")
	private final PulsarOperations<String> operations = mock(PulsarOperations.class);

	@SuppressWarnings("unchecked")
	private final PulsarOperations.SendMessageBuilder<String> builder = mock(PulsarOperations.SendMessageBuilder.class);

	private final MessageId messageId = mock(MessageId.class);

	@BeforeEach
	@SuppressWarnings("unchecked")
	void setupBuilder() {
		given(this.operations.newMessage(any())).willReturn(this.builder);
		willReturn(this.builder).given(this.builder).withTopic(any());
		willReturn(this.builder).given(this.builder).withSchema(any());
		willReturn(this.builder).given(this.builder).withMessageCustomizer(any());
		given(this.builder.sendAsync()).willReturn(CompletableFuture.completedFuture(this.messageId));
		given(this.builder.send()).willReturn(this.messageId);
	}

	private PulsarMessageHandler<String> handler() {
		PulsarMessageHandler<String> handler = new PulsarMessageHandler<>(this.operations);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		handler.afterPropertiesSet();
		return handler;
	}

	@Test
	void topicLiteralUsesWithTopicThenSendAsync() {
		PulsarMessageHandler<String> handler = handler();
		handler.setTopic("t");

		handler.handleMessage(new GenericMessage<>("p")).block();

		verify(this.builder).withTopic("t");
		verify(this.builder).sendAsync();
		verify(this.builder, never()).send();
	}

	@Test
	void topicExpressionFromHeader() {
		PulsarMessageHandler<String> handler = handler();
		handler.setTopicExpression(
				new org.springframework.expression.spel.standard.SpelExpressionParser()
						.parseExpression("headers['dest']"));

		handler.handleMessage(MessageBuilder.withPayload("p").setHeader("dest", "t2").build()).block();

		verify(this.builder).withTopic("t2");
	}

	@Test
	void topicFunction() {
		PulsarMessageHandler<String> handler = handler();
		handler.setTopicExpression(new FunctionExpression<Message<?>>((message) -> "t3"));

		handler.handleMessage(new GenericMessage<>("p")).block();

		verify(this.builder).withTopic("t3");
	}

	@Test
	void noTopicLeavesTemplateDefault() {
		PulsarMessageHandler<String> handler = handler();

		handler.handleMessage(new GenericMessage<>("p")).block();

		verify(this.builder, never()).withTopic(any());
		verify(this.builder).sendAsync();
	}

	@Test
	void syncUsesBlockingSendAndPublishesMessageId() {
		QueueChannel success = new QueueChannel();
		PulsarMessageHandler<String> handler = handler();
		handler.setSync(true);
		handler.setSendSuccessChannel(success);

		handler.handleMessage(new GenericMessage<>("p")).block();

		verify(this.builder).send();
		verify(this.builder, never()).sendAsync();
		assertThat(success.receive(0)).isNotNull().extracting(Message::getPayload).isSameAs(this.messageId);
	}

	@Test
	void asyncSuccessPublishesMessageId() {
		QueueChannel success = new QueueChannel();
		PulsarMessageHandler<String> handler = handler();
		handler.setSendSuccessChannel(success);

		handler.handleMessage(new GenericMessage<>("p")).block();

		assertThat(success.receive(0)).isNotNull().extracting(Message::getPayload).isSameAs(this.messageId);
	}

	@Test
	void sendFailurePublishesPulsarSendFailureException() {
		given(this.builder.sendAsync()).willReturn(CompletableFuture.failedFuture(new RuntimeException("boom")));
		QueueChannel failure = new QueueChannel();
		PulsarMessageHandler<String> handler = handler();
		handler.setTopic("fail-topic");
		handler.setSendFailureChannel(failure);

		handler.handleMessage(new GenericMessage<>("p"))
				.onErrorResume((ex) -> Mono.empty())
				.block();

		Message<?> error = failure.receive(0);
		assertThat(error).isInstanceOf(ErrorMessage.class);
		assertThat(error.getPayload()).isInstanceOf(PulsarSendFailureException.class);
		PulsarSendFailureException sendFailure = (PulsarSendFailureException) error.getPayload();
		assertThat(sendFailure.getTopic()).isEqualTo("fail-topic");
		assertThat(sendFailure.getFailedMessage().getPayload()).isEqualTo("p");
	}

	@Test
	void sendTimeoutPublishesFailure() {
		CompletableFuture<MessageId> never = new CompletableFuture<>();
		given(this.builder.sendAsync()).willReturn(never);
		QueueChannel failure = new QueueChannel();
		PulsarMessageHandler<String> handler = handler();
		handler.setSendTimeout(Duration.ofMillis(20));
		handler.setSendFailureChannel(failure);

		handler.handleMessage(new GenericMessage<>("p"))
				.onErrorResume((ex) -> Mono.empty())
				.block(Duration.ofSeconds(2));

		assertThat(failure.receive(1000)).isInstanceOf(ErrorMessage.class);
	}

	@Test
	@SuppressWarnings("unchecked")
	void stringKeyApplied() {
		AtomicReference<TypedMessageBuilder<String>> captured = new AtomicReference<>();
		willReturn(this.builder).given(this.builder).withMessageCustomizer(any());
		org.mockito.Mockito.doAnswer((invocation) -> {
			TypedMessageBuilderCustomizer<String> customizer = invocation.getArgument(0);
			TypedMessageBuilder<String> typed = mock(TypedMessageBuilder.class);
			captured.set(typed);
			customizer.customize(typed);
			return this.builder;
		}).when(this.builder).withMessageCustomizer(any());

		PulsarMessageHandler<String> handler = handler();
		handler.setKeyExpression(new LiteralExpression("k"));

		handler.handleMessage(new GenericMessage<>("p")).block();

		verify(captured.get()).key("k");
	}

	@Test
	@SuppressWarnings("unchecked")
	void byteKeyApplied() {
		AtomicReference<TypedMessageBuilder<String>> captured = new AtomicReference<>();
		org.mockito.Mockito.doAnswer((invocation) -> {
			TypedMessageBuilderCustomizer<String> customizer = invocation.getArgument(0);
			TypedMessageBuilder<String> typed = mock(TypedMessageBuilder.class);
			captured.set(typed);
			customizer.customize(typed);
			return this.builder;
		}).when(this.builder).withMessageCustomizer(any());

		PulsarMessageHandler<String> handler = handler();
		handler.setKeyExpression(new FunctionExpression<Message<?>>((message) -> new byte[] {1}));

		handler.handleMessage(new GenericMessage<>("p")).block();

		verify(captured.get()).keyBytes(new byte[] {1});
	}

	@Test
	void unsupportedKeyTypeFails() {
		willReturn(this.builder).given(this.builder).withMessageCustomizer(any());
		org.mockito.Mockito.doAnswer((invocation) -> {
			TypedMessageBuilderCustomizer<String> customizer = invocation.getArgument(0);
			@SuppressWarnings("unchecked")
			TypedMessageBuilder<String> typed = mock(TypedMessageBuilder.class);
			customizer.customize(typed);
			return this.builder;
		}).when(this.builder).withMessageCustomizer(any());

		PulsarMessageHandler<String> handler = handler();
		handler.setKeyExpression(new FunctionExpression<Message<?>>((message) -> 42));

		assertThatThrownBy(() -> handler.handleMessage(new GenericMessage<>("p")).block())
				.isInstanceOf(MessageHandlingException.class)
				.hasMessageContaining("String or byte[]");
	}

	@Test
	@SuppressWarnings("unchecked")
	void nativePulsarMessageSkipsHeaderMapper() {
		org.apache.pulsar.client.api.Message<String> nativeMessage = mock(org.apache.pulsar.client.api.Message.class);
		given(nativeMessage.getValue()).willReturn("native-value");
		PulsarHeaderMapper mapper = mock(PulsarHeaderMapper.class);

		PulsarMessageHandler<String> handler = handler();
		handler.setHeaderMapper(mapper);

		handler.handleMessage(new GenericMessage<>(nativeMessage)).block();

		verify(this.operations).newMessage("native-value");
		verify(this.builder, never()).withMessageCustomizer(any());
		verify(mapper, never()).toPulsarHeaders(any());
	}

	@Test
	@SuppressWarnings("unchecked")
	void userHeaderMappedAsProperty() {
		ArgumentCaptor<TypedMessageBuilderCustomizer<String>> captor =
				ArgumentCaptor.forClass(TypedMessageBuilderCustomizer.class);
		willReturn(this.builder).given(this.builder).withMessageCustomizer(captor.capture());

		PulsarMessageHandler<String> handler = handler();
		handler.handleMessage(MessageBuilder.withPayload("p").setHeader("foo", "bar").build()).block();

		TypedMessageBuilder<String> typed = mock(TypedMessageBuilder.class);
		captor.getValue().customize(typed);
		verify(typed).property("foo", "bar");
	}

	@Test
	void componentType() {
		assertThat(handler().getComponentType()).isEqualTo("pulsar:outbound-channel-adapter");
	}

}
