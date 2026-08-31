/*
 * Copyright 2002-present the original author or authors.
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

package org.springframework.integration.message;

import java.io.File;
import java.util.HashMap;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.expression.Expression;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.integration.handler.ExpressionEvaluatingMessageHandler;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatNoException;

/**
 * @author Artem Bilan
 * @author Gary Russell
 * @author Pratap Chandra Deo
 * @since 2.1
 */
public class ExpressionEvaluatingMessageHandlerTests implements TestApplicationContextAware {

	private ExpressionParser parser;

	@BeforeEach
	public void setup() {
		this.parser = new SpelExpressionParser();
	}

	@Test
	public void validExpression() {
		Expression expression = parser.parseExpression("T(System).out.println(payload)");
		ExpressionEvaluatingMessageHandler handler = new ExpressionEvaluatingMessageHandler(expression);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		handler.afterPropertiesSet();
		handler.handleMessage(new GenericMessage<String>("test"));
	}

	@Test
	public void validExpressionWithNoArgs() {
		Expression expression = parser.parseExpression("T(System).out.println()");
		ExpressionEvaluatingMessageHandler handler = new ExpressionEvaluatingMessageHandler(expression);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		handler.afterPropertiesSet();
		handler.handleMessage(new GenericMessage<String>("test"));
	}

	@Test
	public void validExpressionWithSomeArgs() {
		Expression expression = parser.parseExpression("T(System).out.write(payload.bytes, 0, headers.offset)");
		ExpressionEvaluatingMessageHandler handler = new ExpressionEvaluatingMessageHandler(expression);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		handler.afterPropertiesSet();
		HashMap<String, Object> headers = new HashMap<String, Object>();
		headers.put("offset", 4);
		handler.handleMessage(new GenericMessage<String>("testtest", headers));
	}

	@Test
	public void expressionWithReturnValue() {
		Message<?> message = new GenericMessage<Float>(.1f);
		Expression expression = parser.parseExpression("T(System).out.printf('$%4.2f', payload)");
		ExpressionEvaluatingMessageHandler handler = handlerFor(expression);
		assertThatNoException()
				.isThrownBy(() -> handler.handleMessage(message));
	}

	@Test
	public void fileDeleteExpressionIsDiscarded() throws Exception {
		File tempFile = File.createTempFile("si-gh7769-", ".tmp");
		tempFile.deleteOnExit();
		assertThat(tempFile).exists();
		ExpressionEvaluatingMessageHandler handler = handlerFor(parser.parseExpression("payload.delete()"));
		handler.handleMessage(new GenericMessage<>(tempFile));
		assertThat(tempFile).doesNotExist();
	}

	@Test
	public void literalExpressionIsDiscarded() {
		ExpressionEvaluatingMessageHandler handler = handlerFor(parser.parseExpression("'ignored'"));
		assertThatNoException()
				.isThrownBy(() -> handler.handleMessage(new GenericMessage<>("test")));
	}

	@Test
	public void failingExpressionStillThrows() {
		Message<?> message = new GenericMessage<>("test");
		ExpressionEvaluatingMessageHandler handler = handlerFor(parser.parseExpression("payload.noSuchMethod()"));
		assertThatExceptionOfType(MessagingException.class)
				.isThrownBy(() -> handler.handleMessage(message))
				.extracting(MessagingException::getFailedMessage)
				.isEqualTo(message);
	}

	private ExpressionEvaluatingMessageHandler handlerFor(Expression expression) {
		ExpressionEvaluatingMessageHandler handler = new ExpressionEvaluatingMessageHandler(expression);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		handler.afterPropertiesSet();
		return handler;
	}

}
