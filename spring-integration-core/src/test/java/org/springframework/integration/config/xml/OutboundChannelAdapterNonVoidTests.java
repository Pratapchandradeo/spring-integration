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

package org.springframework.integration.config.xml;

import java.io.File;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.integration.handler.ExpressionEvaluatingMessageHandler;
import org.springframework.integration.handler.MethodInvokingMessageHandler;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.core.DestinationResolutionException;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * XML coverage for GH-7769: an {@code <outbound-channel-adapter>} may invoke a
 * value-returning expression or method and discard the result.
 *
 * @author Pratap Chandra Deo
 */
@SpringJUnitConfig
@DirtiesContext
public class OutboundChannelAdapterNonVoidTests {

	@Autowired
	private MessageChannel deleteExpressionChannel;

	@Autowired
	private MessageChannel deleteMethodChannel;

	@Autowired
	private MessageChannel storeChannel;

	@Autowired
	private MessageChannel upperCaseChannel;

	@Autowired
	private MessageChannel failingExpressionChannel;

	@Autowired
	private StoreBean storeBean;

	@Autowired
	private ApplicationContext context;

	@Test
	public void expressionDelete() throws Exception {
		Object handler = TestUtils.getPropertyValue(this.context.getBean("deleteByExpression"), "handler");
		assertThat(handler).isInstanceOf(ExpressionEvaluatingMessageHandler.class);

		File tempFile = File.createTempFile("si-gh7769-xml-expr-", ".tmp");
		tempFile.deleteOnExit();
		assertThat(tempFile).exists();

		assertThat(this.deleteExpressionChannel.send(new GenericMessage<>(tempFile))).isTrue();
		assertThat(tempFile).doesNotExist();
	}

	@Test
	public void methodDelete() throws Exception {
		Object handler = TestUtils.getPropertyValue(this.context.getBean("deleteByMethod"), "handler");
		assertThat(handler).isInstanceOf(MethodInvokingMessageHandler.class);

		File tempFile = File.createTempFile("si-gh7769-xml-method-", ".tmp");
		tempFile.deleteOnExit();
		assertThat(tempFile).exists();

		assertThat(this.deleteMethodChannel.send(new GenericMessage<>(tempFile))).isTrue();
		assertThat(tempFile).doesNotExist();
	}

	@Test
	public void methodReturningString() {
		assertThat(this.storeChannel.send(new GenericMessage<>("payload-to-store"))).isTrue();
		assertThat(this.storeBean.getLast()).isEqualTo("payload-to-store");
	}

	@Test
	public void expressionReturningStringIsDiscarded() {
		Object handler = TestUtils.getPropertyValue(this.context.getBean("upperCaseExpression"), "handler");
		assertThat(handler).isInstanceOf(ExpressionEvaluatingMessageHandler.class);
		assertThat(this.upperCaseChannel.send(new GenericMessage<>("hello"))).isTrue();
	}

	@Test
	public void expressionErrorStillFails() {
		Message<String> message = new GenericMessage<>("test");
		assertThatExceptionOfType(MessagingException.class)
				.isThrownBy(() -> this.failingExpressionChannel.send(message))
				.satisfies(ex -> {
					assertThat(ex).isNotInstanceOf(DestinationResolutionException.class);
					assertThat(ex.getFailedMessage()).isEqualTo(message);
				});
	}

	public static class FileDeleter {

		public boolean delete(File file) {
			return file.delete();
		}

	}

	public static class StoreBean {

		private final AtomicReference<String> last = new AtomicReference<>();

		public String store(String message) {
			this.last.set(message);
			return "stored:" + message;
		}

		public String getLast() {
			return this.last.get();
		}

	}

}
