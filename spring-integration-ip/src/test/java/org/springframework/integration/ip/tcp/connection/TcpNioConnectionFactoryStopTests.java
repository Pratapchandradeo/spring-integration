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

package org.springframework.integration.ip.tcp.connection;

import java.net.ServerSocket;
import java.nio.channels.Selector;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.Test;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.core.log.LogAccessor;
import org.springframework.integration.ip.util.TestingUtilities;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.integration.test.util.TestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * GH-11269: a normal {@code stop()} must not treat the intentional selector close
 * as an unexpected failure.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class TcpNioConnectionFactoryStopTests implements TestApplicationContextAware {

	private static final String SELECTOR_CLOSED_MESSAGE = "Selector closed";

	private static final int STOP_CYCLES = 5;

	@Test
	void clientStopDoesNotLogSelectorClosed() throws Exception {
		try (ServerSocket serverSocket = new ServerSocket(0)) {
			serverSocket.setReuseAddress(true);
			ExecutorService taskExecutor = Executors.newCachedThreadPool();
			try {
				TcpNioClientConnectionFactory factory =
						new TcpNioClientConnectionFactory("localhost", serverSocket.getLocalPort());
				factory.setTaskExecutor(taskExecutor);
				factory.setApplicationEventPublisher((event) -> {
				});
				LogAccessor logger = spyLogger(factory);

				for (int cycle = 0; cycle < STOP_CYCLES; cycle++) {
					factory.start();
					awaitSelector(factory);
					factory.getConnection();
					factory.stop();
					awaitStopped(factory);
				}

				assertThat(factory.isRunning()).isFalse();
				verify(logger, never()).error(any(Throwable.class), eq(SELECTOR_CLOSED_MESSAGE));
			}
			finally {
				taskExecutor.shutdownNow();
			}
		}
	}

	@Test
	void serverStopDoesNotPublishSelectorClosedEvent() {
		ExecutorService taskExecutor = Executors.newCachedThreadPool();
		TcpNioServerConnectionFactory factory = new TcpNioServerConnectionFactory(0);
		try {
			List<TcpConnectionServerExceptionEvent> exceptionEvents = new ArrayList<>();
			factory.setTaskExecutor(taskExecutor);
			factory.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			factory.setApplicationEventPublisher((event) -> {
				if (event instanceof TcpConnectionServerExceptionEvent serverExceptionEvent) {
					exceptionEvents.add(serverExceptionEvent);
				}
			});
			factory.registerListener((message) -> {
			});
			factory.afterPropertiesSet();
			LogAccessor logger = spyLogger(factory);

			factory.start();
			TestingUtilities.waitListening(factory, null);
			factory.stop();
			awaitStopped(factory);

			assertThat(factory.isRunning()).isFalse();
			assertThat(exceptionEvents).isEmpty();
			verify(logger, never()).error(any(Throwable.class), eq(SELECTOR_CLOSED_MESSAGE));
		}
		finally {
			factory.stop();
			taskExecutor.shutdownNow();
		}
	}

	private static LogAccessor spyLogger(AbstractConnectionFactory factory) {
		LogAccessor logger = spy(TestUtils.<LogAccessor>getPropertyValue(factory, "logger"));
		new DirectFieldAccessor(factory).setPropertyValue("logger", logger);
		return logger;
	}

	private static void awaitSelector(AbstractConnectionFactory factory) {
		await().atMost(Duration.ofSeconds(5))
				.until(() -> {
					Selector selector = TestUtils.getPropertyValue(factory, "selector");
					return selector != null && selector.isOpen();
				});
	}

	private static void awaitStopped(AbstractConnectionFactory factory) {
		// Closing the selector unblocks the I/O thread immediately; give that thread
		// time to observe ClosedSelectorException before asserting it did not log ERROR.
		await().pollDelay(Duration.ofMillis(100))
				.atMost(Duration.ofSeconds(2))
				.until(() -> !factory.isRunning());
	}

}
