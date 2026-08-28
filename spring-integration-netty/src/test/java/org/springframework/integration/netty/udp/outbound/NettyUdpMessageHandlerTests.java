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

package org.springframework.integration.netty.udp.outbound;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.netty.udp.inbound.NettyUdpMessageProducer;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class NettyUdpMessageHandlerTests implements TestApplicationContextAware {

	@Test
	void reusesConnectionForMultipleSends() throws Exception {
		try (DatagramSocket receiver = new DatagramSocket(0)) {
			receiver.setSoTimeout(5_000);
			NettyUdpMessageHandler handler = createHandler("127.0.0.1", receiver.getLocalPort());
			handler.afterPropertiesSet();
			handler.start();
			try {
				handler.handleMessage(new GenericMessage<>("one")).block(Duration.ofSeconds(5));
				handler.handleMessage(new GenericMessage<>("two".getBytes(StandardCharsets.UTF_8)))
						.block(Duration.ofSeconds(5));

				assertThat(receivePayload(receiver)).isEqualTo("one");
				assertThat(receivePayload(receiver)).isEqualTo("two");
			}
			finally {
				handler.stop();
			}
		}
	}

	@Test
	void customMapperIsUsed() throws Exception {
		try (DatagramSocket receiver = new DatagramSocket(0)) {
			receiver.setSoTimeout(5_000);
			NettyUdpMessageHandler handler = createHandler("127.0.0.1", receiver.getLocalPort());
			handler.setMessageMapper((message) -> "mapped".getBytes(StandardCharsets.UTF_8));
			handler.afterPropertiesSet();
			handler.start();
			try {
				handler.handleMessage(new GenericMessage<>("ignored")).block(Duration.ofSeconds(5));
				assertThat(receivePayload(receiver)).isEqualTo("mapped");
			}
			finally {
				handler.stop();
			}
		}
	}

	@Test
	void rejectsSendWhileStopped() {
		NettyUdpMessageHandler handler = createHandler("127.0.0.1", 9);
		handler.afterPropertiesSet();
		StepVerifier.create(handler.handleMessage(new GenericMessage<>("nope")))
				.expectError(IllegalStateException.class)
				.verify(Duration.ofSeconds(5));
	}

	@Test
	void restartReconnects() throws Exception {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = new NettyUdpMessageProducer("127.0.0.1", 0);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			NettyUdpMessageHandler handler = createHandler("127.0.0.1", producer.getBoundPort());
			handler.afterPropertiesSet();
			handler.start();
			handler.handleMessage(new GenericMessage<>("first")).block(Duration.ofSeconds(5));
			assertThat(output.receive(10_000)).isNotNull();
			handler.stop();
			StepVerifier.create(handler.handleMessage(new GenericMessage<>("stopped")))
					.expectError(IllegalStateException.class)
					.verify(Duration.ofSeconds(5));
			handler.start();
			try {
				handler.handleMessage(new GenericMessage<>("second")).block(Duration.ofSeconds(5));
				Message<?> received = output.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("second".getBytes(StandardCharsets.UTF_8));
			}
			finally {
				handler.stop();
			}
		}
		finally {
			producer.stop();
		}
	}

	private static NettyUdpMessageHandler createHandler(String host, int port) {
		NettyUdpMessageHandler handler = new NettyUdpMessageHandler(host, port);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		return handler;
	}

	private static String receivePayload(DatagramSocket socket) throws Exception {
		byte[] buffer = new byte[2048];
		DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
		socket.receive(packet);
		return new String(packet.getData(), packet.getOffset(), packet.getLength(), StandardCharsets.UTF_8);
	}

}
