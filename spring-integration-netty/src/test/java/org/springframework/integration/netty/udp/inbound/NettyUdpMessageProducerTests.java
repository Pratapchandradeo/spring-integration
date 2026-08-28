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

package org.springframework.integration.netty.udp.inbound;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.ip.IpHeaders;
import org.springframework.integration.mapping.InboundMessageMapper;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.support.ErrorMessage;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class NettyUdpMessageProducerTests implements TestApplicationContextAware {

	@Test
	void bindsToEphemeralPortAndReceivesDatagram() throws Exception {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = createProducer("127.0.0.1", 0);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			assertThat(producer.getBoundPort()).isPositive();
			sendDatagram("127.0.0.1", producer.getBoundPort(), "hello");
			Message<?> received = output.receive(10_000);
			assertThat(received).isNotNull();
			assertThat(received.getPayload()).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
			assertThat(received.getHeaders().get(IpHeaders.IP_ADDRESS)).isNotNull();
			assertThat(received.getHeaders().get(IpHeaders.HOSTNAME)).isEqualTo(received.getHeaders().get(IpHeaders.IP_ADDRESS));
			assertThat(received.getHeaders().get(IpHeaders.PORT)).isInstanceOf(Integer.class);
			assertThat(received.getHeaders().get(IpHeaders.PACKET_ADDRESS)).isInstanceOf(InetSocketAddress.class);
			assertThat(received.getHeaders().get(IpHeaders.LOCAL_ADDRESS)).isNotNull();
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void customMapperIsUsed() throws Exception {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = createProducer("127.0.0.1", 0);
		producer.setOutputChannel(output);
		producer.setMessageMapper((bytes, headers) ->
				MessageBuilder.withPayload(new String(bytes, StandardCharsets.UTF_8).toUpperCase())
						.copyHeadersIfAbsent(headers)
						.build());
		producer.afterPropertiesSet();
		producer.start();
		try {
			sendDatagram("127.0.0.1", producer.getBoundPort(), "ping");
			Message<?> received = output.receive(10_000);
			assertThat(received).isNotNull();
			assertThat(received.getPayload()).isEqualTo("PING");
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void mappingFailureGoesToErrorChannel() throws Exception {
		QueueChannel errorChannel = new QueueChannel();
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = createProducer("127.0.0.1", 0);
		producer.setOutputChannel(output);
		producer.setErrorChannel(errorChannel);
		InboundMessageMapper<byte[]> failingMapper = (bytes, headers) -> {
			throw new MessagingException("boom");
		};
		producer.setMessageMapper(failingMapper);
		producer.afterPropertiesSet();
		producer.start();
		try {
			sendDatagram("127.0.0.1", producer.getBoundPort(), "bad");
			Message<?> error = errorChannel.receive(10_000);
			assertThat(error).isInstanceOf(ErrorMessage.class);
			assertThat(output.receive(100)).isNull();
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void restartCreatesNewBinding() throws Exception {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = createProducer("127.0.0.1", 0);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		int firstPort = producer.getBoundPort();
		sendDatagram("127.0.0.1", firstPort, "one");
		assertThat(output.receive(10_000)).isNotNull();
		producer.stop();
		assertThat(producer.getBoundPort()).isZero();

		producer.start();
		try {
			int secondPort = producer.getBoundPort();
			assertThat(secondPort).isPositive();
			sendDatagram("127.0.0.1", secondPort, "two");
			Message<?> received = output.receive(10_000);
			assertThat(received).isNotNull();
			assertThat(received.getPayload()).isEqualTo("two".getBytes(StandardCharsets.UTF_8));
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void doesNotDispatchOnEventLoopThread() throws Exception {
		CountDownLatch latch = new CountDownLatch(1);
		AtomicReference<String> threadName = new AtomicReference<>();
		DirectChannel output = new DirectChannel();
		output.subscribe((message) -> {
			threadName.set(Thread.currentThread().getName());
			latch.countDown();
		});
		NettyUdpMessageProducer producer = createProducer("127.0.0.1", 0);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			sendDatagram("127.0.0.1", producer.getBoundPort(), "offloop");
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(threadName.get()).isNotNull();
			assertThat(threadName.get().toLowerCase()).doesNotContain("nio");
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void receivesEmptyDatagram() throws Exception {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = createProducer("127.0.0.1", 0);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			try (DatagramSocket socket = new DatagramSocket()) {
				byte[] payload = new byte[0];
				socket.send(new DatagramPacket(payload, payload.length,
						new InetSocketAddress("127.0.0.1", producer.getBoundPort())));
			}
			Message<?> received = output.receive(10_000);
			assertThat(received).isNotNull();
			assertThat((byte[]) received.getPayload()).isEmpty();
		}
		finally {
			producer.stop();
		}
	}

	private static NettyUdpMessageProducer createProducer(String host, int port) {
		NettyUdpMessageProducer producer = new NettyUdpMessageProducer(host, port);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		return producer;
	}

	private static void sendDatagram(String host, int port, String payload) throws Exception {
		try (DatagramSocket socket = new DatagramSocket()) {
			byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
			socket.send(new DatagramPacket(bytes, bytes.length, new InetSocketAddress(host, port)));
		}
	}

}
