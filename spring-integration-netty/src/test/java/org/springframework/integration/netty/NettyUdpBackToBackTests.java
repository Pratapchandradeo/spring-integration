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

package org.springframework.integration.netty;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import reactor.netty.resources.LoopResources;
import reactor.netty.udp.UdpClient;
import reactor.netty.udp.UdpServer;

import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.ip.udp.inbound.UnicastReceivingChannelAdapter;
import org.springframework.integration.ip.udp.outbound.UnicastSendingMessageHandler;
import org.springframework.integration.netty.udp.inbound.NettyUdpMessageProducer;
import org.springframework.integration.netty.udp.outbound.NettyUdpMessageHandler;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class NettyUdpBackToBackTests implements TestApplicationContextAware {

	@Test
	void nettyOutboundToNettyInbound() {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = new NettyUdpMessageProducer("127.0.0.1", 0);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			NettyUdpMessageHandler handler = new NettyUdpMessageHandler("127.0.0.1", producer.getBoundPort());
			handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			handler.afterPropertiesSet();
			handler.start();
			try {
				handler.handleMessage(new GenericMessage<>("netty-to-netty")).block(Duration.ofSeconds(5));
				Message<?> received = output.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("netty-to-netty".getBytes(StandardCharsets.UTF_8));
			}
			finally {
				handler.stop();
			}
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void ipOutboundToNettyInbound() {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = new NettyUdpMessageProducer("127.0.0.1", 0);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			UnicastSendingMessageHandler ipOutbound =
					new UnicastSendingMessageHandler("127.0.0.1", producer.getBoundPort());
			ipOutbound.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			ipOutbound.afterPropertiesSet();
			ipOutbound.start();
			try {
				ipOutbound.handleMessage(new GenericMessage<>("ip-to-netty".getBytes(StandardCharsets.UTF_8)));
				Message<?> received = output.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("ip-to-netty".getBytes(StandardCharsets.UTF_8));
			}
			finally {
				ipOutbound.stop();
			}
		}
		finally {
			producer.stop();
		}
	}

	@Test
	void nettyOutboundToIpInbound() {
		QueueChannel output = new QueueChannel();
		UnicastReceivingChannelAdapter ipInbound = new UnicastReceivingChannelAdapter(0);
		ipInbound.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		ipInbound.setApplicationEventPublisher((event) -> {
		});
		ipInbound.setOutputChannel(output);
		ipInbound.setLocalAddress("127.0.0.1");
		ipInbound.afterPropertiesSet();
		ipInbound.start();
		try {
			await().atMost(Duration.ofSeconds(10)).until(ipInbound::isListening);
			NettyUdpMessageHandler handler = new NettyUdpMessageHandler("127.0.0.1", ipInbound.getPort());
			handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			handler.afterPropertiesSet();
			handler.start();
			try {
				handler.handleMessage(new GenericMessage<>("netty-to-ip")).block(Duration.ofSeconds(5));
				Message<?> received = output.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("netty-to-ip".getBytes(StandardCharsets.UTF_8));
			}
			finally {
				handler.stop();
			}
		}
		finally {
			ipInbound.stop();
		}
	}

	@Test
	void sharedLoopResourcesSurviveStoppingOneEndpoint() {
		LoopResources loops = LoopResources.create("shared-udp-test", 2, true);
		QueueChannel firstOutput = new QueueChannel();
		QueueChannel secondOutput = new QueueChannel();
		NettyUdpMessageProducer first = new NettyUdpMessageProducer(
				UdpServer.create().host("127.0.0.1").port(0).runOn(loops));
		first.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		first.setOutputChannel(firstOutput);
		first.afterPropertiesSet();
		NettyUdpMessageProducer second = new NettyUdpMessageProducer(
				UdpServer.create().host("127.0.0.1").port(0).runOn(loops));
		second.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		second.setOutputChannel(secondOutput);
		second.afterPropertiesSet();
		first.start();
		second.start();
		try {
			NettyUdpMessageHandler toFirst = new NettyUdpMessageHandler(
					UdpClient.create().host("127.0.0.1").port(first.getBoundPort()).runOn(loops));
			toFirst.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			toFirst.afterPropertiesSet();
			toFirst.start();
			try {
				toFirst.handleMessage(new GenericMessage<>("to-first")).block(Duration.ofSeconds(5));
				assertThat(firstOutput.receive(10_000)).isNotNull();
			}
			finally {
				toFirst.stop();
			}
			first.stop();

			NettyUdpMessageHandler toSecond = new NettyUdpMessageHandler(
					UdpClient.create().host("127.0.0.1").port(second.getBoundPort()).runOn(loops));
			toSecond.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			toSecond.afterPropertiesSet();
			toSecond.start();
			try {
				toSecond.handleMessage(new GenericMessage<>("to-second")).block(Duration.ofSeconds(5));
				Message<?> received = secondOutput.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("to-second".getBytes(StandardCharsets.UTF_8));
			}
			finally {
				toSecond.stop();
			}
		}
		finally {
			second.stop();
			first.stop();
			loops.disposeLater().block(Duration.ofSeconds(5));
		}
	}

	@Test
	@EnabledIf("ipv6Available")
	void ipv6Loopback() {
		QueueChannel output = new QueueChannel();
		NettyUdpMessageProducer producer = new NettyUdpMessageProducer("::1", 0);
		producer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		producer.setOutputChannel(output);
		producer.afterPropertiesSet();
		producer.start();
		try {
			NettyUdpMessageHandler handler = new NettyUdpMessageHandler("::1", producer.getBoundPort());
			handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
			handler.afterPropertiesSet();
			handler.start();
			try {
				handler.handleMessage(new GenericMessage<>("ipv6")).block(Duration.ofSeconds(5));
				Message<?> received = output.receive(10_000);
				assertThat(received).isNotNull();
				assertThat(received.getPayload()).isEqualTo("ipv6".getBytes(StandardCharsets.UTF_8));
			}
			finally {
				handler.stop();
			}
		}
		finally {
			producer.stop();
		}
	}

	static boolean ipv6Available() {
		try {
			InetAddress.getByName("::1");
			return true;
		}
		catch (UnknownHostException ex) {
			return false;
		}
	}

}
