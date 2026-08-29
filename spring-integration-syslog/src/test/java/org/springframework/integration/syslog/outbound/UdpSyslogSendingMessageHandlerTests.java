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

package org.springframework.integration.syslog.outbound;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.ip.udp.inbound.UnicastReceivingChannelAdapter;
import org.springframework.integration.ip.udp.outbound.UnicastSendingMessageHandler;
import org.springframework.integration.ip.util.TestingUtilities;
import org.springframework.integration.syslog.SyslogHeaders;
import org.springframework.integration.syslog.config.SyslogReceivingChannelAdapterFactoryBean;
import org.springframework.integration.syslog.inbound.UdpSyslogReceivingChannelAdapter;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.integration.transformer.SyslogToMapTransformer;
import org.springframework.messaging.Message;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.MessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.Mockito.mock;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class UdpSyslogSendingMessageHandlerTests {

	@Test
	public void sendToExistingUdpInboundAdapter() throws Exception {
		SyslogReceivingChannelAdapterFactoryBean factory = new SyslogReceivingChannelAdapterFactoryBean(
				SyslogReceivingChannelAdapterFactoryBean.Protocol.udp);
		PollableChannel outputChannel = new QueueChannel();
		factory.setPort(0);
		factory.setOutputChannel(outputChannel);
		factory.setBeanFactory(mock());
		factory.setApplicationEventPublisher(mock());
		factory.afterPropertiesSet();
		factory.start();
		UnicastReceivingChannelAdapter server = TestUtils.getPropertyValue(factory, "syslogAdapter.udpAdapter");
		TestingUtilities.waitListening(server, null);
		UdpSyslogReceivingChannelAdapter receiver = (UdpSyslogReceivingChannelAdapter) factory.getObject();

		UdpSyslogSendingMessageHandler sender = new UdpSyslogSendingMessageHandler("localhost", server.getPort());
		sender.setBeanFactory(mock(BeanFactory.class));
		sender.afterPropertiesSet();
		sender.start();
		try {
			Message<?> outbound = MessageBuilder.withPayload("TEST SYSLOG MESSAGE")
					.setHeader(SyslogHeaders.FACILITY, 19)
					.setHeader(SyslogHeaders.SEVERITY, 6)
					.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
					.setHeader(SyslogHeaders.HOST, "WEBERN")
					.setHeader(SyslogHeaders.TAG, "TESTING")
					.build();
			sender.handleMessage(outbound);

			Message<?> received = outputChannel.receive(10000);
			assertThat(received).isNotNull();
			assertThat(received.getHeaders().get(SyslogHeaders.HOST)).isEqualTo("WEBERN");
			assertThat(received.getHeaders().get(SyslogHeaders.FACILITY)).isEqualTo(19);
			assertThat(received.getHeaders().get(SyslogHeaders.SEVERITY)).isEqualTo(6);
			assertThat(received.getHeaders().get(SyslogHeaders.TAG)).isEqualTo("TESTING");
			@SuppressWarnings("unchecked")
			Map<String, ?> payload = (Map<String, ?>) received.getPayload();
			assertThat(payload.get(SyslogToMapTransformer.MESSAGE)).isEqualTo(" TEST SYSLOG MESSAGE");
		}
		finally {
			sender.stop();
			receiver.stop();
		}
	}

	@Test
	public void rawPayloadIsPassedThrough() throws Exception {
		SyslogReceivingChannelAdapterFactoryBean factory = new SyslogReceivingChannelAdapterFactoryBean(
				SyslogReceivingChannelAdapterFactoryBean.Protocol.udp);
		PollableChannel outputChannel = new QueueChannel();
		factory.setPort(0);
		factory.setOutputChannel(outputChannel);
		factory.setBeanFactory(mock());
		factory.setApplicationEventPublisher(mock());
		factory.afterPropertiesSet();
		factory.start();
		UnicastReceivingChannelAdapter server = TestUtils.getPropertyValue(factory, "syslogAdapter.udpAdapter");
		TestingUtilities.waitListening(server, null);
		UdpSyslogReceivingChannelAdapter receiver = (UdpSyslogReceivingChannelAdapter) factory.getObject();

		UdpSyslogSendingMessageHandler sender = new UdpSyslogSendingMessageHandler("localhost", server.getPort());
		sender.setBeanFactory(mock(BeanFactory.class));
		sender.afterPropertiesSet();
		sender.start();
		try {
			byte[] raw = "<158>Jul 26 22:08:35 WEBERN TESTING TEST SYSLOG MESSAGE"
					.getBytes(StandardCharsets.UTF_8);
			sender.handleMessage(MessageBuilder.withPayload(raw).build());

			Message<?> received = outputChannel.receive(10000);
			assertThat(received).isNotNull();
			assertThat(received.getHeaders().get(SyslogHeaders.HOST)).isEqualTo("WEBERN");
			assertThat(received.getHeaders().get(SyslogHeaders.TAG)).isEqualTo("TESTING");
		}
		finally {
			sender.stop();
			receiver.stop();
		}
	}

	@Test
	public void injectedUdpAdapterIsUsed() throws Exception {
		SyslogReceivingChannelAdapterFactoryBean factory = new SyslogReceivingChannelAdapterFactoryBean(
				SyslogReceivingChannelAdapterFactoryBean.Protocol.udp);
		PollableChannel outputChannel = new QueueChannel();
		factory.setPort(0);
		factory.setOutputChannel(outputChannel);
		factory.setBeanFactory(mock());
		factory.setApplicationEventPublisher(mock());
		factory.afterPropertiesSet();
		factory.start();
		UnicastReceivingChannelAdapter server = TestUtils.getPropertyValue(factory, "syslogAdapter.udpAdapter");
		TestingUtilities.waitListening(server, null);
		UdpSyslogReceivingChannelAdapter receiver = (UdpSyslogReceivingChannelAdapter) factory.getObject();

		UnicastSendingMessageHandler udpAdapter = new UnicastSendingMessageHandler("localhost", server.getPort());

		UdpSyslogSendingMessageHandler sender = new UdpSyslogSendingMessageHandler();
		sender.setUdpAdapter(udpAdapter);
		sender.setBeanFactory(mock(BeanFactory.class));
		sender.afterPropertiesSet();
		sender.start();
		try {
			assertThat(sender.isUdpAdapterSet()).isTrue();
			assertThat(sender.getUdpAdapter()).isSameAs(udpAdapter);
			sender.handleMessage(MessageBuilder.withPayload("hello")
					.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
					.setHeader(SyslogHeaders.HOST, "myhost")
					.build());

			Message<?> received = outputChannel.receive(10000);
			assertThat(received).isNotNull();
			assertThat(received.getHeaders().get(SyslogHeaders.HOST)).isEqualTo("myhost");
		}
		finally {
			sender.stop();
			receiver.stop();
		}
	}

	@Test
	public void componentTypeIsUdpOutbound() {
		assertThat(new UdpSyslogSendingMessageHandler("localhost").getComponentType())
				.isEqualTo("syslog:outbound-channel-adapter(udp)");
	}

	@Test
	public void missingHostFailsInitialization() {
		UdpSyslogSendingMessageHandler sender = new UdpSyslogSendingMessageHandler();
		sender.setBeanFactory(mock(BeanFactory.class));
		assertThatIllegalStateException()
				.isThrownBy(sender::afterPropertiesSet)
				.withMessageContaining("host");
	}

	@Test
	public void emptyHostOnConstructorIsRejected() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new UdpSyslogSendingMessageHandler(""));
	}

	@Test
	public void constructorUsesDefaultPort() {
		UdpSyslogSendingMessageHandler sender = new UdpSyslogSendingMessageHandler("localhost");
		assertThat(sender.getPort()).isEqualTo(SyslogSendingMessageHandlerSupport.DEFAULT_PORT);
	}

}
