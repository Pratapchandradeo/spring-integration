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

import java.util.Map;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.ip.tcp.connection.AbstractClientConnectionFactory;
import org.springframework.integration.ip.tcp.connection.AbstractServerConnectionFactory;
import org.springframework.integration.ip.tcp.connection.TcpNetClientConnectionFactory;
import org.springframework.integration.ip.tcp.connection.TcpNioServerConnectionFactory;
import org.springframework.integration.ip.util.TestingUtilities;
import org.springframework.integration.syslog.RFC5424MessageConverter;
import org.springframework.integration.syslog.RFC5424SyslogMessageEncoder;
import org.springframework.integration.syslog.SyslogHeaders;
import org.springframework.integration.syslog.config.SyslogReceivingChannelAdapterFactoryBean;
import org.springframework.integration.syslog.inbound.RFC6587SyslogDeserializer;
import org.springframework.integration.syslog.inbound.TcpSyslogReceivingChannelAdapter;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.TaskScheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class TcpSyslogSendingMessageHandlerTests {

	@Test
	public void sendLfFramedRfc3164ToExistingTcpInboundAdapter() throws Exception {
		SyslogReceivingChannelAdapterFactoryBean factory = new SyslogReceivingChannelAdapterFactoryBean(
				SyslogReceivingChannelAdapterFactoryBean.Protocol.tcp);
		PollableChannel outputChannel = new QueueChannel();
		factory.setPort(0);
		factory.setOutputChannel(outputChannel);
		factory.setBeanFactory(tcpBeanFactory());
		factory.setApplicationEventPublisher(mock());
		factory.afterPropertiesSet();
		factory.start();
		AbstractServerConnectionFactory server = TestUtils.getPropertyValue(factory, "syslogAdapter.connectionFactory");
		TestingUtilities.waitListening(server, null);
		TcpSyslogReceivingChannelAdapter receiver = (TcpSyslogReceivingChannelAdapter) factory.getObject();

		TcpSyslogSendingMessageHandler sender = new TcpSyslogSendingMessageHandler("localhost", server.getPort());
		sender.setBeanFactory(tcpBeanFactory());
		sender.setApplicationEventPublisher(mock());
		sender.afterPropertiesSet();
		sender.start();
		try {
			sender.handleMessage(rfc3164Message());

			Message<?> received = outputChannel.receive(10000);
			assertThat(received).isNotNull();
			assertThat(received.getHeaders().get(SyslogHeaders.HOST)).isEqualTo("WEBERN");
			assertThat(received.getHeaders().get(SyslogHeaders.FACILITY)).isEqualTo(19);
			assertThat(received.getHeaders().get(SyslogHeaders.TAG)).isEqualTo("TESTING");
		}
		finally {
			sender.stop();
			receiver.stop();
		}
	}

	@Test
	public void sendRfc5424OctetCountingToExistingTcpInboundAdapter() throws Exception {
		ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
		CountDownLatch events = new CountDownLatch(2);
		doAnswer((invocation) -> {
			events.countDown();
			return null;
		}).when(publisher).publishEvent(any(ApplicationEvent.class));

		SyslogReceivingChannelAdapterFactoryBean factory = new SyslogReceivingChannelAdapterFactoryBean(
				SyslogReceivingChannelAdapterFactoryBean.Protocol.tcp);
		PollableChannel outputChannel = new QueueChannel();
		factory.setOutputChannel(outputChannel);
		factory.setBeanFactory(tcpBeanFactory());
		factory.setApplicationEventPublisher(publisher);
		AbstractServerConnectionFactory server = new TcpNioServerConnectionFactory(0);
		server.setBeanFactory(tcpBeanFactory());
		server.setDeserializer(new RFC6587SyslogDeserializer());
		server.setApplicationEventPublisher(publisher);
		server.afterPropertiesSet();
		factory.setConnectionFactory(server);
		factory.setConverter(new RFC5424MessageConverter());
		factory.afterPropertiesSet();
		factory.start();
		TestingUtilities.waitListening(server, null);
		TcpSyslogReceivingChannelAdapter receiver = (TcpSyslogReceivingChannelAdapter) factory.getObject();

		TcpNetClientConnectionFactory client = new TcpNetClientConnectionFactory("localhost", server.getPort());
		client.setSerializer(new RFC6587SyslogSerializer());
		client.setBeanFactory(tcpBeanFactory());
		client.setApplicationEventPublisher(publisher);
		client.afterPropertiesSet();

		TcpSyslogSendingMessageHandler sender = new TcpSyslogSendingMessageHandler();
		sender.setConnectionFactory(client);
		sender.setEncoder(new RFC5424SyslogMessageEncoder());
		sender.setBeanFactory(tcpBeanFactory());
		sender.afterPropertiesSet();
		sender.start();
		try {
			assertThat(sender.isConnectionFactorySet()).isTrue();
			assertThat(sender.getConnectionFactory()).isSameAs(client);

			sender.handleMessage(MessageBuilder.withPayload("Removing instance")
					.setHeader(SyslogHeaders.FACILITY, 1)
					.setHeader(SyslogHeaders.SEVERITY, 6)
					.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
					.setHeader(SyslogHeaders.HOST, "loggregator")
					.setHeader(SyslogHeaders.APP_NAME, "d0602076-b14a-4c55-852a-981e7afeed38")
					.setHeader(SyslogHeaders.PROCID, "DEA")
					.build());

			@SuppressWarnings("unchecked")
			Message<Map<String, ?>> received = (Message<Map<String, ?>>) outputChannel.receive(10000);
			assertThat(received).isNotNull();
			assertThat(received.getPayload().get(SyslogHeaders.HOST)).isEqualTo("loggregator");
			assertThat(received.getPayload().get(SyslogHeaders.APP_NAME))
					.isEqualTo("d0602076-b14a-4c55-852a-981e7afeed38");
			assertThat(received.getPayload().get(SyslogHeaders.MESSAGE)).isEqualTo("Removing instance");
		}
		finally {
			sender.stop();
			receiver.stop();
		}
	}

	@Test
	public void injectedFactoryMustBeClient() {
		TcpNetClientConnectionFactory client = new TcpNetClientConnectionFactory("localhost", 1514);
		TcpSyslogSendingMessageHandler sender = new TcpSyslogSendingMessageHandler();
		sender.setConnectionFactory(client);
		assertThat(sender.getConnectionFactory()).isInstanceOf(AbstractClientConnectionFactory.class);
	}

	@Test
	public void componentTypeIsTcpOutbound() {
		assertThat(new TcpSyslogSendingMessageHandler("localhost").getComponentType())
				.isEqualTo("syslog:outbound-channel-adapter(tcp)");
	}

	@Test
	public void missingHostFailsInitialization() {
		TcpSyslogSendingMessageHandler sender = new TcpSyslogSendingMessageHandler();
		sender.setBeanFactory(tcpBeanFactory());
		assertThatIllegalStateException()
				.isThrownBy(sender::afterPropertiesSet)
				.withMessageContaining("host");
	}

	@Test
	public void constructorUsesDefaultPort() {
		assertThat(new TcpSyslogSendingMessageHandler("localhost").getPort())
				.isEqualTo(SyslogSendingMessageHandlerSupport.DEFAULT_PORT);
	}

	private static Message<?> rfc3164Message() {
		return MessageBuilder.withPayload("TEST SYSLOG MESSAGE")
				.setHeader(SyslogHeaders.FACILITY, 19)
				.setHeader(SyslogHeaders.SEVERITY, 6)
				.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
				.setHeader(SyslogHeaders.HOST, "WEBERN")
				.setHeader(SyslogHeaders.TAG, "TESTING")
				.build();
	}

	private static BeanFactory tcpBeanFactory() {
		BeanFactory beanFactory = mock(BeanFactory.class);
		TaskScheduler taskScheduler = mock(TaskScheduler.class);
		when(beanFactory.getBean(eq("taskScheduler"), Mockito.<Class<TaskScheduler>>any()))
				.thenReturn(taskScheduler);
		when(beanFactory.containsBean("taskScheduler")).thenReturn(true);
		return beanFactory;
	}

}
