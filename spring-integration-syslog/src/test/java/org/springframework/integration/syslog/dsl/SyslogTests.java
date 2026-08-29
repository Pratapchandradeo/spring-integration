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

package org.springframework.integration.syslog.dsl;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.ip.tcp.connection.TcpNetClientConnectionFactory;
import org.springframework.integration.ip.udp.inbound.UnicastReceivingChannelAdapter;
import org.springframework.integration.ip.udp.outbound.UnicastSendingMessageHandler;
import org.springframework.integration.ip.util.TestingUtilities;
import org.springframework.integration.syslog.RFC5424SyslogMessageEncoder;
import org.springframework.integration.syslog.SyslogHeaders;
import org.springframework.integration.syslog.config.SyslogReceivingChannelAdapterFactoryBean;
import org.springframework.integration.syslog.config.SyslogSendingMessageHandlerFactoryBean;
import org.springframework.integration.syslog.inbound.UdpSyslogReceivingChannelAdapter;
import org.springframework.integration.syslog.outbound.SyslogSendingMessageHandlerSupport;
import org.springframework.integration.syslog.outbound.TcpSyslogSendingMessageHandler;
import org.springframework.integration.syslog.outbound.UdpSyslogSendingMessageHandler;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.MessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class SyslogTests {

	@Test
	public void outboundAdapterDefaultsToUdp() {
		SyslogOutboundChannelAdapterSpec spec = Syslog.outboundAdapter("logs.example.com");
		assertThat(spec.getObject()).isInstanceOf(UdpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<String>getPropertyValue(spec.getObject(), "host")).isEqualTo("logs.example.com");
		assertThat(TestUtils.<Integer>getPropertyValue(spec.getObject(), "port"))
				.isEqualTo(SyslogSendingMessageHandlerSupport.DEFAULT_PORT);
	}

	@Test
	public void protocolTcpCreatesTcpHandler() {
		SyslogOutboundChannelAdapterSpec spec = Syslog.outboundAdapter("logs.example.com", 1514)
				.protocol(SyslogSendingMessageHandlerFactoryBean.Protocol.tcp);
		assertThat(spec.getObject()).isInstanceOf(TcpSyslogSendingMessageHandler.class);
		assertThat(spec.getObject().getComponentType()).isEqualTo("syslog:outbound-channel-adapter(tcp)");
	}

	@Test
	public void fluentOptionsSurviveProtocolSwitch() {
		RFC5424SyslogMessageEncoder encoder = new RFC5424SyslogMessageEncoder();
		SyslogSendingMessageHandlerSupport handler = Syslog.outboundAdapter("logs.example.com", 1514)
				.encoder(encoder)
				.facility(1)
				.severity(5)
				.appName("myapp")
				.protocol(SyslogSendingMessageHandlerFactoryBean.Protocol.tcp)
				.getObject();

		assertThat(handler).isInstanceOf(TcpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "encoder")).isSameAs(encoder);
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "encoder.facility")).isEqualTo(1);
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "encoder.severity")).isEqualTo(5);
		assertThat(TestUtils.<String>getPropertyValue(handler, "encoder.appName")).isEqualTo("myapp");
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "port")).isEqualTo(1514);
	}

	@Test
	public void connectionFactorySwitchesToTcp() {
		TcpNetClientConnectionFactory client = new TcpNetClientConnectionFactory("localhost", 1514);
		SyslogSendingMessageHandlerSupport handler = Syslog.outboundAdapter("localhost")
				.connectionFactory(client)
				.getObject();

		assertThat(handler).isInstanceOf(TcpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "connectionFactory")).isSameAs(client);
	}

	@Test
	public void udpAdapterIsApplied() {
		UnicastSendingMessageHandler udpAdapter = new UnicastSendingMessageHandler("localhost", 1514);
		SyslogSendingMessageHandlerSupport handler = Syslog.outboundAdapter("localhost")
				.udpAdapter(udpAdapter)
				.getObject();

		assertThat(handler).isInstanceOf(UdpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "udpAdapter")).isSameAs(udpAdapter);
	}

	@Test
	public void integrationFlowSendsUdpSyslog() throws Exception {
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

		AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
		context.registerBean("syslogPort", Integer.class, server::getPort);
		context.register(SyslogDslConfig.class);
		try {
			context.refresh();
			MessageChannel toSyslog = context.getBean("toSyslog", MessageChannel.class);
			toSyslog.send(MessageBuilder.withPayload("TEST SYSLOG MESSAGE")
					.setHeader(SyslogHeaders.FACILITY, 19)
					.setHeader(SyslogHeaders.SEVERITY, 6)
					.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
					.setHeader(SyslogHeaders.HOST, "WEBERN")
					.setHeader(SyslogHeaders.TAG, "TESTING")
					.build());

			Message<?> received = outputChannel.receive(10000);
			assertThat(received).isNotNull();
			assertThat(received.getHeaders().get(SyslogHeaders.HOST)).isEqualTo("WEBERN");
			assertThat(received.getHeaders().get(SyslogHeaders.TAG)).isEqualTo("TESTING");
		}
		finally {
			context.close();
			receiver.stop();
		}
	}

	@Configuration
	@EnableIntegration
	static class SyslogDslConfig {

		@Bean
		IntegrationFlow toSyslogFlow(@Qualifier("syslogPort") Integer port) {
			return IntegrationFlow.from("toSyslog")
					.handle(Syslog.outboundAdapter("localhost", port))
					.get();
		}

	}

}
