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

package org.springframework.integration.syslog.config;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.parsing.BeanDefinitionParsingException;
import org.springframework.context.support.ClassPathXmlApplicationContext;
import org.springframework.integration.endpoint.EventDrivenConsumer;
import org.springframework.integration.ip.tcp.connection.AbstractClientConnectionFactory;
import org.springframework.integration.syslog.DefaultSyslogMessageEncoder;
import org.springframework.integration.syslog.RFC5424SyslogMessageEncoder;
import org.springframework.integration.syslog.outbound.SyslogSendingMessageHandlerSupport;
import org.springframework.integration.syslog.outbound.TcpSyslogSendingMessageHandler;
import org.springframework.integration.syslog.outbound.UdpSyslogSendingMessageHandler;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
public class SyslogOutboundChannelAdapterParserTests {

	@Autowired
	@Qualifier("simplestUdp")
	private EventDrivenConsumer simplestUdp;

	@Autowired
	@Qualifier("fullBoatUdp")
	private EventDrivenConsumer fullBoatUdp;

	@Autowired
	@Qualifier("simplestTcp")
	private EventDrivenConsumer simplestTcp;

	@Autowired
	@Qualifier("tcpWithFactory")
	private EventDrivenConsumer tcpWithFactory;

	@Autowired
	private DefaultSyslogMessageEncoder rfc3164Encoder;

	@Autowired
	private RFC5424SyslogMessageEncoder rfc5424Encoder;

	@Autowired
	private AbstractClientConnectionFactory clientCf;

	@Test
	public void testSimplestUdp() {
		UdpSyslogSendingMessageHandler handler = handler(this.simplestUdp, UdpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<String>getPropertyValue(handler, "host")).isEqualTo("localhost");
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "port"))
				.isEqualTo(SyslogSendingMessageHandlerSupport.DEFAULT_PORT);
		assertThat(handler.getComponentType()).isEqualTo("syslog:outbound-channel-adapter(udp)");
		assertThat(TestUtils.<Object>getPropertyValue(handler, "encoder")).isInstanceOf(DefaultSyslogMessageEncoder.class);
	}

	@Test
	public void testFullBoatUdp() {
		UdpSyslogSendingMessageHandler handler = handler(this.fullBoatUdp, UdpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<String>getPropertyValue(handler, "host")).isEqualTo("localhost");
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "port")).isEqualTo(1514);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "encoder")).isSameAs(this.rfc3164Encoder);
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "encoder.facility")).isEqualTo(1);
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "encoder.severity")).isEqualTo(5);
		assertThat(TestUtils.<String>getPropertyValue(handler, "encoder.appName")).isEqualTo("myapp");
	}

	@Test
	public void testSimplestTcp() {
		TcpSyslogSendingMessageHandler handler = handler(this.simplestTcp, TcpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<String>getPropertyValue(handler, "host")).isEqualTo("localhost");
		assertThat(TestUtils.<Integer>getPropertyValue(handler, "port")).isEqualTo(1514);
		assertThat(handler.getComponentType()).isEqualTo("syslog:outbound-channel-adapter(tcp)");
		assertThat(TestUtils.<Boolean>getPropertyValue(handler, "connectionFactorySet")).isFalse();
		assertThat(TestUtils.<Object>getPropertyValue(handler, "connectionFactory"))
				.isInstanceOf(AbstractClientConnectionFactory.class);
	}

	@Test
	public void testTcpWithConnectionFactory() {
		TcpSyslogSendingMessageHandler handler = handler(this.tcpWithFactory, TcpSyslogSendingMessageHandler.class);
		assertThat(TestUtils.<Boolean>getPropertyValue(handler, "connectionFactorySet")).isTrue();
		assertThat(TestUtils.<Object>getPropertyValue(handler, "connectionFactory")).isSameAs(this.clientCf);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "encoder")).isSameAs(this.rfc5424Encoder);
	}

	@Test
	public void testMissingHost() {
		assertThatExceptionOfType(BeanDefinitionParsingException.class)
				.isThrownBy(() ->
						new ClassPathXmlApplicationContext(getClass().getSimpleName() + "-fail1-context.xml",
								getClass()))
				.withMessageContaining("'host' or 'connection-factory' is required");
	}

	@Test
	public void testUdpWithConnectionFactory() {
		assertThatExceptionOfType(BeanCreationException.class)
				.isThrownBy(() ->
						new ClassPathXmlApplicationContext(getClass().getSimpleName() + "-fail2-context.xml",
								getClass()))
				.withStackTraceContaining("Cannot specify 'connection-factory' unless the protocol is 'tcp'");
	}

	@Test
	public void testTcpPortAndConnectionFactory() {
		assertThatExceptionOfType(BeanCreationException.class)
				.isThrownBy(() ->
						new ClassPathXmlApplicationContext(getClass().getSimpleName() + "-fail3-context.xml",
								getClass()))
				.withStackTraceContaining("Cannot specify both 'port' and 'connectionFactory'");
	}

	@SuppressWarnings("unchecked")
	private static <T> T handler(EventDrivenConsumer consumer, Class<T> type) {
		Object handler = TestUtils.getPropertyValue(consumer, "handler");
		assertThat(handler).isInstanceOf(type);
		return (T) handler;
	}

}
