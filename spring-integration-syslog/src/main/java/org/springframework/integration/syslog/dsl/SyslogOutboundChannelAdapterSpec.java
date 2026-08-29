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

import org.jspecify.annotations.Nullable;

import org.springframework.integration.dsl.MessageHandlerSpec;
import org.springframework.integration.ip.tcp.connection.AbstractClientConnectionFactory;
import org.springframework.integration.ip.udp.outbound.UnicastSendingMessageHandler;
import org.springframework.integration.syslog.SyslogMessageEncoder;
import org.springframework.integration.syslog.config.SyslogSendingMessageHandlerFactoryBean;
import org.springframework.integration.syslog.outbound.SyslogSendingMessageHandlerSupport;
import org.springframework.integration.syslog.outbound.TcpSyslogSendingMessageHandler;
import org.springframework.integration.syslog.outbound.UdpSyslogSendingMessageHandler;
import org.springframework.util.Assert;

/**
 * A {@link MessageHandlerSpec} for syslog outbound channel adapters.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class SyslogOutboundChannelAdapterSpec
		extends MessageHandlerSpec<SyslogOutboundChannelAdapterSpec, SyslogSendingMessageHandlerSupport> {

	private final String host;

	private int port;

	private SyslogSendingMessageHandlerFactoryBean.Protocol protocol = SyslogSendingMessageHandlerFactoryBean.Protocol.udp;

	private @Nullable SyslogMessageEncoder encoder;

	private @Nullable Integer facility;

	private @Nullable Integer severity;

	private @Nullable String appName;

	private @Nullable AbstractClientConnectionFactory connectionFactory;

	private @Nullable UnicastSendingMessageHandler udpAdapter;

	SyslogOutboundChannelAdapterSpec(String host, int port) {
		this.host = host;
		this.port = port;
		this.target = new UdpSyslogSendingMessageHandler(host, port);
	}

	/**
	 * Set the transport protocol. Defaults to UDP.
	 * @param protocol the protocol
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec protocol(SyslogSendingMessageHandlerFactoryBean.Protocol protocol) {
		Assert.notNull(protocol, "'protocol' must not be null");
		if (this.protocol != protocol) {
			this.protocol = protocol;
			recreateHandler();
		}
		return _this();
	}

	/**
	 * Set the destination port.
	 * @param port the destination port
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec port(int port) {
		this.port = port;
		this.target.setPort(port);
		return _this();
	}

	/**
	 * Set the syslog encoder. Defaults to RFC 3164.
	 * @param encoder the encoder
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec encoder(SyslogMessageEncoder encoder) {
		this.encoder = encoder;
		this.target.setEncoder(encoder);
		return _this();
	}

	/**
	 * Set the default facility when the message does not supply one.
	 * @param facility the facility (0-23)
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec facility(int facility) {
		this.facility = facility;
		this.target.setFacility(facility);
		return _this();
	}

	/**
	 * Set the default severity when the message does not supply one.
	 * @param severity the severity (0-7)
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec severity(int severity) {
		this.severity = severity;
		this.target.setSeverity(severity);
		return _this();
	}

	/**
	 * Set the default TAG / APP-NAME when the message does not supply one.
	 * @param appName the application name
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec appName(String appName) {
		this.appName = appName;
		this.target.setAppName(appName);
		return _this();
	}

	/**
	 * Provide a TCP client connection factory. Switches the adapter to TCP.
	 * @param connectionFactory the client connection factory
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec connectionFactory(AbstractClientConnectionFactory connectionFactory) {
		Assert.notNull(connectionFactory, "'connectionFactory' must not be null");
		this.connectionFactory = connectionFactory;
		if (this.protocol != SyslogSendingMessageHandlerFactoryBean.Protocol.tcp) {
			this.protocol = SyslogSendingMessageHandlerFactoryBean.Protocol.tcp;
			recreateHandler();
		}
		else {
			((TcpSyslogSendingMessageHandler) this.target).setConnectionFactory(connectionFactory);
		}
		return _this();
	}

	/**
	 * Provide an existing UDP sender. Switches the adapter to UDP.
	 * @param udpAdapter the UDP sender
	 * @return the spec
	 */
	public SyslogOutboundChannelAdapterSpec udpAdapter(UnicastSendingMessageHandler udpAdapter) {
		Assert.notNull(udpAdapter, "'udpAdapter' must not be null");
		this.udpAdapter = udpAdapter;
		if (this.protocol != SyslogSendingMessageHandlerFactoryBean.Protocol.udp) {
			this.protocol = SyslogSendingMessageHandlerFactoryBean.Protocol.udp;
			recreateHandler();
		}
		else {
			((UdpSyslogSendingMessageHandler) this.target).setUdpAdapter(udpAdapter);
		}
		return _this();
	}

	private void recreateHandler() {
		SyslogSendingMessageHandlerSupport handler =
				this.protocol == SyslogSendingMessageHandlerFactoryBean.Protocol.tcp
						? new TcpSyslogSendingMessageHandler(this.host, this.port)
						: new UdpSyslogSendingMessageHandler(this.host, this.port);
		if (this.encoder != null) {
			handler.setEncoder(this.encoder);
		}
		if (this.facility != null) {
			handler.setFacility(this.facility);
		}
		if (this.severity != null) {
			handler.setSeverity(this.severity);
		}
		if (this.appName != null) {
			handler.setAppName(this.appName);
		}
		if (this.connectionFactory != null && handler instanceof TcpSyslogSendingMessageHandler tcpHandler) {
			tcpHandler.setConnectionFactory(this.connectionFactory);
		}
		if (this.udpAdapter != null && handler instanceof UdpSyslogSendingMessageHandler udpHandler) {
			udpHandler.setUdpAdapter(this.udpAdapter);
		}
		this.target = handler;
	}

}
