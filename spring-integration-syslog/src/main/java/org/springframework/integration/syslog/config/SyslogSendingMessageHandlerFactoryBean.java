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

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanNameAware;
import org.springframework.beans.factory.config.AbstractFactoryBean;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ApplicationEventPublisherAware;
import org.springframework.integration.JavaUtils;
import org.springframework.integration.ip.tcp.connection.AbstractClientConnectionFactory;
import org.springframework.integration.ip.udp.outbound.UnicastSendingMessageHandler;
import org.springframework.integration.syslog.SyslogMessageEncoder;
import org.springframework.integration.syslog.outbound.SyslogSendingMessageHandlerSupport;
import org.springframework.integration.syslog.outbound.TcpSyslogSendingMessageHandler;
import org.springframework.integration.syslog.outbound.UdpSyslogSendingMessageHandler;
import org.springframework.util.Assert;

/**
 * Factory bean to create syslog outbound adapters (UDP or TCP).
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class SyslogSendingMessageHandlerFactoryBean extends AbstractFactoryBean<SyslogSendingMessageHandlerSupport>
		implements BeanNameAware, ApplicationEventPublisherAware {

	/**
	 * Transport used by the outbound adapter.
	 */
	public enum Protocol {

		udp, tcp

	}

	private final Protocol protocol;

	private volatile @Nullable SyslogSendingMessageHandlerSupport handler;

	private volatile @Nullable String host;

	private volatile @Nullable Integer port;

	private volatile @Nullable SyslogMessageEncoder encoder;

	private volatile @Nullable AbstractClientConnectionFactory connectionFactory;

	private volatile @Nullable UnicastSendingMessageHandler udpAdapter;

	private volatile @Nullable Integer facility;

	private volatile @Nullable Integer severity;

	private volatile @Nullable String appName;

	private volatile @Nullable String beanName;

	private volatile @Nullable ApplicationEventPublisher applicationEventPublisher;

	/**
	 * Create a factory that builds a {@link UdpSyslogSendingMessageHandler} or
	 * {@link TcpSyslogSendingMessageHandler} according to {@code protocol}.
	 * @param protocol the protocol
	 */
	public SyslogSendingMessageHandlerFactoryBean(Protocol protocol) {
		Assert.notNull(protocol, "'protocol' cannot be null");
		this.protocol = protocol;
	}

	public void setHost(String host) {
		this.host = host;
	}

	public void setPort(int port) {
		this.port = port;
	}

	public void setEncoder(SyslogMessageEncoder encoder) {
		this.encoder = encoder;
	}

	public void setConnectionFactory(AbstractClientConnectionFactory connectionFactory) {
		this.connectionFactory = connectionFactory;
	}

	public void setUdpAdapter(UnicastSendingMessageHandler udpAdapter) {
		this.udpAdapter = udpAdapter;
	}

	public void setFacility(int facility) {
		this.facility = facility;
	}

	public void setSeverity(int severity) {
		this.severity = severity;
	}

	public void setAppName(String appName) {
		this.appName = appName;
	}

	@Override
	public void setBeanName(String name) {
		this.beanName = name;
	}

	@Override
	public void setApplicationEventPublisher(ApplicationEventPublisher applicationEventPublisher) {
		this.applicationEventPublisher = applicationEventPublisher;
	}

	@Override
	public Class<?> getObjectType() {
		return this.handler == null
				? SyslogSendingMessageHandlerSupport.class
				: this.handler.getClass();
	}

	@Override
	protected SyslogSendingMessageHandlerSupport createInstance() {
		SyslogSendingMessageHandlerSupport handlerToUse;
		if (this.protocol == Protocol.tcp) {
			TcpSyslogSendingMessageHandler tcpHandler = new TcpSyslogSendingMessageHandler();
			if (this.connectionFactory != null) {
				Assert.isNull(this.port, "Cannot specify both 'port' and 'connectionFactory'");
				tcpHandler.setConnectionFactory(this.connectionFactory);
			}
			Assert.isNull(this.udpAdapter, "Cannot specify 'udpAdapter' when the protocol is 'tcp'");
			if (this.applicationEventPublisher != null) {
				tcpHandler.setApplicationEventPublisher(this.applicationEventPublisher);
			}
			handlerToUse = tcpHandler;
		}
		else if (this.protocol == Protocol.udp) {
			UdpSyslogSendingMessageHandler udpHandler = new UdpSyslogSendingMessageHandler();
			if (this.udpAdapter != null) {
				udpHandler.setUdpAdapter(this.udpAdapter);
			}
			Assert.isNull(this.connectionFactory, "Cannot specify 'connection-factory' unless the protocol is 'tcp'");
			handlerToUse = udpHandler;
		}
		else {
			throw new IllegalStateException("Unsupported protocol: " + this.protocol);
		}

		BeanFactory beanFactory = getBeanFactory();
		JavaUtils.INSTANCE
				.acceptIfHasText(this.host, handlerToUse::setHost)
				.acceptIfNotNull(this.port, handlerToUse::setPort)
				.acceptIfNotNull(this.encoder, handlerToUse::setEncoder)
				.acceptIfNotNull(this.facility, handlerToUse::setFacility)
				.acceptIfNotNull(this.severity, handlerToUse::setSeverity)
				.acceptIfHasText(this.appName, handlerToUse::setAppName)
				.acceptIfNotNull(this.beanName, handlerToUse::setBeanName)
				.acceptIfNotNull(beanFactory, handlerToUse::setBeanFactory);

		handlerToUse.afterPropertiesSet();
		this.handler = handlerToUse;
		return handlerToUse;
	}

}
