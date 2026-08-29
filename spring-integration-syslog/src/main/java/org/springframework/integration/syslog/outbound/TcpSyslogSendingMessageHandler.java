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

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ApplicationEventPublisherAware;
import org.springframework.integration.ip.tcp.connection.AbstractClientConnectionFactory;
import org.springframework.integration.ip.tcp.connection.TcpNetClientConnectionFactory;
import org.springframework.integration.ip.tcp.outbound.TcpSendingMessageHandler;
import org.springframework.integration.ip.tcp.serializer.ByteArrayLfSerializer;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * TCP syslog outbound channel adapter. Encodes the message and sends it via a
 * {@link TcpSendingMessageHandler} backed by a client connection factory.
 * <p>
 * The default factory uses {@link ByteArrayLfSerializer}, matching the inbound
 * TCP syslog adapter. For RFC 5424 octet-counting, inject a client factory
 * configured with {@link RFC6587SyslogSerializer}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see SyslogSendingMessageHandlerSupport
 * @see RFC6587SyslogSerializer
 */
public class TcpSyslogSendingMessageHandler extends SyslogSendingMessageHandlerSupport
		implements ApplicationEventPublisherAware {

	private @Nullable AbstractClientConnectionFactory connectionFactory;

	private boolean connectionFactorySet;

	private @Nullable ApplicationEventPublisher applicationEventPublisher;

	/**
	 * Create an adapter that requires {@link #setHost(String)} or
	 * {@link #setConnectionFactory(AbstractClientConnectionFactory)} before initialization.
	 */
	public TcpSyslogSendingMessageHandler() {
	}

	/**
	 * Create an adapter that sends to {@code host} on port {@value #DEFAULT_PORT}.
	 * @param host the destination host
	 */
	public TcpSyslogSendingMessageHandler(String host) {
		this(host, DEFAULT_PORT);
	}

	/**
	 * Create an adapter that sends to {@code host:port}.
	 * @param host the destination host
	 * @param port the destination port
	 */
	public TcpSyslogSendingMessageHandler(String host, int port) {
		super(host, port);
	}

	/**
	 * Provide an existing TCP <em>client</em> connection factory. The factory's
	 * serializer determines TCP framing (LF by default, or RFC 6587 octet counting).
	 * @param connectionFactory the client connection factory
	 */
	public void setConnectionFactory(AbstractClientConnectionFactory connectionFactory) {
		Assert.notNull(connectionFactory, "'connectionFactory' must not be null");
		this.connectionFactory = connectionFactory;
		this.connectionFactorySet = true;
	}

	@Override
	public void setApplicationEventPublisher(ApplicationEventPublisher applicationEventPublisher) {
		this.applicationEventPublisher = applicationEventPublisher;
	}

	@Override
	public String getComponentType() {
		return "syslog:outbound-channel-adapter(tcp)";
	}

	@Override
	protected void onInit() {
		super.onInit();
		AbstractClientConnectionFactory factory = this.connectionFactory;
		if (factory == null) {
			String host = getHost();
			Assert.state(StringUtils.hasText(host), "'host' is required when no connectionFactory is provided");
			factory = createDefaultConnectionFactory(host);
			this.connectionFactory = factory;
		}
		TcpSendingMessageHandler handler = new TcpSendingMessageHandler();
		handler.setConnectionFactory(factory);
		BeanFactory beanFactory = getBeanFactory();
		if (beanFactory != null) {
			handler.setBeanFactory(beanFactory);
			handler.afterPropertiesSet();
		}
		setDelegate(handler);
	}

	private AbstractClientConnectionFactory createDefaultConnectionFactory(String host) {
		TcpNetClientConnectionFactory factory = new TcpNetClientConnectionFactory(host, getPort());
		factory.setSerializer(ByteArrayLfSerializer.INSTANCE);
		ApplicationEventPublisher publisher = this.applicationEventPublisher;
		factory.setApplicationEventPublisher(publisher != null ? publisher : (event) -> {
		});
		BeanFactory beanFactory = getBeanFactory();
		if (beanFactory != null) {
			factory.setBeanFactory(beanFactory);
			factory.afterPropertiesSet();
		}
		return factory;
	}

	protected boolean isConnectionFactorySet() {
		return this.connectionFactorySet;
	}

	protected @Nullable AbstractClientConnectionFactory getConnectionFactory() {
		return this.connectionFactory;
	}

}
