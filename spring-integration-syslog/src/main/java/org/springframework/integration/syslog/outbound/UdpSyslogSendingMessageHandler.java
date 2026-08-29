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
import org.springframework.integration.context.IntegrationContextUtils;
import org.springframework.integration.ip.udp.outbound.UnicastSendingMessageHandler;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * UDP syslog outbound channel adapter. Encodes the message and sends it as a
 * UDP datagram via a {@link UnicastSendingMessageHandler}.
 * <p>
 * Does not enable the SI-UDP {@code check-length} or {@code acknowledge}
 * options; those are not part of syslog.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see SyslogSendingMessageHandlerSupport
 */
public class UdpSyslogSendingMessageHandler extends SyslogSendingMessageHandlerSupport {

	private @Nullable UnicastSendingMessageHandler udpAdapter;

	private boolean udpAdapterSet;

	/**
	 * Create an adapter that requires {@link #setHost(String)} or
	 * {@link #setUdpAdapter(UnicastSendingMessageHandler)} before initialization.
	 */
	public UdpSyslogSendingMessageHandler() {
	}

	/**
	 * Create an adapter that sends to {@code host} on port {@value #DEFAULT_PORT}.
	 * @param host the destination host
	 */
	public UdpSyslogSendingMessageHandler(String host) {
		this(host, DEFAULT_PORT);
	}

	/**
	 * Create an adapter that sends to {@code host:port}.
	 * @param host the destination host
	 * @param port the destination port
	 */
	public UdpSyslogSendingMessageHandler(String host, int port) {
		super(host, port);
	}

	/**
	 * Provide an existing UDP sender. The adapter will not own its lifecycle
	 * initialization ({@code afterPropertiesSet()}) if this is set.
	 * {@code check-length} and {@code acknowledge} should be left off.
	 * @param udpAdapter the UDP sender
	 */
	public void setUdpAdapter(UnicastSendingMessageHandler udpAdapter) {
		Assert.notNull(udpAdapter, "'udpAdapter' must not be null");
		this.udpAdapter = udpAdapter;
		this.udpAdapterSet = true;
	}

	@Override
	public String getComponentType() {
		return "syslog:outbound-channel-adapter(udp)";
	}

	@Override
	protected void onInit() {
		super.onInit();
		UnicastSendingMessageHandler adapter = this.udpAdapter;
		if (adapter == null) {
			String host = getHost();
			Assert.state(StringUtils.hasText(host), "'host' is required when no udpAdapter is provided");
			adapter = new UnicastSendingMessageHandler(host, getPort());
			BeanFactory beanFactory = getBeanFactory();
			if (beanFactory != null) {
				adapter.setBeanFactory(beanFactory);
				if (beanFactory.containsBean(IntegrationContextUtils.INTEGRATION_EVALUATION_CONTEXT_BEAN_NAME)) {
					adapter.afterPropertiesSet();
				}
			}
			this.udpAdapter = adapter;
		}
		setDelegate(adapter);
	}

	protected boolean isUdpAdapterSet() {
		return this.udpAdapterSet;
	}

	protected @Nullable UnicastSendingMessageHandler getUdpAdapter() {
		return this.udpAdapter;
	}

}
