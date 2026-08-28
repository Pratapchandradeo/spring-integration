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

package org.springframework.integration.netty.udp.support;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.integration.ip.IpHeaders;
import org.springframework.integration.mapping.InboundMessageMapper;
import org.springframework.integration.mapping.OutboundMessageMapper;
import org.springframework.integration.support.DefaultMessageBuilderFactory;
import org.springframework.integration.support.MessageBuilderFactory;
import org.springframework.integration.support.utils.IntegrationUtils;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * Maps between Spring Integration messages and plain UDP datagram payloads.
 * <p>
 * Inbound messages have a {@code byte[]} payload and the standard {@link IpHeaders}
 * populated from the datagram sender and recipient. Reverse DNS lookup is disabled
 * by default, matching the existing IP UDP adapters.
 * <p>
 * Outbound mapping accepts a {@code byte[]} or {@link String} payload. Strings are
 * converted using UTF-8 by default. This mapper does not apply the Spring Integration
 * length-prefix or application-level acknowledgment protocols.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class NettyUdpMessageMapper
		implements InboundMessageMapper<byte[]>, OutboundMessageMapper<byte[]>, BeanFactoryAware {

	private Charset charset = StandardCharsets.UTF_8;

	private boolean lookupHost;

	private volatile MessageBuilderFactory messageBuilderFactory = new DefaultMessageBuilderFactory();

	private volatile boolean messageBuilderFactorySet;

	private @Nullable BeanFactory beanFactory;

	/**
	 * Set the charset used to convert a {@link String} payload to bytes.
	 * @param charset the charset; defaults to UTF-8.
	 */
	public void setCharset(Charset charset) {
		Assert.notNull(charset, "'charset' must not be null");
		this.charset = charset;
	}

	/**
	 * Whether to perform reverse DNS lookup for {@link IpHeaders#HOSTNAME}.
	 * @param lookupHost true to resolve host names; default {@code false}.
	 */
	public void setLookupHost(boolean lookupHost) {
		this.lookupHost = lookupHost;
	}

	/**
	 * Return whether reverse DNS lookup is enabled.
	 * @return true if host names are resolved.
	 */
	public boolean isLookupHost() {
		return this.lookupHost;
	}

	@Override
	public void setBeanFactory(BeanFactory beanFactory) throws BeansException {
		this.beanFactory = beanFactory;
	}

	protected MessageBuilderFactory getMessageBuilderFactory() {
		if (!this.messageBuilderFactorySet) {
			this.messageBuilderFactory = IntegrationUtils.getMessageBuilderFactory(this.beanFactory);
			this.messageBuilderFactorySet = true;
		}
		return this.messageBuilderFactory;
	}

	/**
	 * Build the standard IP headers for a received datagram.
	 * @param sender the packet sender; may be {@code null}.
	 * @param recipient the packet recipient or local bind address; may be {@code null}.
	 * @return a header map that can be passed to {@link #toMessage(byte[], Map)}.
	 */
	public Map<String, Object> createIpHeaders(@Nullable SocketAddress sender, @Nullable SocketAddress recipient) {
		Map<String, Object> headers = new HashMap<>();
		if (sender instanceof InetSocketAddress inetSender) {
			InetAddress address = inetSender.getAddress();
			if (address != null) {
				String hostAddress = address.getHostAddress();
				headers.put(IpHeaders.IP_ADDRESS, hostAddress);
				headers.put(IpHeaders.HOSTNAME, this.lookupHost ? address.getHostName() : hostAddress);
			}
			headers.put(IpHeaders.PORT, inetSender.getPort());
			headers.put(IpHeaders.PACKET_ADDRESS, inetSender);
		}
		else if (sender != null) {
			headers.put(IpHeaders.PACKET_ADDRESS, sender);
		}
		if (recipient instanceof InetSocketAddress inetRecipient) {
			InetAddress localAddress = inetRecipient.getAddress();
			if (localAddress != null) {
				headers.put(IpHeaders.LOCAL_ADDRESS, localAddress);
			}
		}
		return headers;
	}

	@Override
	public @Nullable Message<?> toMessage(byte[] object, @Nullable Map<String, Object> headers) {
		Assert.notNull(object, "'object' must not be null");
		return getMessageBuilderFactory()
				.withPayload(object)
				.copyHeadersIfAbsent(headers)
				.build();
	}

	@Override
	public byte[] fromMessage(Message<?> message) {
		Assert.notNull(message, "'message' must not be null");
		Object payload = message.getPayload();
		if (payload instanceof byte[] bytes) {
			return bytes;
		}
		if (payload instanceof String text) {
			return text.getBytes(this.charset);
		}
		throw new IllegalArgumentException("The Netty UDP mapper expects a byte array or String payload, but received: "
				+ payload.getClass());
	}

}
