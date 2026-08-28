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

package org.springframework.integration.netty.dsl;

import java.time.Duration;

import reactor.netty.udp.UdpClient;

import org.springframework.integration.dsl.ReactiveMessageHandlerSpec;
import org.springframework.integration.mapping.OutboundMessageMapper;
import org.springframework.integration.netty.udp.outbound.NettyUdpMessageHandler;

/**
 * The {@link ReactiveMessageHandlerSpec} for a {@link NettyUdpMessageHandler}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class NettyUdpMessageHandlerSpec
		extends ReactiveMessageHandlerSpec<NettyUdpMessageHandlerSpec, NettyUdpMessageHandler> {

	protected NettyUdpMessageHandlerSpec(UdpClient udpClient) {
		super(new NettyUdpMessageHandler(udpClient));
	}

	protected NettyUdpMessageHandlerSpec(String host, int port) {
		super(new NettyUdpMessageHandler(host, port));
	}

	/**
	 * Provide an {@link OutboundMessageMapper} to convert a request message into datagram bytes.
	 * @param messageMapper the mapper to use.
	 * @return the spec.
	 */
	public NettyUdpMessageHandlerSpec messageMapper(OutboundMessageMapper<byte[]> messageMapper) {
		this.reactiveMessageHandler.setMessageMapper(messageMapper);
		return this;
	}

	/**
	 * Set how long to wait for the UDP client to connect.
	 * @param connectTimeout the connect timeout.
	 * @return the spec.
	 */
	public NettyUdpMessageHandlerSpec connectTimeout(Duration connectTimeout) {
		this.reactiveMessageHandler.setConnectTimeout(connectTimeout);
		return this;
	}

	/**
	 * Set how long to wait for the connected channel to shut down.
	 * @param shutdownTimeout the shutdown timeout.
	 * @return the spec.
	 */
	public NettyUdpMessageHandlerSpec shutdownTimeout(Duration shutdownTimeout) {
		this.reactiveMessageHandler.setShutdownTimeout(shutdownTimeout);
		return this;
	}

}
