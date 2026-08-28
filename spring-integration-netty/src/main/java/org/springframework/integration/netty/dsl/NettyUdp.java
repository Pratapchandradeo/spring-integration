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

import reactor.netty.udp.UdpClient;
import reactor.netty.udp.UdpServer;

/**
 * Factory class for Reactor Netty UDP components.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public final class NettyUdp {

	/**
	 * Create an inbound adapter specification for the provided {@link UdpServer}.
	 * @param udpServer the server configuration.
	 * @return the spec.
	 */
	public static NettyUdpMessageProducerSpec inboundAdapter(UdpServer udpServer) {
		return new NettyUdpMessageProducerSpec(udpServer);
	}

	/**
	 * Create an inbound adapter specification that binds to the given host and port.
	 * @param host the bind host.
	 * @param port the bind port; use {@code 0} to let the operating system choose.
	 * @return the spec.
	 */
	public static NettyUdpMessageProducerSpec inboundAdapter(String host, int port) {
		return new NettyUdpMessageProducerSpec(host, port);
	}

	/**
	 * Create an inbound adapter specification that binds to the given port.
	 * @param port the bind port; use {@code 0} to let the operating system choose.
	 * @return the spec.
	 */
	public static NettyUdpMessageProducerSpec inboundAdapter(int port) {
		return new NettyUdpMessageProducerSpec(port);
	}

	/**
	 * Create an outbound adapter specification for the provided {@link UdpClient}.
	 * @param udpClient the client configuration.
	 * @return the spec.
	 */
	public static NettyUdpMessageHandlerSpec outboundAdapter(UdpClient udpClient) {
		return new NettyUdpMessageHandlerSpec(udpClient);
	}

	/**
	 * Create an outbound adapter specification that connects to the given host and port.
	 * @param host the remote host.
	 * @param port the remote port.
	 * @return the spec.
	 */
	public static NettyUdpMessageHandlerSpec outboundAdapter(String host, int port) {
		return new NettyUdpMessageHandlerSpec(host, port);
	}

	private NettyUdp() {
	}

}
