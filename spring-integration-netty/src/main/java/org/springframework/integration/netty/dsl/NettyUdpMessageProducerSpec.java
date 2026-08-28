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

import reactor.netty.udp.UdpServer;

import org.springframework.integration.dsl.MessageProducerSpec;
import org.springframework.integration.mapping.InboundMessageMapper;
import org.springframework.integration.netty.udp.inbound.NettyUdpMessageProducer;

/**
 * The {@link MessageProducerSpec} for a {@link NettyUdpMessageProducer}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class NettyUdpMessageProducerSpec
		extends MessageProducerSpec<NettyUdpMessageProducerSpec, NettyUdpMessageProducer> {

	protected NettyUdpMessageProducerSpec(UdpServer udpServer) {
		super(new NettyUdpMessageProducer(udpServer));
	}

	protected NettyUdpMessageProducerSpec(String host, int port) {
		super(new NettyUdpMessageProducer(host, port));
	}

	protected NettyUdpMessageProducerSpec(int port) {
		super(new NettyUdpMessageProducer(port));
	}

	/**
	 * Provide an {@link InboundMessageMapper} to convert received datagram bytes.
	 * @param messageMapper the mapper to use.
	 * @return the spec.
	 */
	public NettyUdpMessageProducerSpec messageMapper(InboundMessageMapper<byte[]> messageMapper) {
		this.target.setMessageMapper(messageMapper);
		return this;
	}

	/**
	 * Whether to perform reverse DNS lookup for the sender host name.
	 * @param lookupHost true to resolve host names.
	 * @return the spec.
	 */
	public NettyUdpMessageProducerSpec lookupHost(boolean lookupHost) {
		this.target.setLookupHost(lookupHost);
		return this;
	}

	/**
	 * Set how long to wait for the UDP server to bind.
	 * @param bindTimeout the bind timeout.
	 * @return the spec.
	 */
	public NettyUdpMessageProducerSpec bindTimeout(Duration bindTimeout) {
		this.target.setBindTimeout(bindTimeout);
		return this;
	}

	/**
	 * Set how long to wait for the bound connection to shut down.
	 * @param shutdownTimeout the shutdown timeout.
	 * @return the spec.
	 */
	public NettyUdpMessageProducerSpec shutdownTimeout(Duration shutdownTimeout) {
		this.target.setShutdownTimeout(shutdownTimeout);
		return this;
	}

}
