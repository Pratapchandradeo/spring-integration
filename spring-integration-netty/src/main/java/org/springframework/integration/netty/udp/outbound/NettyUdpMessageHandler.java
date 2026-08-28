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

package org.springframework.integration.netty.udp.outbound;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.udp.UdpClient;

import org.springframework.integration.handler.AbstractReactiveMessageHandler;
import org.springframework.integration.mapping.OutboundMessageMapper;
import org.springframework.integration.netty.udp.support.NettyUdpMessageMapper;
import org.springframework.integration.support.management.ManageableLifecycle;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * A reactive UDP outbound adapter backed by a Reactor Netty {@link UdpClient}.
 * <p>
 * One connected UDP channel is created when the handler starts and is reused for
 * subsequent sends. The handler owns that {@link Connection} and must not dispose
 * application-supplied {@link reactor.netty.resources.LoopResources}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class NettyUdpMessageHandler extends AbstractReactiveMessageHandler implements ManageableLifecycle {

	private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

	private final UdpClient udpClient;

	private final AtomicBoolean running = new AtomicBoolean();

	private Duration connectTimeout = DEFAULT_TIMEOUT;

	private Duration shutdownTimeout = DEFAULT_TIMEOUT;

	@SuppressWarnings("NullAway.Init")
	private OutboundMessageMapper<byte[]> messageMapper;

	private volatile boolean initialized;

	private volatile @Nullable Connection connection;

	/**
	 * Create a handler that connects the provided {@link UdpClient}.
	 * @param udpClient the client configuration; must not be {@code null}.
	 */
	public NettyUdpMessageHandler(UdpClient udpClient) {
		Assert.notNull(udpClient, "'udpClient' must not be null");
		this.udpClient = udpClient;
	}

	/**
	 * Create a handler that connects to the given host and port.
	 * @param host the remote host.
	 * @param port the remote port.
	 */
	public NettyUdpMessageHandler(String host, int port) {
		this(UdpClient.create().host(host).port(port));
	}

	/**
	 * Set the outbound mapper used to convert a request message into datagram bytes.
	 * @param messageMapper the mapper; must not be {@code null}.
	 */
	public void setMessageMapper(OutboundMessageMapper<byte[]> messageMapper) {
		Assert.notNull(messageMapper, "'messageMapper' must not be null");
		this.messageMapper = messageMapper;
	}

	/**
	 * Set how long to wait for the UDP client to connect.
	 * @param connectTimeout the connect timeout; must not be {@code null}.
	 */
	public void setConnectTimeout(Duration connectTimeout) {
		Assert.notNull(connectTimeout, "'connectTimeout' must not be null");
		this.connectTimeout = connectTimeout;
	}

	/**
	 * Set how long to wait for the connected channel to shut down.
	 * @param shutdownTimeout the shutdown timeout; must not be {@code null}.
	 */
	public void setShutdownTimeout(Duration shutdownTimeout) {
		Assert.notNull(shutdownTimeout, "'shutdownTimeout' must not be null");
		this.shutdownTimeout = shutdownTimeout;
	}

	@Override
	public String getComponentType() {
		return "netty:udp-outbound-channel-adapter";
	}

	@Override
	protected void onInit() {
		super.onInit();
		if (this.messageMapper == null) {
			NettyUdpMessageMapper defaultMapper = new NettyUdpMessageMapper();
			defaultMapper.setBeanFactory(getBeanFactory());
			this.messageMapper = defaultMapper;
		}
		this.initialized = true;
	}

	@Override
	public void start() {
		if (this.running.compareAndSet(false, true)) {
			try {
				this.connection = this.udpClient.connectNow(this.connectTimeout);
			}
			catch (RuntimeException ex) {
				this.running.set(false);
				throw ex;
			}
		}
	}

	@Override
	public void stop() {
		if (this.running.compareAndSet(true, false)) {
			Connection connected = this.connection;
			this.connection = null;
			if (connected != null) {
				connected.disposeNow(this.shutdownTimeout);
			}
		}
	}

	@Override
	public boolean isRunning() {
		return this.running.get();
	}

	@Override
	public void destroy() {
		this.initialized = false;
		stop();
		super.destroy();
	}

	@Override
	protected Mono<Void> handleMessageInternal(Message<?> message) {
		if (!this.initialized) {
			return Mono.error(new IllegalStateException("The Netty UDP outbound adapter is not initialized"));
		}
		if (!this.running.get()) {
			return Mono.error(new IllegalStateException("The Netty UDP outbound adapter is stopped"));
		}
		Connection connected = this.connection;
		if (connected == null) {
			return Mono.error(new IllegalStateException("The Netty UDP client is not connected"));
		}
		byte[] payload = this.messageMapper.fromMessage(message);
		if (payload == null) {
			return Mono.error(new IllegalStateException("The outbound mapper returned null"));
		}
		return connected.outbound()
				.sendByteArray(Mono.just(payload))
				.then();
	}

}
