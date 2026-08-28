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

package org.springframework.integration.netty.udp.inbound;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.Map;

import io.netty.buffer.ByteBuf;
import io.netty.channel.socket.DatagramPacket;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.netty.Connection;
import reactor.netty.udp.UdpServer;

import org.springframework.integration.endpoint.MessageProducerSupport;
import org.springframework.integration.mapping.InboundMessageMapper;
import org.springframework.integration.netty.udp.support.NettyUdpMessageMapper;
import org.springframework.integration.support.management.IntegrationManagedResource;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessagingException;
import org.springframework.util.Assert;

/**
 * A {@link MessageProducerSupport} that receives UDP datagrams through a Reactor Netty
 * {@link UdpServer}.
 * <p>
 * The adapter owns the bound {@link Connection} and must not dispose application-supplied
 * {@link reactor.netty.resources.LoopResources}. Received Netty buffers are copied into a
 * {@code byte[]} payload before the original packet is released by Reactor Netty.
 * Downstream dispatch is scheduled off the Netty event-loop thread.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
@IntegrationManagedResource
public class NettyUdpMessageProducer extends MessageProducerSupport {

	private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

	private final UdpServer udpServer;

	private Duration bindTimeout = DEFAULT_TIMEOUT;

	private Duration shutdownTimeout = DEFAULT_TIMEOUT;

	private boolean lookupHost;

	@SuppressWarnings("NullAway.Init")
	private InboundMessageMapper<byte[]> messageMapper;

	private volatile @Nullable Connection connection;

	private volatile int boundPort;

	/**
	 * Create a producer that binds the provided {@link UdpServer}.
	 * @param udpServer the server configuration; must not be {@code null}.
	 */
	public NettyUdpMessageProducer(UdpServer udpServer) {
		Assert.notNull(udpServer, "'udpServer' must not be null");
		this.udpServer = udpServer;
	}

	/**
	 * Create a producer that binds to the given port on all local addresses.
	 * @param port the port; use {@code 0} to let the operating system choose.
	 */
	public NettyUdpMessageProducer(int port) {
		this(UdpServer.create().port(port));
	}

	/**
	 * Create a producer that binds to the given host and port.
	 * @param host the bind host.
	 * @param port the port; use {@code 0} to let the operating system choose.
	 */
	public NettyUdpMessageProducer(String host, int port) {
		this(UdpServer.create().host(host).port(port));
	}

	/**
	 * Set the inbound mapper used to convert datagram bytes into a message.
	 * @param messageMapper the mapper; must not be {@code null}.
	 */
	public void setMessageMapper(InboundMessageMapper<byte[]> messageMapper) {
		Assert.notNull(messageMapper, "'messageMapper' must not be null");
		this.messageMapper = messageMapper;
	}

	/**
	 * Whether to perform reverse DNS lookup for the sender host name.
	 * Default {@code false}.
	 * @param lookupHost true to resolve host names.
	 */
	public void setLookupHost(boolean lookupHost) {
		this.lookupHost = lookupHost;
	}

	/**
	 * Set how long to wait for the UDP server to bind.
	 * @param bindTimeout the bind timeout; must not be {@code null}.
	 */
	public void setBindTimeout(Duration bindTimeout) {
		Assert.notNull(bindTimeout, "'bindTimeout' must not be null");
		this.bindTimeout = bindTimeout;
	}

	/**
	 * Set how long to wait for the bound connection to shut down.
	 * @param shutdownTimeout the shutdown timeout; must not be {@code null}.
	 */
	public void setShutdownTimeout(Duration shutdownTimeout) {
		Assert.notNull(shutdownTimeout, "'shutdownTimeout' must not be null");
		this.shutdownTimeout = shutdownTimeout;
	}

	/**
	 * Return the actual bound port after the adapter has started.
	 * @return the bound port, or {@code 0} if the adapter is not listening.
	 */
	public int getBoundPort() {
		return this.boundPort;
	}

	@Override
	public String getComponentType() {
		return "netty:udp-inbound-channel-adapter";
	}

	@Override
	protected void onInit() {
		super.onInit();
		if (this.messageMapper == null) {
			NettyUdpMessageMapper defaultMapper = new NettyUdpMessageMapper();
			defaultMapper.setLookupHost(this.lookupHost);
			defaultMapper.setBeanFactory(getBeanFactory());
			this.messageMapper = defaultMapper;
		}
	}

	@Override
	protected void doStart() {
		UdpServer serverToBind =
				this.udpServer.handle((inbound, outbound) -> {
					Flux<Message<?>> messages =
							inbound.receiveObject()
									.concatMap(this::convertInbound)
									.publishOn(Schedulers.boundedElastic());
					subscribeToPublisher(messages);
					return Mono.never();
				});
		Connection bound = serverToBind.bindNow(this.bindTimeout);
		this.connection = bound;
		this.boundPort = resolveBoundPort(bound);
		bound.onDispose()
				.doOnTerminate(this::clearConnectionIfCurrent)
				.subscribe();
	}

	@Override
	protected void doStop() {
		super.doStop();
		Connection bound = this.connection;
		this.connection = null;
		this.boundPort = 0;
		if (bound != null) {
			bound.disposeNow(this.shutdownTimeout);
		}
	}

	private Mono<Message<?>> convertInbound(Object inbound) {
		if (!(inbound instanceof DatagramPacket packet)) {
			return Mono.empty();
		}
		try {
			Message<?> message = convertPacket(packet);
			return message != null ? Mono.just(message) : Mono.empty();
		}
		catch (Exception ex) {
			MessagingException messagingException = (ex instanceof MessagingException exception)
					? exception
					: new MessagingException("Failed to map UDP datagram", ex);
			if (!sendErrorMessageIfNecessary(null, messagingException)) {
				logger.error(ex, "Failed to map UDP datagram");
			}
			return Mono.empty();
		}
	}

	private @Nullable Message<?> convertPacket(DatagramPacket packet) {
		ByteBuf content = packet.content();
		byte[] payload = new byte[content.readableBytes()];
		content.getBytes(content.readerIndex(), payload);
		Map<String, Object> headers = createHeaders(packet);
		return this.messageMapper.toMessage(payload, headers);
	}

	private Map<String, Object> createHeaders(DatagramPacket packet) {
		SocketAddress sender = packet.sender();
		SocketAddress recipient = packet.recipient();
		if (recipient == null) {
			Connection bound = this.connection;
			if (bound != null) {
				recipient = bound.channel().localAddress();
			}
		}
		if (this.messageMapper instanceof NettyUdpMessageMapper nettyUdpMessageMapper) {
			return nettyUdpMessageMapper.createIpHeaders(sender, recipient);
		}
		NettyUdpMessageMapper headerMapper = new NettyUdpMessageMapper();
		headerMapper.setLookupHost(this.lookupHost);
		return headerMapper.createIpHeaders(sender, recipient);
	}

	private int resolveBoundPort(Connection bound) {
		SocketAddress localAddress = bound.channel().localAddress();
		if (localAddress instanceof InetSocketAddress inetSocketAddress) {
			return inetSocketAddress.getPort();
		}
		return 0;
	}

	private void clearConnectionIfCurrent() {
		this.connection = null;
		this.boundPort = 0;
	}

}
