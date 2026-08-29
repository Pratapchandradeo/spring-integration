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

import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import org.jspecify.annotations.Nullable;

import org.springframework.context.Lifecycle;
import org.springframework.integration.handler.AbstractMessageHandler;
import org.springframework.integration.support.management.ManageableLifecycle;
import org.springframework.integration.syslog.DefaultSyslogMessageEncoder;
import org.springframework.integration.syslog.SyslogMessageEncoder;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandler;
import org.springframework.util.Assert;

/**
 * Base {@link MessageHandler} for syslog outbound channel adapters.
 * Encodes the inbound message with a {@link SyslogMessageEncoder} and
 * delegates the send to a UDP or TCP {@link MessageHandler}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see UdpSyslogSendingMessageHandler
 * @see TcpSyslogSendingMessageHandler
 */
public abstract class SyslogSendingMessageHandlerSupport extends AbstractMessageHandler
		implements ManageableLifecycle {

	/**
	 * The default syslog destination port (UDP well-known port).
	 */
	public static final int DEFAULT_PORT = 514;

	private final Lock lifecycleMonitor = new ReentrantLock();

	private SyslogMessageEncoder encoder = new DefaultSyslogMessageEncoder();

	private @Nullable String host;

	private int port = DEFAULT_PORT;

	private @Nullable MessageHandler delegate;

	private volatile boolean running;

	protected SyslogSendingMessageHandlerSupport() {
	}

	/**
	 * Create an adapter that sends to {@code host:port}.
	 * @param host the destination host
	 * @param port the destination port
	 */
	protected SyslogSendingMessageHandlerSupport(String host, int port) {
		Assert.hasText(host, "'host' must not be empty");
		Assert.isTrue(port > 0 && port <= 65535, "'port' must be in the range 1-65535");
		this.host = host;
		this.port = port;
	}

	/**
	 * Set the encoder used to format the syslog payload. Defaults to
	 * {@link DefaultSyslogMessageEncoder} (RFC 3164).
	 * @param encoder the encoder
	 */
	public void setEncoder(SyslogMessageEncoder encoder) {
		Assert.notNull(encoder, "'encoder' must not be null");
		this.encoder = encoder;
	}

	/**
	 * Set the destination host (the syslog collector). Required unless a
	 * transport-specific sender is injected on the subclass.
	 * @param host the destination host
	 */
	public void setHost(@Nullable String host) {
		this.host = host;
	}

	/**
	 * Set the destination port. Default is {@value #DEFAULT_PORT}.
	 * @param port the destination port
	 */
	public void setPort(int port) {
		Assert.isTrue(port > 0 && port <= 65535, "'port' must be in the range 1-65535");
		this.port = port;
	}

	/**
	 * Set the default facility on the encoder when it is a
	 * {@link DefaultSyslogMessageEncoder}.
	 * @param facility the facility (0-23)
	 */
	public void setFacility(int facility) {
		defaultEncoder("facility").setFacility(facility);
	}

	/**
	 * Set the default severity on the encoder when it is a
	 * {@link DefaultSyslogMessageEncoder}.
	 * @param severity the severity (0-7)
	 */
	public void setSeverity(int severity) {
		defaultEncoder("severity").setSeverity(severity);
	}

	/**
	 * Set the default syslog HOST / APP-NAME on the encoder when it is a
	 * {@link DefaultSyslogMessageEncoder}.
	 * @param appName the application name
	 */
	public void setAppName(String appName) {
		defaultEncoder("appName").setAppName(appName);
	}

	protected SyslogMessageEncoder getEncoder() {
		return this.encoder;
	}

	protected @Nullable String getHost() {
		return this.host;
	}

	protected int getPort() {
		return this.port;
	}

	protected void setDelegate(MessageHandler delegate) {
		Assert.notNull(delegate, "'delegate' must not be null");
		this.delegate = delegate;
	}

	protected @Nullable MessageHandler getDelegate() {
		return this.delegate;
	}

	@Override
	protected void handleMessageInternal(Message<?> message) {
		MessageHandler delegateToUse = this.delegate;
		Assert.state(delegateToUse != null, "The outbound adapter has not been initialized");
		delegateToUse.handleMessage(this.encoder.toSyslog(message));
	}

	@Override
	public void start() {
		this.lifecycleMonitor.lock();
		try {
			if (!this.running) {
				if (this.delegate instanceof Lifecycle lifecycle) {
					lifecycle.start();
				}
				this.running = true;
			}
		}
		finally {
			this.lifecycleMonitor.unlock();
		}
	}

	@Override
	public void stop() {
		this.lifecycleMonitor.lock();
		try {
			if (this.running) {
				if (this.delegate instanceof Lifecycle lifecycle) {
					lifecycle.stop();
				}
				this.running = false;
			}
		}
		finally {
			this.lifecycleMonitor.unlock();
		}
	}

	@Override
	public boolean isRunning() {
		return this.running;
	}

	private DefaultSyslogMessageEncoder defaultEncoder(String property) {
		Assert.state(this.encoder instanceof DefaultSyslogMessageEncoder,
				() -> "Cannot set '" + property + "' when a custom encoder is configured");
		return (DefaultSyslogMessageEncoder) this.encoder;
	}

}
