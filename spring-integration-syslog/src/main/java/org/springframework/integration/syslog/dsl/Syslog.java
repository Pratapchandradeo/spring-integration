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

package org.springframework.integration.syslog.dsl;

import org.springframework.integration.syslog.outbound.SyslogSendingMessageHandlerSupport;

/**
 * The factory for Spring Integration Syslog components.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public final class Syslog {

	/**
	 * Create a UDP syslog outbound adapter that sends to {@code host} on port
	 * {@value SyslogSendingMessageHandlerSupport#DEFAULT_PORT}.
	 * @param host the destination host
	 * @return the spec
	 */
	public static SyslogOutboundChannelAdapterSpec outboundAdapter(String host) {
		return outboundAdapter(host, SyslogSendingMessageHandlerSupport.DEFAULT_PORT);
	}

	/**
	 * Create a UDP syslog outbound adapter that sends to {@code host:port}.
	 * Switch to TCP with {@link SyslogOutboundChannelAdapterSpec#protocol}.
	 * @param host the destination host
	 * @param port the destination port
	 * @return the spec
	 */
	public static SyslogOutboundChannelAdapterSpec outboundAdapter(String host, int port) {
		return new SyslogOutboundChannelAdapterSpec(host, port);
	}

	private Syslog() {
	}

}
