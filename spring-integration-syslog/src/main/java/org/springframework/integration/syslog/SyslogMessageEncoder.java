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

package org.springframework.integration.syslog;

import org.springframework.messaging.Message;

/**
 * Encodes a Spring Integration {@link Message} to a syslog datagram or stream
 * payload (RFC 3164 or RFC 5424).
 * <p>
 * This is the outbound counterpart of {@link MessageConverter}. Implementations
 * must not mutate the inbound message; they return a new message whose payload
 * is the encoded {@code byte[]}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see DefaultSyslogMessageEncoder
 * @see RFC5424SyslogMessageEncoder
 * @see MessageConverter
 */
@FunctionalInterface
public interface SyslogMessageEncoder {

	/**
	 * Encode the given message to a syslog payload.
	 * @param message the message to encode
	 * @return a message whose payload is the encoded syslog {@code byte[]}
	 */
	Message<byte[]> toSyslog(Message<?> message);

}
