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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

import org.springframework.integration.ip.tcp.serializer.AbstractByteArraySerializer;
import org.springframework.integration.ip.tcp.serializer.SoftEndOfStreamException;
import org.springframework.integration.syslog.inbound.RFC6587SyslogDeserializer;
import org.springframework.util.Assert;

/**
 * RFC 6587 octet-counting {@link org.springframework.core.serializer.Serializer}
 * for syslog over TCP.
 * <p>
 * Each frame is {@code MSG-LEN SP SYSLOG-MSG} where {@code MSG-LEN} is the
 * ASCII decimal length of {@code SYSLOG-MSG} only. This is the inverse of the
 * octet-counting path in {@link RFC6587SyslogDeserializer} and is
 * <em>not</em> a binary length header
 * ({@link org.springframework.integration.ip.tcp.serializer.ByteArrayLengthHeaderSerializer}).
 * <p>
 * The default {@link #getMaxMessageSize() maxMessageSize} is
 * {@link AbstractByteArraySerializer#DEFAULT_MAX_MESSAGE_SIZE} (2048), matching
 * {@link RFC6587SyslogDeserializer}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see RFC6587SyslogDeserializer
 */
public class RFC6587SyslogSerializer extends AbstractByteArraySerializer {

	@Override
	public void serialize(byte[] object, OutputStream outputStream) throws IOException {
		Assert.notNull(object, "'object' must not be null");
		if (object.length == 0) {
			throw new IOException("Cannot serialize an empty syslog message");
		}
		int maxMessageSize = getMaxMessageSize();
		if (object.length > maxMessageSize) {
			throw new IOException("Message length (" + object.length + ") exceeds maxMessageSize ("
					+ maxMessageSize + ")");
		}
		outputStream.write(Integer.toString(object.length).getBytes(StandardCharsets.US_ASCII));
		outputStream.write(' ');
		outputStream.write(object);
	}

	/**
	 * Read one octet-counted frame and return the {@code SYSLOG-MSG} bytes
	 * (the length prefix and SP are not included).
	 * @param inputStream the stream to read
	 * @return the syslog message bytes
	 * @throws IOException if the frame is invalid, truncated, or too large
	 */
	@Override
	public byte[] deserialize(InputStream inputStream) throws IOException {
		int first = inputStream.read();
		if (first < 0) {
			throw new SoftEndOfStreamException("Stream closed between payloads");
		}
		if (!isDigit(first)) {
			throw new IOException("Expected a length digit, got 0x" + Integer.toHexString(first));
		}
		int length = first - '0';
		int next = inputStream.read();
		while (isDigit(next)) {
			length = length * 10 + (next - '0');
			if (length > getMaxMessageSize()) {
				throw new IOException("Frame length (" + length + ") exceeds maxMessageSize ("
						+ getMaxMessageSize() + ")");
			}
			next = inputStream.read();
		}
		if (next != ' ') {
			throw new IOException("Expected SP after octet count");
		}
		if (length <= 0) {
			throw new IOException("Expected length > 0");
		}
		if (length > getMaxMessageSize()) {
			throw new IOException("Frame length (" + length + ") exceeds maxMessageSize ("
					+ getMaxMessageSize() + ")");
		}
		byte[] message = new byte[length];
		int offset = 0;
		while (offset < length) {
			int read = inputStream.read(message, offset, length - offset);
			if (read < 0) {
				throw new IOException("Stream closed after " + offset + " of " + length);
			}
			offset += read;
		}
		return message;
	}

	private boolean isDigit(int ch) {
		return ch >= '0' && ch <= '9';
	}

}
