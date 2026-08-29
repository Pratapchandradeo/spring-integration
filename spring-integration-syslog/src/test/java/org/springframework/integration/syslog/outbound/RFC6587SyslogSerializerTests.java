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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.integration.ip.tcp.serializer.AbstractByteArraySerializer;
import org.springframework.integration.ip.tcp.serializer.SoftEndOfStreamException;
import org.springframework.integration.syslog.SyslogHeaders;
import org.springframework.integration.syslog.inbound.RFC6587SyslogDeserializer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIOException;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class RFC6587SyslogSerializerTests {

	private static final String SYSLOG_MSG =
			"<14>1 2014-06-20T09:14:07+00:00 loggregator d0602076-b14a-4c55-852a-981e7afeed38 DEA - - Removing instance";

	private final RFC6587SyslogSerializer serializer = new RFC6587SyslogSerializer();

	@Test
	public void serializeWritesAsciiLengthSpaceAndMessage() throws IOException {
		byte[] syslog = SYSLOG_MSG.getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

		this.serializer.serialize(syslog, outputStream);

		String framed = outputStream.toString(StandardCharsets.US_ASCII);
		assertThat(framed).isEqualTo(syslog.length + " " + SYSLOG_MSG);
		assertThat(framed).isEqualTo(syslog.length + " " + new String(syslog, StandardCharsets.UTF_8));
	}

	@Test
	public void serializeThenDeserializeIsIdentity() throws IOException {
		byte[] syslog = SYSLOG_MSG.getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
		this.serializer.serialize(syslog, outputStream);

		byte[] decoded = this.serializer.deserialize(new ByteArrayInputStream(outputStream.toByteArray()));

		assertThat(decoded).isEqualTo(syslog);
	}

	@Test
	public void serializeIsReadableByRfc6587Deserializer() throws IOException {
		byte[] syslog = SYSLOG_MSG.getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
		this.serializer.serialize(syslog, outputStream);

		RFC6587SyslogDeserializer deserializer = new RFC6587SyslogDeserializer();
		Map<String, ?> map = deserializer.deserialize(new ByteArrayInputStream(outputStream.toByteArray()));

		assertThat(map.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		assertThat(map.get(SyslogHeaders.FACILITY)).isEqualTo(1);
		assertThat(map.get(SyslogHeaders.SEVERITY)).isEqualTo(6);
		assertThat(map.get(SyslogHeaders.VERSION)).isEqualTo(1);
		assertThat(map.get(SyslogHeaders.HOST)).isEqualTo("loggregator");
		assertThat(map.get(SyslogHeaders.APP_NAME)).isEqualTo("d0602076-b14a-4c55-852a-981e7afeed38");
		assertThat(map.get(SyslogHeaders.PROCID)).isEqualTo("DEA");
		assertThat(map.get(SyslogHeaders.MESSAGE)).isEqualTo("Removing instance");
	}

	@Test
	public void existingFramedSampleMatchesSerializerOutput() throws IOException {
		byte[] syslog = SYSLOG_MSG.getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
		this.serializer.serialize(syslog, outputStream);

		assertThat(outputStream.toString(StandardCharsets.US_ASCII))
				.isEqualTo("106 " + SYSLOG_MSG);
	}

	@Test
	public void defaultMaxMessageSizeMatchesDeserializer() {
		assertThat(this.serializer.getMaxMessageSize())
				.isEqualTo(AbstractByteArraySerializer.DEFAULT_MAX_MESSAGE_SIZE);
	}

	@Test
	public void serializeRejectsEmptyMessage() {
		assertThatIOException()
				.isThrownBy(() -> this.serializer.serialize(new byte[0], new ByteArrayOutputStream()))
				.withMessageContaining("empty");
	}

	@Test
	public void serializeRejectsMessageLargerThanMax() {
		this.serializer.setMaxMessageSize(10);
		assertThatIOException()
				.isThrownBy(() -> this.serializer.serialize(new byte[11], new ByteArrayOutputStream()))
				.withMessageContaining("exceeds maxMessageSize");
	}

	@Test
	public void deserializeRejectsFrameLargerThanMaxBeforeAllocating() {
		this.serializer.setMaxMessageSize(10);
		byte[] frame = "100 <14>1 x".getBytes(StandardCharsets.US_ASCII);
		assertThatIOException()
				.isThrownBy(() -> this.serializer.deserialize(new ByteArrayInputStream(frame)))
				.withMessageContaining("exceeds maxMessageSize");
	}

	@Test
	public void deserializeEmptyStreamIsSoftEos() {
		assertThatExceptionOfType(SoftEndOfStreamException.class)
				.isThrownBy(() -> this.serializer.deserialize(new ByteArrayInputStream(new byte[0])));
	}

	@Test
	public void deserializeRejectsNonDigitPrefix() {
		assertThatIOException()
				.isThrownBy(() -> this.serializer.deserialize(new ByteArrayInputStream("<14>".getBytes())))
				.withMessageContaining("Expected a length digit");
	}

	@Test
	public void deserializeRejectsTruncatedFrame() throws IOException {
		byte[] syslog = SYSLOG_MSG.getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
		this.serializer.serialize(syslog, outputStream);
		byte[] framed = outputStream.toByteArray();
		byte[] truncated = new byte[framed.length - 10];
		System.arraycopy(framed, 0, truncated, 0, truncated.length);

		assertThatIOException()
				.isThrownBy(() -> this.serializer.deserialize(new ByteArrayInputStream(truncated)))
				.withMessageContaining("Stream closed after");
	}

}
