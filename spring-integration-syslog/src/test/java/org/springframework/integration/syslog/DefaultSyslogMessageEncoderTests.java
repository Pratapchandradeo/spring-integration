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

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.integration.transformer.SyslogToMapTransformer;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class DefaultSyslogMessageEncoderTests {

	private final DefaultSyslogMessageEncoder encoder = new DefaultSyslogMessageEncoder();

	private final SyslogToMapTransformer transformer = new SyslogToMapTransformer();

	@Test
	public void encodeFromHeadersRoundTripsThroughSyslogToMapTransformer() {
		Message<?> message = MessageBuilder.withPayload("TEST SYSLOG MESSAGE")
				.setHeader(SyslogHeaders.FACILITY, 19)
				.setHeader(SyslogHeaders.SEVERITY, 6)
				.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
				.setHeader(SyslogHeaders.HOST, "WEBERN")
				.setHeader(SyslogHeaders.TAG, "TESTING")
				.build();

		Message<byte[]> encoded = this.encoder.toSyslog(message);
		String line = new String(encoded.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<158>Jul 26 22:08:35 WEBERN TESTING TEST SYSLOG MESSAGE");
		assertThat(encoded.getHeaders().get(SyslogHeaders.HOST)).isEqualTo("WEBERN");

		Map<String, ?> parsed = this.transformer.doTransform(encoded);
		assertThat(parsed.get(SyslogToMapTransformer.FACILITY)).isEqualTo(19);
		assertThat(parsed.get(SyslogToMapTransformer.SEVERITY)).isEqualTo(6);
		assertThat(parsed.get(SyslogToMapTransformer.HOST)).isEqualTo("WEBERN");
		assertThat(parsed.get(SyslogToMapTransformer.TAG)).isEqualTo("TESTING");
		assertThat(parsed.get(SyslogToMapTransformer.MESSAGE)).isEqualTo(" TEST SYSLOG MESSAGE");
		assertThat(parsed.containsKey(SyslogToMapTransformer.UNDECODED)).isFalse();
	}

	@Test
	public void encodeFromUnprefixedMapPayload() {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put(SyslogToMapTransformer.FACILITY, 19);
		map.put(SyslogToMapTransformer.SEVERITY, 6);
		map.put(SyslogToMapTransformer.TIMESTAMP, "Jul 26 22:08:35");
		map.put(SyslogToMapTransformer.HOST, "WEBERN");
		map.put(SyslogToMapTransformer.TAG, "TESTING");
		map.put(SyslogToMapTransformer.MESSAGE, "[70729]: TEST SYSLOG MESSAGE");

		Message<byte[]> encoded = this.encoder.toSyslog(MessageBuilder.withPayload(map).build());
		String line = new String(encoded.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<158>Jul 26 22:08:35 WEBERN TESTING[70729]: TEST SYSLOG MESSAGE");

		Map<String, ?> parsed = this.transformer.doTransform(encoded);
		assertThat(parsed.get(SyslogToMapTransformer.FACILITY)).isEqualTo(19);
		assertThat(parsed.get(SyslogToMapTransformer.SEVERITY)).isEqualTo(6);
		assertThat(parsed.get(SyslogToMapTransformer.HOST)).isEqualTo("WEBERN");
		assertThat(parsed.get(SyslogToMapTransformer.TAG)).isEqualTo("TESTING");
		assertThat(parsed.get(SyslogToMapTransformer.MESSAGE)).isEqualTo("[70729]: TEST SYSLOG MESSAGE");
	}

	@Test
	public void headerWinsOverMapPayload() {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put(SyslogToMapTransformer.HOST, "FROM-MAP");
		map.put(SyslogToMapTransformer.MESSAGE, "from-map");

		Message<?> message = MessageBuilder.withPayload(map)
				.setHeader(SyslogHeaders.HOST, "FROM-HEADER")
				.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).contains(" FROM-HEADER ");
		assertThat(line).doesNotContain("FROM-MAP");
	}

	@Test
	public void rawStringPayloadIsPassedThrough() {
		String raw = "<157>Jul 26 22:08:35 WEBERN TESTING[70729]: TEST SYSLOG MESSAGE";
		Message<byte[]> encoded = this.encoder.toSyslog(MessageBuilder.withPayload(raw).build());

		assertThat(new String(encoded.getPayload(), StandardCharsets.UTF_8)).isEqualTo(raw);
	}

	@Test
	public void rawByteArrayPayloadIsPassedThrough() {
		byte[] raw = "<14>Jul 26 22:08:35 host app hello".getBytes(StandardCharsets.UTF_8);
		Message<byte[]> encoded = this.encoder.toSyslog(MessageBuilder.withPayload(raw).build());

		assertThat(encoded.getPayload()).isEqualTo(raw);
	}

	@Test
	public void plainTextPayloadIsEncodedAsMessage() {
		this.encoder.setHost("myhost");
		this.encoder.setAppName("myapp");
		this.encoder.setFacility(1);
		this.encoder.setSeverity(5);

		Message<byte[]> encoded = this.encoder.toSyslog(
				MessageBuilder.withPayload("hello world")
						.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
						.build());
		String line = new String(encoded.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>Jul 26 22:08:35 myhost myapp hello world");
		Map<String, ?> parsed = this.transformer.doTransform(encoded);
		assertThat(parsed.get(SyslogToMapTransformer.FACILITY)).isEqualTo(1);
		assertThat(parsed.get(SyslogToMapTransformer.SEVERITY)).isEqualTo(5);
		assertThat(parsed.get(SyslogToMapTransformer.HOST)).isEqualTo("myhost");
		assertThat(parsed.get(SyslogToMapTransformer.TAG)).isEqualTo("myapp");
		assertThat(parsed.get(SyslogToMapTransformer.MESSAGE)).isEqualTo(" hello world");
	}

	@Test
	public void alphanumericMessageWithoutTagDoesNotConsumeMessageAsTag() {
		this.encoder.setHost("myhost");
		Message<byte[]> encoded = this.encoder.toSyslog(
				MessageBuilder.withPayload("hello")
						.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
						.build());
		String line = new String(encoded.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>Jul 26 22:08:35 myhost  hello");
		Map<String, ?> parsed = this.transformer.doTransform(encoded);
		assertThat(parsed.containsKey(SyslogToMapTransformer.TAG)).isFalse();
		assertThat(parsed.get(SyslogToMapTransformer.MESSAGE)).isEqualTo(" hello");
	}

	@Test
	public void tagLeftoverIsPreservedInMessage() {
		Message<?> message = MessageBuilder.withPayload(" TEST SYSLOG MESSAGE")
				.setHeader(SyslogHeaders.FACILITY, 19)
				.setHeader(SyslogHeaders.SEVERITY, 6)
				.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
				.setHeader(SyslogHeaders.HOST, "WEBERN")
				.setHeader(SyslogHeaders.TAG, "TESTING[70729]:")
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<158>Jul 26 22:08:35 WEBERN TESTING[70729]: TEST SYSLOG MESSAGE");
		Map<String, ?> parsed = this.transformer.doTransform(this.encoder.toSyslog(message));
		assertThat(parsed.get(SyslogToMapTransformer.TAG)).isEqualTo("TESTING");
		assertThat(parsed.get(SyslogToMapTransformer.MESSAGE)).isEqualTo("[70729]: TEST SYSLOG MESSAGE");
	}

	@Test
	public void singleDigitDayIsSpacePadded() {
		Date timestamp = Date.from(LocalDateTime.of(2026, 7, 6, 22, 8, 35)
				.atZone(ZoneId.systemDefault())
				.toInstant());
		Message<?> message = MessageBuilder.withPayload("hello")
				.setHeader(SyslogHeaders.HOST, "myhost")
				.setHeader(SyslogHeaders.TIMESTAMP, timestamp)
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);
		int gt = line.indexOf('>');
		String rfc3164Timestamp = line.substring(gt + 1, gt + 1 + 15);

		assertThat(rfc3164Timestamp).isEqualTo("Jul  6 22:08:35");
		assertThat(rfc3164Timestamp).hasSize(15);
		assertThat(this.transformer.doTransform(this.encoder.toSyslog(message))
				.containsKey(SyslogToMapTransformer.UNDECODED)).isFalse();
	}

	@Test
	public void doubleDigitDayIsNotPadded() {
		Date timestamp = Date.from(LocalDateTime.of(2026, 7, 16, 22, 8, 35)
				.atZone(ZoneId.systemDefault())
				.toInstant());
		Message<?> message = MessageBuilder.withPayload("hello")
				.setHeader(SyslogHeaders.HOST, "myhost")
				.setHeader(SyslogHeaders.TIMESTAMP, timestamp)
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);
		int gt = line.indexOf('>');
		String rfc3164Timestamp = line.substring(gt + 1, gt + 1 + 15);

		assertThat(rfc3164Timestamp).isEqualTo("Jul 16 22:08:35");
	}

	@Test
	public void defaultFacilityAndSeverityAreUsed() {
		this.encoder.setHost("myhost");
		String line = new String(this.encoder.toSyslog(
				MessageBuilder.withPayload("hello")
						.setHeader(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35")
						.build())
				.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).startsWith("<13>");
	}

	@Test
	public void invalidFacilityIsRejected() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> this.encoder.setFacility(24))
				.withMessageContaining("0-23");
	}

	@Test
	public void invalidSeverityIsRejected() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> this.encoder.setSeverity(8))
				.withMessageContaining("0-7");
	}

	@Test
	public void prefixedMapKeysAreAccepted() {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put(SyslogHeaders.FACILITY, 1);
		map.put(SyslogHeaders.SEVERITY, 6);
		map.put(SyslogHeaders.TIMESTAMP, "Jul 26 22:08:35");
		map.put(SyslogHeaders.HOST, "prefixed-host");
		map.put(SyslogHeaders.MESSAGE, "from-prefixed-map");

		String line = new String(this.encoder.toSyslog(MessageBuilder.withPayload(map).build())
				.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<14>Jul 26 22:08:35 prefixed-host  from-prefixed-map");
	}

}
