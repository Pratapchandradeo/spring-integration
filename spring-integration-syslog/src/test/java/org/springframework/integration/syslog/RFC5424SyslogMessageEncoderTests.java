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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class RFC5424SyslogMessageEncoderTests {

	private final RFC5424SyslogMessageEncoder encoder = new RFC5424SyslogMessageEncoder();

	private final RFC5424SyslogParser parser = new RFC5424SyslogParser();

	@Test
	public void encodeFromHeadersRoundTripsThroughRfc5424Parser() {
		Message<?> message = MessageBuilder.withPayload("Removing instance")
				.setHeader(SyslogHeaders.FACILITY, 1)
				.setHeader(SyslogHeaders.SEVERITY, 6)
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.setHeader(SyslogHeaders.HOST, "loggregator")
				.setHeader(SyslogHeaders.APP_NAME, "d0602076-b14a-4c55-852a-981e7afeed38")
				.setHeader(SyslogHeaders.PROCID, "DEA")
				.setHeader(SyslogHeaders.MSGID, "-")
				.build();

		Message<byte[]> encoded = this.encoder.toSyslog(message);
		String line = new String(encoded.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo(
				"<14>1 2014-06-20T09:14:07+00:00 loggregator d0602076-b14a-4c55-852a-981e7afeed38 DEA - - Removing instance");

		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		assertThat(parsed.get(SyslogHeaders.FACILITY)).isEqualTo(1);
		assertThat(parsed.get(SyslogHeaders.SEVERITY)).isEqualTo(6);
		assertThat(parsed.get(SyslogHeaders.VERSION)).isEqualTo(1);
		assertThat(parsed.get(SyslogHeaders.TIMESTAMP)).isEqualTo("2014-06-20T09:14:07+00:00");
		assertThat(parsed.get(SyslogHeaders.HOST)).isEqualTo("loggregator");
		assertThat(parsed.get(SyslogHeaders.APP_NAME)).isEqualTo("d0602076-b14a-4c55-852a-981e7afeed38");
		assertThat(parsed.get(SyslogHeaders.PROCID)).isEqualTo("DEA");
		assertThat(parsed.get(SyslogHeaders.MSGID)).isEqualTo("-");
		assertThat(parsed.get(SyslogHeaders.MESSAGE)).isEqualTo("Removing instance");
	}

	@Test
	public void encodeFromPrefixedMapPayload() {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put(SyslogHeaders.FACILITY, 1);
		map.put(SyslogHeaders.SEVERITY, 6);
		map.put(SyslogHeaders.VERSION, 1);
		map.put(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00");
		map.put(SyslogHeaders.HOST, "loggregator");
		map.put(SyslogHeaders.APP_NAME, "d0602076-b14a-4c55-852a-981e7afeed38");
		map.put(SyslogHeaders.PROCID, "DEA");
		map.put(SyslogHeaders.MSGID, "-");
		map.put(SyslogHeaders.MESSAGE, "Removing instance");

		String line = new String(this.encoder.toSyslog(MessageBuilder.withPayload(map).build())
				.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo(
				"<14>1 2014-06-20T09:14:07+00:00 loggregator d0602076-b14a-4c55-852a-981e7afeed38 DEA - - Removing instance");

		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		assertThat(parsed.get(SyslogHeaders.MESSAGE)).isEqualTo("Removing instance");
	}

	@Test
	public void missingOptionalFieldsAreNilValue() {
		this.encoder.setHost("myhost");
		Message<?> message = MessageBuilder.withPayload("hello")
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>1 2014-06-20T09:14:07+00:00 myhost - - - - hello");

		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		assertThat(parsed.get(SyslogHeaders.APP_NAME)).isEqualTo("-");
		assertThat(parsed.get(SyslogHeaders.PROCID)).isEqualTo("-");
		assertThat(parsed.get(SyslogHeaders.MSGID)).isEqualTo("-");
		assertThat(parsed.get(SyslogHeaders.MESSAGE)).isEqualTo("hello");
		assertThat(parsed.containsKey(SyslogHeaders.STRUCTURED_DATA)).isFalse();
	}

	@Test
	public void structuredDataListIsJoined() {
		String sd1 = "[exampleSDID@32473 iut=\\\"3\\\" eventSource=\\\"Application\\\" eventID=\\\"1011\\\"]";
		String sd2 = "[exampleSDID@32473 iut=\\\"3\\\" eventSource=\\\"Application\\\" eventID=\\\"1011\\\"]";
		Message<?> message = MessageBuilder.withPayload("Removing instance")
				.setHeader(SyslogHeaders.FACILITY, 1)
				.setHeader(SyslogHeaders.SEVERITY, 6)
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.setHeader(SyslogHeaders.HOST, "loggregator")
				.setHeader(SyslogHeaders.APP_NAME, "d0602076-b14a-4c55-852a-981e7afeed38")
				.setHeader(SyslogHeaders.PROCID, "DEA")
				.setHeader(SyslogHeaders.MSGID, "-")
				.setHeader(SyslogHeaders.STRUCTURED_DATA, Arrays.asList(sd1, sd2))
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo(
				"<14>1 2014-06-20T09:14:07+00:00 loggregator d0602076-b14a-4c55-852a-981e7afeed38 DEA - "
						+ sd1 + sd2 + " Removing instance");

		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		assertThat(parsed.get(SyslogHeaders.MESSAGE)).isEqualTo("Removing instance");
		assertThat((List<?>) parsed.get(SyslogHeaders.STRUCTURED_DATA)).hasSize(2);
	}

	@Test
	public void structuredDataStringIsEmittedAsIs() {
		String sd = "[id@1 foo=\\\"bar\\\"]";
		Message<?> message = MessageBuilder.withPayload("hi")
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.setHeader(SyslogHeaders.HOST, "host")
				.setHeader(SyslogHeaders.STRUCTURED_DATA, sd)
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>1 2014-06-20T09:14:07+00:00 host - - - " + sd + " hi");
		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		@SuppressWarnings("unchecked")
		List<String> structuredData = (List<String>) parsed.get(SyslogHeaders.STRUCTURED_DATA);
		assertThat(structuredData).containsExactly(sd);
	}

	@Test
	public void rawPayloadIsPassedThrough() {
		String raw = "<14>1 2014-06-20T09:14:07+00:00 loggregator app DEA - - Removing instance";
		Message<byte[]> encoded = this.encoder.toSyslog(MessageBuilder.withPayload(raw).build());

		assertThat(new String(encoded.getPayload(), StandardCharsets.UTF_8)).isEqualTo(raw);
	}

	@Test
	public void emptyMessageStillParsesWithTrailingSpace() {
		this.encoder.setHost("myhost");
		this.encoder.setAppName("myapp");
		Message<?> message = MessageBuilder.withPayload(Map.of())
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>1 2014-06-20T09:14:07+00:00 myhost myapp - - - ");
		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.DECODE_ERRORS)).isEqualTo("false");
		assertThat(parsed.get(SyslogHeaders.MESSAGE)).isEqualTo("");
	}

	@Test
	public void tagHeaderIsUsedAsAppNameFallback() {
		Message<?> message = MessageBuilder.withPayload("hello")
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.setHeader(SyslogHeaders.HOST, "myhost")
				.setHeader(SyslogHeaders.TAG, "myapp")
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>1 2014-06-20T09:14:07+00:00 myhost myapp - - - hello");
		assertThat(this.parser.parse(line, 0, false).get(SyslogHeaders.APP_NAME)).isEqualTo("myapp");
	}

	@Test
	public void versionAndProcIdAndMsgIdDefaults() {
		this.encoder.setVersion(1);
		this.encoder.setHost("myhost");
		this.encoder.setAppName("myapp");
		this.encoder.setProcId("1234");
		this.encoder.setMsgId("ID47");

		String line = new String(this.encoder.toSyslog(
				MessageBuilder.withPayload("hello")
						.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
						.build())
				.getPayload(), StandardCharsets.UTF_8);

		assertThat(line).isEqualTo("<13>1 2014-06-20T09:14:07+00:00 myhost myapp 1234 ID47 - hello");
		Map<String, ?> parsed = this.parser.parse(line, 0, false);
		assertThat(parsed.get(SyslogHeaders.PROCID)).isEqualTo("1234");
		assertThat(parsed.get(SyslogHeaders.MSGID)).isEqualTo("ID47");
	}

	@Test
	public void priIsFacilityTimesEightPlusSeverity() {
		Message<?> message = MessageBuilder.withPayload("hello")
				.setHeader(SyslogHeaders.FACILITY, 4)
				.setHeader(SyslogHeaders.SEVERITY, 2)
				.setHeader(SyslogHeaders.TIMESTAMP, "2014-06-20T09:14:07+00:00")
				.setHeader(SyslogHeaders.HOST, "host")
				.build();

		String line = new String(this.encoder.toSyslog(message).getPayload(), StandardCharsets.UTF_8);

		assertThat(line).startsWith("<34>");
		assertThat(this.parser.parse(line, 0, false).get(SyslogHeaders.FACILITY)).isEqualTo(4);
		assertThat(this.parser.parse(line, 0, false).get(SyslogHeaders.SEVERITY)).isEqualTo(2);
	}

}
