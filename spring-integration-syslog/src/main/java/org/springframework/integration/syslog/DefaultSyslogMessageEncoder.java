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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Calendar;
import java.util.Date;
import java.util.Locale;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import org.springframework.integration.transformer.SyslogToMapTransformer;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * RFC 3164 (BSD syslog) {@link SyslogMessageEncoder}.
 * <p>
 * Field values are resolved in this order: {@link SyslogHeaders} on the message,
 * then a {@link Map} payload (accepting both prefixed {@code syslog_*} keys and
 * the unprefixed {@link SyslogToMapTransformer} keys), then encoder defaults.
 * <p>
 * A {@link String} or {@code byte[]} payload that already starts with a syslog PRI
 * ({@code <n>}) is passed through unchanged so a pre-formatted datagram can be sent
 * as-is.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see RFC5424SyslogMessageEncoder
 * @see SyslogToMapTransformer
 */
public class DefaultSyslogMessageEncoder implements SyslogMessageEncoder {

	/**
	 * Default facility: user-level messages.
	 */
	public static final int DEFAULT_FACILITY = 1;

	/**
	 * Default severity: notice.
	 */
	public static final int DEFAULT_SEVERITY = 5;

	private static final int RFC3164_TAG_MAX_LENGTH = 32;

	private static final int RFC3164_TIMESTAMP_LENGTH = 15;

	private static final DateTimeFormatter RFC3164_TIMESTAMP = new DateTimeFormatterBuilder()
			.appendPattern("MMM")
			.appendLiteral(' ')
			.padNext(2)
			.appendValue(ChronoField.DAY_OF_MONTH)
			.appendLiteral(' ')
			.appendPattern("HH:mm:ss")
			.toFormatter(Locale.US);

	private volatile int facility = DEFAULT_FACILITY;

	private volatile int severity = DEFAULT_SEVERITY;

	private volatile @Nullable String host;

	private volatile @Nullable String appName;

	private volatile Charset charset = StandardCharsets.UTF_8;

	private volatile @Nullable String localHost;

	/**
	 * Set the default facility used when the message does not supply one.
	 * @param facility the facility (0-23)
	 */
	public void setFacility(int facility) {
		Assert.isTrue(facility >= 0 && facility <= 23, "'facility' must be in the range 0-23");
		this.facility = facility;
	}

	/**
	 * Set the default severity used when the message does not supply one.
	 * @param severity the severity (0-7)
	 */
	public void setSeverity(int severity) {
		Assert.isTrue(severity >= 0 && severity <= 7, "'severity' must be in the range 0-7");
		this.severity = severity;
	}

	/**
	 * Set the default HOST (RFC 3164) / HOSTNAME (RFC 5424) used when the message
	 * does not supply one.
	 * @param host the host
	 */
	public void setHost(@Nullable String host) {
		this.host = host;
	}

	/**
	 * Set the default TAG (RFC 3164) / APP-NAME (RFC 5424) used when the message
	 * does not supply one.
	 * @param appName the application name
	 */
	public void setAppName(@Nullable String appName) {
		this.appName = appName;
	}

	/**
	 * Set the charset used to encode the syslog line.
	 * @param charset the charset
	 */
	public void setCharset(Charset charset) {
		Assert.notNull(charset, "'charset' must not be null");
		this.charset = charset;
	}

	protected int getFacility() {
		return this.facility;
	}

	protected int getSeverity() {
		return this.severity;
	}

	protected @Nullable String getHost() {
		return this.host;
	}

	protected @Nullable String getAppName() {
		return this.appName;
	}

	protected Charset getCharset() {
		return this.charset;
	}

	@Override
	public Message<byte[]> toSyslog(Message<?> message) {
		Assert.notNull(message, "'message' must not be null");
		Object payload = message.getPayload();
		byte[] encoded = isRawSyslog(payload) ? toBytes(payload) : encode(message);
		return MessageBuilder.withPayload(encoded)
				.copyHeaders(message.getHeaders())
				.build();
	}

	/**
	 * Encode the message to an RFC 3164 syslog line.
	 * @param message the message to encode
	 * @return the encoded bytes
	 */
	protected byte[] encode(Message<?> message) {
		int resolvedFacility = resolveFacility(message);
		int resolvedSeverity = resolveSeverity(message);
		int pri = toPri(resolvedFacility, resolvedSeverity);
		String timestamp = formatRfc3164Timestamp(resolveTimestamp(message));
		String resolvedHost = resolveHost(message);
		String rawTag = resolveTag(message);
		String messageText = resolveMessageText(message);

		StringBuilder tagLeftover = new StringBuilder();
		String tag = sanitizeRfc3164Tag(rawTag, tagLeftover);
		if (tagLeftover.length() > 0 && !messageText.startsWith(tagLeftover.toString())) {
			messageText = tagLeftover + messageText;
		}

		StringBuilder sb = new StringBuilder();
		sb.append('<').append(pri).append('>');
		sb.append(timestamp).append(' ');
		sb.append(resolvedHost).append(' ');
		if (StringUtils.hasText(tag)) {
			sb.append(tag);
		}
		if (StringUtils.hasText(messageText)) {
			if (needsRfc3164MessageSeparator(tag, messageText)) {
				sb.append(' ');
			}
			sb.append(messageText);
		}
		return sb.toString().getBytes(this.charset);
	}

	/**
	 * Compute the syslog PRI value.
	 * @param facilityValue the facility
	 * @param severityValue the severity
	 * @return {@code facility * 8 + severity}
	 */
	protected final int toPri(int facilityValue, int severityValue) {
		return (facilityValue << 3) + severityValue;
	}

	/**
	 * Return {@code true} if the payload is already a syslog datagram starting with PRI.
	 * @param payload the message payload
	 * @return true if the payload should be sent unchanged
	 */
	protected boolean isRawSyslog(Object payload) {
		String value;
		if (payload instanceof byte[] bytes) {
			if (bytes.length < 3 || bytes[0] != '<') {
				return false;
			}
			value = new String(bytes, this.charset);
		}
		else if (payload instanceof String string) {
			value = string;
		}
		else {
			return false;
		}
		if (value.length() < 3 || value.charAt(0) != '<') {
			return false;
		}
		int gt = value.indexOf('>');
		if (gt < 2) {
			return false;
		}
		for (int i = 1; i < gt; i++) {
			if (!Character.isDigit(value.charAt(i))) {
				return false;
			}
		}
		return true;
	}

	/**
	 * Convert a raw {@link String} or {@code byte[]} payload to bytes.
	 * @param payload the raw payload
	 * @return the bytes
	 */
	protected byte[] toBytes(Object payload) {
		if (payload instanceof byte[] bytes) {
			return bytes;
		}
		return payload.toString().getBytes(this.charset);
	}

	/**
	 * Resolve a syslog field from headers, then a {@link Map} payload, then {@code null}.
	 * @param message the message
	 * @param headerName the {@link SyslogHeaders} name
	 * @param unprefixedKey the unprefixed map key
	 * @return the resolved value or {@code null}
	 */
	protected @Nullable Object getField(Message<?> message, String headerName, String unprefixedKey) {
		Object header = message.getHeaders().get(headerName);
		if (header != null) {
			return header;
		}
		if (message.getPayload() instanceof Map<?, ?> map) {
			Object prefixed = map.get(headerName);
			if (prefixed != null) {
				return prefixed;
			}
			Object unprefixed = map.get(unprefixedKey);
			if (unprefixed != null) {
				return unprefixed;
			}
		}
		return null;
	}

	protected int resolveFacility(Message<?> message) {
		Object value = getField(message, SyslogHeaders.FACILITY, SyslogToMapTransformer.FACILITY);
		return value != null ? toInt(value, this.facility) : this.facility;
	}

	protected int resolveSeverity(Message<?> message) {
		Object value = getField(message, SyslogHeaders.SEVERITY, SyslogToMapTransformer.SEVERITY);
		return value != null ? toInt(value, this.severity) : this.severity;
	}

	protected String resolveHost(Message<?> message) {
		Object value = getField(message, SyslogHeaders.HOST, SyslogToMapTransformer.HOST);
		if (value != null && StringUtils.hasText(value.toString())) {
			return firstToken(value.toString());
		}
		if (StringUtils.hasText(this.host)) {
			return firstToken(this.host);
		}
		return localHost();
	}

	protected @Nullable String resolveTag(Message<?> message) {
		Object value = getField(message, SyslogHeaders.TAG, SyslogToMapTransformer.TAG);
		if (value == null) {
			value = getField(message, SyslogHeaders.APP_NAME, "APP_NAME");
		}
		if (value != null && StringUtils.hasText(value.toString())) {
			return value.toString();
		}
		return this.appName;
	}

	protected @Nullable Object resolveTimestamp(Message<?> message) {
		Object value = getField(message, SyslogHeaders.TIMESTAMP, SyslogToMapTransformer.TIMESTAMP);
		return value != null ? value : OffsetDateTime.now();
	}

	protected String resolveMessageText(Message<?> message) {
		Object value = getField(message, SyslogHeaders.MESSAGE, SyslogToMapTransformer.MESSAGE);
		if (value != null) {
			return value.toString();
		}
		Object payload = message.getPayload();
		if (payload instanceof Map<?, ?>) {
			return "";
		}
		return payload.toString();
	}

	protected int toInt(Object value, int fallback) {
		if (value instanceof Number number) {
			return number.intValue();
		}
		try {
			return Integer.parseInt(value.toString().trim());
		}
		catch (NumberFormatException ex) {
			return fallback;
		}
	}

	protected String firstToken(String value) {
		String trimmed = value.trim();
		int space = trimmed.indexOf(' ');
		return space < 0 ? trimmed : trimmed.substring(0, space);
	}

	protected String formatRfc3164Timestamp(@Nullable Object timestamp) {
		if (timestamp instanceof String string) {
			if (string.length() == RFC3164_TIMESTAMP_LENGTH) {
				return string;
			}
			TemporalAccessor parsed = tryParseTemporal(string);
			if (parsed != null) {
				return RFC3164_TIMESTAMP.format(toZonedDateTime(parsed));
			}
			return RFC3164_TIMESTAMP.format(ZonedDateTime.now());
		}
		if (timestamp instanceof Date date) {
			return RFC3164_TIMESTAMP.format(date.toInstant().atZone(ZoneId.systemDefault()));
		}
		if (timestamp instanceof Calendar calendar) {
			return RFC3164_TIMESTAMP.format(calendar.toInstant().atZone(calendar.getTimeZone().toZoneId()));
		}
		if (timestamp instanceof Instant instant) {
			return RFC3164_TIMESTAMP.format(instant.atZone(ZoneId.systemDefault()));
		}
		if (timestamp instanceof TemporalAccessor temporalAccessor) {
			return RFC3164_TIMESTAMP.format(toZonedDateTime(temporalAccessor));
		}
		return RFC3164_TIMESTAMP.format(ZonedDateTime.now());
	}

	protected ZonedDateTime toZonedDateTime(TemporalAccessor temporalAccessor) {
		if (temporalAccessor instanceof ZonedDateTime zonedDateTime) {
			return zonedDateTime;
		}
		if (temporalAccessor instanceof OffsetDateTime offsetDateTime) {
			return offsetDateTime.toZonedDateTime();
		}
		if (temporalAccessor instanceof Instant instant) {
			return instant.atZone(ZoneId.systemDefault());
		}
		return ZonedDateTime.from(temporalAccessor);
	}

	private @Nullable TemporalAccessor tryParseTemporal(String value) {
		try {
			return OffsetDateTime.parse(value);
		}
		catch (Exception ex) {
			try {
				return Instant.parse(value);
			}
			catch (Exception ignored) {
				return null;
			}
		}
	}

	private String sanitizeRfc3164Tag(@Nullable String rawTag, StringBuilder leftover) {
		if (!StringUtils.hasText(rawTag)) {
			return "";
		}
		int end = 0;
		int max = Math.min(rawTag.length(), RFC3164_TAG_MAX_LENGTH);
		while (end < max && isAsciiAlnum(rawTag.charAt(end))) {
			end++;
		}
		leftover.append(rawTag.substring(end));
		return rawTag.substring(0, end);
	}

	private boolean needsRfc3164MessageSeparator(String tag, String messageText) {
		char first = messageText.charAt(0);
		if (first == ' ' || first == '[' || first == ':') {
			return false;
		}
		if (!StringUtils.hasText(tag) && Character.isLetterOrDigit(first)) {
			return true;
		}
		return StringUtils.hasText(tag);
	}

	private boolean isAsciiAlnum(char ch) {
		return (ch >= '0' && ch <= '9') || (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z');
	}

	private String localHost() {
		String cached = this.localHost;
		if (cached == null) {
			try {
				cached = InetAddress.getLocalHost().getHostName();
			}
			catch (UnknownHostException ex) {
				cached = "localhost";
			}
			this.localHost = cached;
		}
		return cached;
	}

}
