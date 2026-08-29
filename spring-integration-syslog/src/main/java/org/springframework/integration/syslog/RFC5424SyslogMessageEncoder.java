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

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAccessor;
import java.util.Calendar;
import java.util.Date;

import org.jspecify.annotations.Nullable;

import org.springframework.messaging.Message;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * RFC 5424 (IETF syslog) {@link SyslogMessageEncoder}.
 * <p>
 * Missing HOSTNAME, APP-NAME, PROCID, MSGID and STRUCTURED-DATA values are
 * emitted as the NILVALUE {@code -}. The default VERSION is {@code 1}.
 * <p>
 * A {@link String} or {@code byte[]} payload that already starts with a syslog PRI
 * is passed through unchanged, same as {@link DefaultSyslogMessageEncoder}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 *
 * @see RFC5424SyslogParser
 * @see DefaultSyslogMessageEncoder
 */
public class RFC5424SyslogMessageEncoder extends DefaultSyslogMessageEncoder {

	private static final String NILVALUE = "-";

	private static final DateTimeFormatter RFC5424_TIMESTAMP = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

	private volatile int version = 1;

	private volatile @Nullable String procId;

	private volatile @Nullable String msgId;

	/**
	 * Set the default RFC 5424 VERSION used when the message does not supply one.
	 * @param version the version (must be greater than 0)
	 */
	public void setVersion(int version) {
		Assert.isTrue(version > 0, "'version' must be greater than 0");
		this.version = version;
	}

	/**
	 * Set the default PROCID used when the message does not supply one.
	 * @param procId the process id
	 */
	public void setProcId(@Nullable String procId) {
		this.procId = procId;
	}

	/**
	 * Set the default MSGID used when the message does not supply one.
	 * @param msgId the message id
	 */
	public void setMsgId(@Nullable String msgId) {
		this.msgId = msgId;
	}

	@Override
	protected byte[] encode(Message<?> message) {
		int facility = resolveFacility(message);
		int severity = resolveSeverity(message);
		int pri = toPri(facility, severity);
		int resolvedVersion = resolveVersion(message);
		String timestamp = formatRfc5424Timestamp(resolveTimestamp(message));
		String host = toRfc5424Identifier(resolveHost(message));
		String appName = toRfc5424Identifier(resolveAppName(message));
		String resolvedProcId = toRfc5424Identifier(resolveProcId(message));
		String resolvedMsgId = toRfc5424Identifier(resolveMsgId(message));
		String structuredData = formatStructuredData(resolveStructuredData(message));
		String messageText = resolveMessageText(message);

		StringBuilder sb = new StringBuilder();
		sb.append('<').append(pri).append('>');
		sb.append(resolvedVersion).append(' ');
		sb.append(timestamp).append(' ');
		sb.append(host).append(' ');
		sb.append(appName).append(' ');
		sb.append(resolvedProcId).append(' ');
		sb.append(resolvedMsgId).append(' ');
		sb.append(structuredData);
		// A trailing SP is required so RFC5424SyslogParser does not hit EOF after SD.
		sb.append(' ');
		if (StringUtils.hasText(messageText)) {
			sb.append(messageText);
		}
		return sb.toString().getBytes(getCharset());
	}

	protected int resolveVersion(Message<?> message) {
		Object value = getField(message, SyslogHeaders.VERSION, "VERSION");
		return value != null ? toInt(value, this.version) : this.version;
	}

	protected String resolveAppName(Message<?> message) {
		Object value = getField(message, SyslogHeaders.APP_NAME, "APP_NAME");
		if (value == null) {
			value = resolveTag(message);
		}
		if (value != null && StringUtils.hasText(value.toString())) {
			return value.toString();
		}
		String defaultAppName = getAppName();
		return StringUtils.hasText(defaultAppName) ? defaultAppName : NILVALUE;
	}

	protected @Nullable String resolveProcId(Message<?> message) {
		Object value = getField(message, SyslogHeaders.PROCID, "PROCID");
		if (value != null && StringUtils.hasText(value.toString())) {
			return value.toString();
		}
		return this.procId;
	}

	protected @Nullable String resolveMsgId(Message<?> message) {
		Object value = getField(message, SyslogHeaders.MSGID, "MSGID");
		if (value != null && StringUtils.hasText(value.toString())) {
			return value.toString();
		}
		return this.msgId;
	}

	protected @Nullable Object resolveStructuredData(Message<?> message) {
		return getField(message, SyslogHeaders.STRUCTURED_DATA, "STRUCTURED_DATA");
	}

	protected String formatRfc5424Timestamp(@Nullable Object timestamp) {
		if (timestamp instanceof String string) {
			if (StringUtils.hasText(string) && string.indexOf(' ') < 0) {
				return string;
			}
		}
		if (timestamp instanceof Date date) {
			return RFC5424_TIMESTAMP.format(date.toInstant().atOffset(ZoneOffset.UTC));
		}
		if (timestamp instanceof Calendar calendar) {
			return RFC5424_TIMESTAMP.format(calendar.toInstant().atOffset(ZoneOffset.UTC));
		}
		if (timestamp instanceof Instant instant) {
			return RFC5424_TIMESTAMP.format(instant.atOffset(ZoneOffset.UTC));
		}
		if (timestamp instanceof TemporalAccessor temporalAccessor) {
			if (temporalAccessor instanceof OffsetDateTime offsetDateTime) {
				return RFC5424_TIMESTAMP.format(offsetDateTime);
			}
			return RFC5424_TIMESTAMP.format(toZonedDateTime(temporalAccessor));
		}
		return RFC5424_TIMESTAMP.format(OffsetDateTime.now());
	}

	protected String formatStructuredData(@Nullable Object structuredData) {
		if (structuredData == null) {
			return NILVALUE;
		}
		if (structuredData instanceof Iterable<?> iterable) {
			StringBuilder sb = new StringBuilder();
			for (Object element : iterable) {
				if (element != null) {
					sb.append(element);
				}
			}
			return sb.length() == 0 ? NILVALUE : sb.toString();
		}
		String value = structuredData.toString();
		return StringUtils.hasText(value) ? value : NILVALUE;
	}

	protected String toRfc5424Identifier(@Nullable String value) {
		if (!StringUtils.hasText(value) || NILVALUE.equals(value)) {
			return NILVALUE;
		}
		return firstToken(value);
	}

}
