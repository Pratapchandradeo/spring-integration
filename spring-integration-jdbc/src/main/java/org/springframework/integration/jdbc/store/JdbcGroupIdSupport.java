/*
 * Copyright 2002-present the original author or authors.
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

package org.springframework.integration.jdbc.store;

import java.util.UUID;

import org.jspecify.annotations.Nullable;

/**
 * Encode and decode reconstructable JDBC message-group identifiers.
 * Non-scalar or oversized keys become {@link #TYPE_UNSUPPORTED}.
 *
 * @since 7.2
 */
final class JdbcGroupIdSupport {

	static final String TYPE_STRING = "STRING";

	static final String TYPE_UUID = "UUID";

	static final String TYPE_INT = "INT";

	static final String TYPE_LONG = "LONG";

	static final String TYPE_DOUBLE = "DOUBLE";

	static final String TYPE_FLOAT = "FLOAT";

	static final String TYPE_SHORT = "SHORT";

	static final String TYPE_BYTE = "BYTE";

	static final String TYPE_BOOLEAN = "BOOLEAN";

	static final String TYPE_CHAR = "CHAR";

	static final String TYPE_UNSUPPORTED = "UNSUPPORTED";

	private JdbcGroupIdSupport() {
	}

	static EncodedGroupId encode(Object groupId, int maxLength) {
		if (groupId instanceof String stringValue) {
			if (stringValue.length() > maxLength) {
				return EncodedGroupId.unsupported();
			}
			return new EncodedGroupId(stringValue, TYPE_STRING);
		}
		if (groupId instanceof UUID uuid) {
			return new EncodedGroupId(uuid.toString(), TYPE_UUID);
		}
		if (groupId instanceof Integer integerValue) {
			return new EncodedGroupId(integerValue.toString(), TYPE_INT);
		}
		if (groupId instanceof Long longValue) {
			return new EncodedGroupId(longValue.toString(), TYPE_LONG);
		}
		if (groupId instanceof Double doubleValue) {
			return new EncodedGroupId(doubleValue.toString(), TYPE_DOUBLE);
		}
		if (groupId instanceof Float floatValue) {
			return new EncodedGroupId(floatValue.toString(), TYPE_FLOAT);
		}
		if (groupId instanceof Short shortValue) {
			return new EncodedGroupId(shortValue.toString(), TYPE_SHORT);
		}
		if (groupId instanceof Byte byteValue) {
			return new EncodedGroupId(byteValue.toString(), TYPE_BYTE);
		}
		if (groupId instanceof Boolean booleanValue) {
			return new EncodedGroupId(booleanValue.toString(), TYPE_BOOLEAN);
		}
		if (groupId instanceof Character characterValue) {
			return new EncodedGroupId(characterValue.toString(), TYPE_CHAR);
		}
		return EncodedGroupId.unsupported();
	}

	static @Nullable Object decode(@Nullable String value, @Nullable String type) {
		if (value == null || type == null) {
			return null;
		}
		try {
			return switch (type) {
				case TYPE_STRING -> value;
				case TYPE_UUID -> UUID.fromString(value);
				case TYPE_INT -> Integer.valueOf(value);
				case TYPE_LONG -> Long.valueOf(value);
				case TYPE_DOUBLE -> Double.valueOf(value);
				case TYPE_FLOAT -> Float.valueOf(value);
				case TYPE_SHORT -> Short.valueOf(value);
				case TYPE_BYTE -> Byte.valueOf(value);
				case TYPE_BOOLEAN -> Boolean.valueOf(value);
				case TYPE_CHAR -> value.length() == 1 ? value.charAt(0) : null;
				default -> null;
			};
		}
		catch (RuntimeException ex) {
			return null;
		}
	}

	record EncodedGroupId(@Nullable String value, String type) {

		static EncodedGroupId unsupported() {
			return new EncodedGroupId(null, TYPE_UNSUPPORTED);
		}

		boolean representable() {
			return !TYPE_UNSUPPORTED.equals(this.type);
		}

	}

}
