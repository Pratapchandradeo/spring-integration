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

import java.io.Serializable;
import java.util.Date;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @since 7.2
 */
public class JdbcGroupIdSupportTests {

	@Test
	public void encodeDecodeRoundTripForScalars() {
		assertRoundTrip("order-123", JdbcGroupIdSupport.TYPE_STRING);
		UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
		assertRoundTrip(uuid, JdbcGroupIdSupport.TYPE_UUID);
		assertRoundTrip(1, JdbcGroupIdSupport.TYPE_INT);
		assertRoundTrip(1L, JdbcGroupIdSupport.TYPE_LONG);
		assertRoundTrip(true, JdbcGroupIdSupport.TYPE_BOOLEAN);
		assertRoundTrip(1.5d, JdbcGroupIdSupport.TYPE_DOUBLE);
		assertRoundTrip(2.5f, JdbcGroupIdSupport.TYPE_FLOAT);
		assertRoundTrip((short) 3, JdbcGroupIdSupport.TYPE_SHORT);
		assertRoundTrip((byte) 4, JdbcGroupIdSupport.TYPE_BYTE);
		assertRoundTrip('Z', JdbcGroupIdSupport.TYPE_CHAR);
	}

	@Test
	public void integerAndLongAreDifferentTypes() {
		assertThat(JdbcGroupIdSupport.encode(1, 4000).type()).isEqualTo(JdbcGroupIdSupport.TYPE_INT);
		assertThat(JdbcGroupIdSupport.encode(1L, 4000).type()).isEqualTo(JdbcGroupIdSupport.TYPE_LONG);
	}

	@Test
	public void nonScalarsAreUnsupported() {
		assertUnsupported(new Date());
		assertUnsupported(TimeUnitLike.ALPHA);
		assertUnsupported(new CustomKey("x"));
	}

	@Test
	public void tooLongStringIsUnsupported() {
		assertThat(JdbcGroupIdSupport.encode("a".repeat(4001), 4000).type()).isEqualTo(JdbcGroupIdSupport.TYPE_UNSUPPORTED);
		assertThat(JdbcGroupIdSupport.encode("a".repeat(4000), 4000).type()).isEqualTo(JdbcGroupIdSupport.TYPE_STRING);
		assertThat(JdbcGroupIdSupport.encode("abcdefghijk", 10).type()).isEqualTo(JdbcGroupIdSupport.TYPE_UNSUPPORTED);
	}

	@Test
	public void decodeFailuresReturnNull() {
		assertThat(JdbcGroupIdSupport.decode(null, JdbcGroupIdSupport.TYPE_STRING)).isNull();
		assertThat(JdbcGroupIdSupport.decode("x", null)).isNull();
		assertThat(JdbcGroupIdSupport.decode("x", "UNKNOWN")).isNull();
		assertThat(JdbcGroupIdSupport.decode(null, JdbcGroupIdSupport.TYPE_UNSUPPORTED)).isNull();
		assertThat(JdbcGroupIdSupport.decode("x", JdbcGroupIdSupport.TYPE_INT)).isNull();
		assertThat(JdbcGroupIdSupport.decode("ab", JdbcGroupIdSupport.TYPE_CHAR)).isNull();
		assertThat(JdbcGroupIdSupport.decode("not-a-uuid", JdbcGroupIdSupport.TYPE_UUID)).isNull();
	}

	private static void assertRoundTrip(Object original, String expectedType) {
		JdbcGroupIdSupport.EncodedGroupId encoded = JdbcGroupIdSupport.encode(original, 4000);
		assertThat(encoded.representable()).isTrue();
		assertThat(encoded.type()).isEqualTo(expectedType);
		assertThat(JdbcGroupIdSupport.decode(encoded.value(), encoded.type())).isEqualTo(original);
	}

	private static void assertUnsupported(Object groupId) {
		JdbcGroupIdSupport.EncodedGroupId encoded = JdbcGroupIdSupport.encode(groupId, 4000);
		assertThat(encoded.representable()).isFalse();
		assertThat(encoded.value()).isNull();
		assertThat(encoded.type()).isEqualTo(JdbcGroupIdSupport.TYPE_UNSUPPORTED);
	}

	private enum TimeUnitLike {
		ALPHA
	}

	@SuppressWarnings("serial")
	private record CustomKey(String value) implements Serializable {
	}

}
