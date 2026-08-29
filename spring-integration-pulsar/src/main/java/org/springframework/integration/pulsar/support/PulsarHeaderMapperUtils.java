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

package org.springframework.integration.pulsar.support;

import org.springframework.pulsar.support.header.JsonPulsarHeaderMapper;
import org.springframework.pulsar.support.header.PulsarHeaderMapper;
import org.springframework.pulsar.support.header.ToStringPulsarHeaderMapper;
import org.springframework.util.ClassUtils;

/**
 * Shared default construction for Spring Pulsar {@link PulsarHeaderMapper}s.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public final class PulsarHeaderMapperUtils {

	private PulsarHeaderMapperUtils() {
	}

	/**
	 * Build the default mapper: Jackson 2 {@link JsonPulsarHeaderMapper} when
	 * {@code com.fasterxml.jackson.databind.ObjectMapper} is present, otherwise
	 * {@link ToStringPulsarHeaderMapper}.
	 * <p>
	 * Does not reference Spring Integration's Jackson 3 utilities so this module
	 * can run with only the Jackson 2 types that Spring Pulsar brings.
	 * @param classLoader the class loader to inspect, may be {@code null}
	 * @return a mapper instance
	 */
	public static PulsarHeaderMapper defaultMapper(@org.jspecify.annotations.Nullable ClassLoader classLoader) {
		if (ClassUtils.isPresent("com.fasterxml.jackson.databind.ObjectMapper", classLoader)) {
			return JsonPulsarHeaderMapper.builder().build();
		}
		return new ToStringPulsarHeaderMapper();
	}

}
