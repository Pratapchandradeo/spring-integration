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

import java.util.HashMap;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import org.springframework.core.AttributeAccessor;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.support.ErrorMessageStrategy;
import org.springframework.integration.support.ErrorMessageUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.pulsar.support.PulsarHeaders;

/**
 * {@link ErrorMessageStrategy} that copies the native Pulsar message onto the
 * {@link ErrorMessage} as {@link PulsarHeaders#RAW_DATA} and
 * {@link IntegrationMessageHeaderAccessor#SOURCE_DATA}.
 *
 * @author Spring Integration
 *
 * @since 7.2
 */
public class PulsarRawMessageErrorMessageStrategy implements ErrorMessageStrategy {

	@Override
	public ErrorMessage buildErrorMessage(Throwable throwable, @Nullable AttributeAccessor context) {
		Object inputMessage = null;
		Map<String, Object> headers = new HashMap<>();
		if (context != null) {
			inputMessage = context.getAttribute(ErrorMessageUtils.INPUT_MESSAGE_CONTEXT_KEY);
			Object raw = context.getAttribute(PulsarHeaders.RAW_DATA);
			headers.put(PulsarHeaders.RAW_DATA, raw);
			headers.put(IntegrationMessageHeaderAccessor.SOURCE_DATA, raw);
		}
		if (inputMessage instanceof Message<?> message) {
			return new ErrorMessage(throwable, headers, message);
		}
		return new ErrorMessage(throwable, headers);
	}

}
