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

package org.springframework.integration.saga;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.context.IntegrationContextUtils;
import org.springframework.integration.support.AbstractIntegrationMessageBuilder;
import org.springframework.integration.support.MessageBuilderFactory;
import org.springframework.messaging.Message;
import org.springframework.util.StringUtils;

/**
 * Shared helpers for saga handlers and advice.
 *
 * @since 7.2
 */
final class SagaSupport {

	private SagaSupport() {
	}

	static @Nullable String sagaIdFromMessage(Message<?> message) {
		Object sagaId = message.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID);
		return sagaId != null ? sagaId.toString() : null;
	}

	static Message<?> withSagaId(MessageBuilderFactory messageBuilderFactory, Message<?> message, String sagaId) {
		if (sagaId.equals(sagaIdFromMessage(message))) {
			return message;
		}
		AbstractIntegrationMessageBuilder<?> builder = messageBuilderFactory.fromMessage(message);
		builder.setHeader(IntegrationMessageHeaderAccessor.SAGA_ID, sagaId);
		return builder.build();
	}

	static SagaService resolveSagaService(BeanFactory beanFactory, @Nullable SagaService explicit) {
		if (explicit != null) {
			return explicit;
		}
		if (beanFactory.containsBean(IntegrationContextUtils.SAGA_SERVICE_BEAN_NAME)) {
			return beanFactory.getBean(IntegrationContextUtils.SAGA_SERVICE_BEAN_NAME, SagaService.class);
		}
		if (beanFactory instanceof ListableBeanFactory listableBeanFactory) {
			String[] names = listableBeanFactory.getBeanNamesForType(SagaService.class);
			if (names.length == 1) {
				return listableBeanFactory.getBean(names[0], SagaService.class);
			}
		}
		throw new IllegalStateException("No SagaService available. Declare a bean named '" +
				IntegrationContextUtils.SAGA_SERVICE_BEAN_NAME + "'.");
	}

	static SagaOperations resolveSagaOperations(BeanFactory beanFactory, SagaService sagaService,
			@Nullable SagaOperations explicit, @Nullable ApplicationEventPublisher eventPublisher,
			MessageBuilderFactory messageBuilderFactory) {

		if (explicit != null) {
			return explicit;
		}
		DefaultSagaOperations operations = new DefaultSagaOperations(sagaService);
		operations.setBeanFactory(beanFactory);
		operations.setMessageBuilderFactory(messageBuilderFactory);
		if (eventPublisher != null) {
			operations.setApplicationEventPublisher(eventPublisher);
		}
		else if (beanFactory instanceof ApplicationEventPublisher publisher) {
			operations.setApplicationEventPublisher(publisher);
		}
		return operations;
	}

	static boolean hasText(@Nullable String value) {
		return StringUtils.hasText(value);
	}

}
