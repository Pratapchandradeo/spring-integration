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

import java.util.List;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ApplicationEventPublisherAware;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.core.MessagingTemplate;
import org.springframework.integration.support.AbstractIntegrationMessageBuilder;
import org.springframework.integration.support.DefaultMessageBuilderFactory;
import org.springframework.integration.support.MessageBuilderFactory;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * Default {@link SagaOperations} that updates {@link SagaService} state, sends
 * compensation/completion messages and publishes saga events.
 *
 * @since 7.2
 */
public class DefaultSagaOperations implements SagaOperations, BeanFactoryAware, ApplicationEventPublisherAware {

	private static final Log LOGGER = LogFactory.getLog(DefaultSagaOperations.class);

	private final SagaService sagaService;

	private final MessagingTemplate messagingTemplate = new MessagingTemplate();

	private MessageBuilderFactory messageBuilderFactory = new DefaultMessageBuilderFactory();

	private @Nullable ApplicationEventPublisher applicationEventPublisher;

	/**
	 * Construct operations over the given coordinator.
	 * @param sagaService the saga coordinator.
	 */
	public DefaultSagaOperations(SagaService sagaService) {
		Assert.notNull(sagaService, "'sagaService' must not be null");
		this.sagaService = sagaService;
	}

	@Override
	public void setBeanFactory(BeanFactory beanFactory) {
		this.messagingTemplate.setBeanFactory(beanFactory);
	}

	@Override
	public void setApplicationEventPublisher(ApplicationEventPublisher applicationEventPublisher) {
		this.applicationEventPublisher = applicationEventPublisher;
	}

	/**
	 * Set a {@link MessageBuilderFactory} used when copying step messages.
	 * @param messageBuilderFactory the factory.
	 */
	public void setMessageBuilderFactory(MessageBuilderFactory messageBuilderFactory) {
		Assert.notNull(messageBuilderFactory, "'messageBuilderFactory' must not be null");
		this.messageBuilderFactory = messageBuilderFactory;
	}

	@Override
	public void notifyStarted(SagaContext context) {
		publish(new SagaStartedEvent(this, context.getSagaId()));
	}

	@Override
	public void complete(Message<?> message) {
		complete(requireSagaId(message));
	}

	@Override
	public void complete(String sagaId) {
		SagaContext context = this.sagaService.complete(sagaId);
		sendToChannels(sagaId, context.getSteps(), true);
		publish(new SagaCompletedEvent(this, sagaId));
	}

	@Override
	public void compensate(Message<?> message) {
		compensate(requireSagaId(message));
	}

	@Override
	public void compensate(String sagaId) {
		List<SagaStep> steps = this.sagaService.compensate(sagaId);
		SagaContext context = this.sagaService.get(sagaId);
		if (context == null || context.getStatus() != SagaStatus.COMPENSATING) {
			return;
		}
		try {
			sendToChannels(sagaId, steps, false);
			this.sagaService.markCompensated(sagaId);
			publish(new SagaCompensatedEvent(this, sagaId));
		}
		catch (RuntimeException ex) {
			this.sagaService.markFailed(sagaId);
			publish(new SagaFailedEvent(this, sagaId, ex));
			throw new SagaException("Failed to compensate saga '" + sagaId + "'", ex);
		}
	}

	private void sendToChannels(String sagaId, List<SagaStep> steps, boolean completion) {
		for (SagaStep step : steps) {
			String channelName = completion ? step.getCompletionChannelName() : step.getCompensationChannelName();
			if (StringUtils.hasText(channelName)) {
				AbstractIntegrationMessageBuilder<?> builder = this.messageBuilderFactory.fromMessage(step.getMessage());
				builder.setHeader(IntegrationMessageHeaderAccessor.SAGA_ID, sagaId);
				this.messagingTemplate.send(channelName, builder.build());
			}
			else if (LOGGER.isDebugEnabled()) {
				LOGGER.debug("No " + (completion ? "completion" : "compensation") +
						" channel for a step of saga '" + sagaId + "'");
			}
		}
	}

	private void publish(org.springframework.context.ApplicationEvent event) {
		if (this.applicationEventPublisher != null) {
			this.applicationEventPublisher.publishEvent(event);
		}
	}

	private static String requireSagaId(Message<?> message) {
		Object sagaId = message.getHeaders().get(IntegrationMessageHeaderAccessor.SAGA_ID);
		if (sagaId == null || !StringUtils.hasText(sagaId.toString())) {
			throw new SagaException(message, "A '" + IntegrationMessageHeaderAccessor.SAGA_ID + "' header is required");
		}
		return sagaId.toString();
	}

}
