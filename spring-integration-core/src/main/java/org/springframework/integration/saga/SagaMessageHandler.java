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

import org.springframework.integration.IntegrationPatternType;
import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * Message handler for the Saga EIP.
 * Starts or joins a saga according to {@link SagaPropagation}, populates the
 * {@code sagaId} header and optionally registers a compensation/completion step.
 * This handler does not auto-complete the saga; use {@link SagaRequestHandlerAdvice}
 * ({@link SagaCompletionMode#AUTO}) or {@link SagaActionMessageHandler} /
 * {@link SagaOperations} for completion and compensation.
 *
 * @since 7.2
 */
public class SagaMessageHandler extends AbstractReplyProducingMessageHandler {

	private SagaPropagation propagation = SagaPropagation.REQUIRED;

	private SagaCompletionMode completionMode = SagaCompletionMode.AUTO;

	private @Nullable String compensationChannelName;

	private @Nullable String completionChannelName;

	private @Nullable Long timeout;

	private @Nullable SagaService sagaService;

	private @Nullable SagaOperations sagaOperations;

	/**
	 * Set the saga propagation mode. Defaults to {@link SagaPropagation#REQUIRED}.
	 * @param propagation the propagation.
	 */
	public void setPropagation(SagaPropagation propagation) {
		Assert.notNull(propagation, "'propagation' must not be null");
		this.propagation = propagation;
	}

	/**
	 * Record the completion mode associated with this endpoint.
	 * The handler itself does not auto-complete; see class-level Javadoc.
	 * @param completionMode the completion mode.
	 */
	public void setCompletionMode(SagaCompletionMode completionMode) {
		Assert.notNull(completionMode, "'completionMode' must not be null");
		this.completionMode = completionMode;
	}

	/**
	 * Set the channel bean name invoked if the saga is compensated.
	 * @param compensationChannelName the compensation channel name.
	 */
	public void setCompensationChannelName(@Nullable String compensationChannelName) {
		this.compensationChannelName = compensationChannelName;
	}

	/**
	 * Set the channel bean name invoked if the saga completes successfully.
	 * @param completionChannelName the completion channel name.
	 */
	public void setCompletionChannelName(@Nullable String completionChannelName) {
		this.completionChannelName = completionChannelName;
	}

	/**
	 * Set the saga timeout in milliseconds. After the timeout the saga is compensated
	 * unless it has already finished.
	 * @param timeout the timeout in milliseconds.
	 */
	public void setTimeout(@Nullable Long timeout) {
		this.timeout = timeout;
	}

	/**
	 * Set the saga coordinator. When omitted, the {@code sagaService} bean is used.
	 * @param sagaService the coordinator.
	 */
	public void setSagaService(@Nullable SagaService sagaService) {
		this.sagaService = sagaService;
	}

	/**
	 * Set the operations used for timeout compensation.
	 * @param sagaOperations the operations.
	 */
	public void setSagaOperations(@Nullable SagaOperations sagaOperations) {
		this.sagaOperations = sagaOperations;
	}

	public SagaPropagation getPropagation() {
		return this.propagation;
	}

	public SagaCompletionMode getCompletionMode() {
		return this.completionMode;
	}

	@Override
	public String getComponentType() {
		return "saga";
	}

	@Override
	public IntegrationPatternType getIntegrationPatternType() {
		return IntegrationPatternType.saga;
	}

	@Override
	protected void doInit() {
		if (this.sagaService == null) {
			this.sagaService = SagaSupport.resolveSagaService(getBeanFactory(), null);
		}
		if (this.sagaOperations == null) {
			this.sagaOperations = SagaSupport.resolveSagaOperations(getBeanFactory(), this.sagaService, null,
					getBeanFactory() instanceof org.springframework.context.ApplicationEventPublisher publisher
							? publisher : null,
					getMessageBuilderFactory());
		}
	}

	@Override
	protected Object handleRequestMessage(Message<?> requestMessage) {
		SagaService service = requiredService();
		SagaOperations operations = requiredOperations();
		SagaResolution resolution = service.resolve(SagaSupport.sagaIdFromMessage(requestMessage), this.propagation);
		if (resolution.skipped() || resolution.context() == null) {
			return requestMessage;
		}
		SagaContext context = resolution.context();
		SagaSynchronization.bind(context);
		try {
			Message<?> sagaMessage =
					SagaSupport.withSagaId(getMessageBuilderFactory(), requestMessage, context.getSagaId());
			if (SagaSupport.hasText(this.compensationChannelName) || SagaSupport.hasText(this.completionChannelName)) {
				service.addStep(context.getSagaId(),
						new SagaStep(this.compensationChannelName, this.completionChannelName, sagaMessage));
			}
			if (resolution.started()) {
				operations.notifyStarted(context);
				if (this.timeout != null && this.timeout > 0) {
					service.scheduleTimeout(context.getSagaId(), this.timeout, operations::compensate);
				}
			}
			return sagaMessage;
		}
		finally {
			SagaSynchronization.unbind();
		}
	}

	private SagaService requiredService() {
		Assert.state(this.sagaService != null, "SagaService has not been initialized");
		return this.sagaService;
	}

	private SagaOperations requiredOperations() {
		Assert.state(this.sagaOperations != null, "SagaOperations has not been initialized");
		return this.sagaOperations;
	}

}
