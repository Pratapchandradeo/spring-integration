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

import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.handler.advice.AbstractRequestHandlerAdvice;
import org.springframework.integration.support.AbstractIntegrationMessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * Request-handler advice that starts or joins a saga around a message handler.
 * When this invocation starts the saga and {@link SagaCompletionMode#AUTO} is
 * used, the saga is completed after a successful handler call. Any exception
 * compensates the saga.
 *
 * @since 7.2
 */
public class SagaRequestHandlerAdvice extends AbstractRequestHandlerAdvice {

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
	 * @return this advice.
	 */
	public SagaRequestHandlerAdvice setPropagation(SagaPropagation propagation) {
		Assert.notNull(propagation, "'propagation' must not be null");
		this.propagation = propagation;
		return this;
	}

	/**
	 * Set how the saga is completed. Defaults to {@link SagaCompletionMode#AUTO}.
	 * @param completionMode the completion mode.
	 * @return this advice.
	 */
	public SagaRequestHandlerAdvice setCompletionMode(SagaCompletionMode completionMode) {
		Assert.notNull(completionMode, "'completionMode' must not be null");
		this.completionMode = completionMode;
		return this;
	}

	/**
	 * Set the channel bean name invoked if the saga is compensated.
	 * @param compensationChannelName the compensation channel name.
	 * @return this advice.
	 */
	public SagaRequestHandlerAdvice setCompensationChannelName(@Nullable String compensationChannelName) {
		this.compensationChannelName = compensationChannelName;
		return this;
	}

	/**
	 * Set the channel bean name invoked if the saga completes successfully.
	 * @param completionChannelName the completion channel name.
	 * @return this advice.
	 */
	public SagaRequestHandlerAdvice setCompletionChannelName(@Nullable String completionChannelName) {
		this.completionChannelName = completionChannelName;
		return this;
	}

	/**
	 * Set the saga timeout in milliseconds, applied when this invocation starts the saga.
	 * @param timeout the timeout in milliseconds.
	 * @return this advice.
	 */
	public SagaRequestHandlerAdvice setTimeout(@Nullable Long timeout) {
		this.timeout = timeout;
		return this;
	}

	/**
	 * Set the saga coordinator. When omitted, the {@code sagaService} bean is used.
	 * @param sagaService the coordinator.
	 */
	public void setSagaService(@Nullable SagaService sagaService) {
		this.sagaService = sagaService;
	}

	/**
	 * Set the operations used to complete or compensate.
	 * @param sagaOperations the operations.
	 */
	public void setSagaOperations(@Nullable SagaOperations sagaOperations) {
		this.sagaOperations = sagaOperations;
	}

	@Override
	public String getComponentType() {
		return "saga-advice";
	}

	@Override
	protected void onInit() {
		super.onInit();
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
	protected @Nullable Object doInvoke(ExecutionCallback callback, Object target, Message<?> message) {
		SagaService service = requiredService();
		SagaOperations operations = requiredOperations();
		SagaResolution resolution = service.resolve(SagaSupport.sagaIdFromMessage(message), this.propagation);
		if (resolution.skipped() || resolution.context() == null) {
			return callback.execute();
		}
		SagaContext context = resolution.context();
		SagaSynchronization.bind(context);
		try {
			if (resolution.started()) {
				operations.notifyStarted(context);
				if (this.timeout != null && this.timeout > 0) {
					service.scheduleTimeout(context.getSagaId(), this.timeout, operations::compensate);
				}
			}
			Object result;
			try {
				result = callback.execute();
			}
			catch (RuntimeException ex) {
				operations.compensate(context.getSagaId());
				throw ex;
			}
			Message<?> stepMessage = stepMessage(message, result, context.getSagaId());
			if (SagaSupport.hasText(this.compensationChannelName) || SagaSupport.hasText(this.completionChannelName)) {
				service.addStep(context.getSagaId(),
						new SagaStep(this.compensationChannelName, this.completionChannelName, stepMessage));
			}
			if (resolution.started() && this.completionMode == SagaCompletionMode.AUTO) {
				operations.complete(context.getSagaId());
			}
			return enrichResult(message, result, context);
		}
		finally {
			SagaSynchronization.unbind();
		}
	}

	private Message<?> stepMessage(Message<?> request, @Nullable Object result, String sagaId) {
		if (result instanceof Message<?> resultMessage) {
			return SagaSupport.withSagaId(getMessageBuilderFactory(), resultMessage, sagaId);
		}
		return SagaSupport.withSagaId(getMessageBuilderFactory(), request, sagaId);
	}

	private @Nullable Object enrichResult(Message<?> request, @Nullable Object result, SagaContext context) {
		String sagaIdToPropagate = context.getSagaId();
		if (context.getParentSagaId() != null && this.completionMode == SagaCompletionMode.AUTO
				&& resolutionCompletedChild(context)) {
			sagaIdToPropagate = context.getParentSagaId();
		}
		if (result instanceof Message<?> resultMessage) {
			return SagaSupport.withSagaId(getMessageBuilderFactory(), resultMessage, sagaIdToPropagate);
		}
		if (result != null) {
			AbstractIntegrationMessageBuilder<?> builder = getMessageBuilderFactory().withPayload(result);
			builder.copyHeaders(request.getHeaders());
			builder.setHeader(IntegrationMessageHeaderAccessor.SAGA_ID, sagaIdToPropagate);
			return builder.build();
		}
		return null;
	}

	private boolean resolutionCompletedChild(SagaContext context) {
		return context.getStatus() == SagaStatus.COMPLETED;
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
