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

import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * Handler that completes or compensates the saga identified by the inbound
 * {@code sagaId} header and then forwards the message.
 *
 * @since 7.2
 */
public class SagaActionMessageHandler extends AbstractReplyProducingMessageHandler {

	private final SagaAction action;

	private @Nullable SagaService sagaService;

	private @Nullable SagaOperations sagaOperations;

	/**
	 * Construct a handler for the given action.
	 * @param action the action to perform.
	 */
	public SagaActionMessageHandler(SagaAction action) {
		Assert.notNull(action, "'action' must not be null");
		this.action = action;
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
		return "saga-action";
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
	protected Object handleRequestMessage(Message<?> message) {
		SagaOperations operations = this.sagaOperations;
		Assert.state(operations != null, "SagaOperations has not been initialized");
		if (this.action == SagaAction.COMPLETE) {
			operations.complete(message);
		}
		else {
			operations.compensate(message);
		}
		return message;
	}

}
