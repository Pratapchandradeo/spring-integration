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

package org.springframework.integration.dsl;

import java.time.Duration;

import org.jspecify.annotations.Nullable;
import reactor.util.function.Tuple2;

import org.springframework.integration.config.ConsumerEndpointFactoryBean;
import org.springframework.integration.saga.SagaCompletionMode;
import org.springframework.integration.saga.SagaMessageHandler;
import org.springframework.integration.saga.SagaOperations;
import org.springframework.integration.saga.SagaPropagation;
import org.springframework.integration.saga.SagaService;
import org.springframework.util.Assert;

/**
 * A {@link ConsumerEndpointSpec} for the {@link SagaMessageHandler}.
 *
 * @since 7.2
 */
public class SagaSpec extends ConsumerEndpointSpec<SagaSpec, SagaMessageHandler> {

	private SagaPropagation propagation = SagaPropagation.REQUIRED;

	private SagaCompletionMode completionMode = SagaCompletionMode.AUTO;

	private @Nullable String compensationChannelName;

	private @Nullable String completionChannelName;

	private @Nullable Long timeout;

	private @Nullable SagaService sagaService;

	private @Nullable SagaOperations sagaOperations;

	protected SagaSpec() {
	}

	/**
	 * Set the saga propagation mode.
	 * @param propagation the propagation.
	 * @return the spec.
	 */
	public SagaSpec propagation(SagaPropagation propagation) {
		Assert.notNull(propagation, "'propagation' must not be null");
		this.propagation = propagation;
		return this;
	}

	/**
	 * Set the completion mode recorded on the handler.
	 * @param completionMode the completion mode.
	 * @return the spec.
	 */
	public SagaSpec completionMode(SagaCompletionMode completionMode) {
		Assert.notNull(completionMode, "'completionMode' must not be null");
		this.completionMode = completionMode;
		return this;
	}

	/**
	 * Set the compensation channel bean name.
	 * @param compensationChannelName the compensation channel name.
	 * @return the spec.
	 */
	public SagaSpec compensation(String compensationChannelName) {
		Assert.hasText(compensationChannelName, "'compensationChannelName' must not be empty");
		this.compensationChannelName = compensationChannelName;
		return this;
	}

	/**
	 * Set the completion channel bean name.
	 * @param completionChannelName the completion channel name.
	 * @return the spec.
	 */
	public SagaSpec completion(String completionChannelName) {
		Assert.hasText(completionChannelName, "'completionChannelName' must not be empty");
		this.completionChannelName = completionChannelName;
		return this;
	}

	/**
	 * Set the saga timeout.
	 * @param timeout the timeout.
	 * @return the spec.
	 */
	public SagaSpec timeout(Duration timeout) {
		Assert.notNull(timeout, "'timeout' must not be null");
		Assert.isTrue(!timeout.isNegative() && !timeout.isZero(), "'timeout' must be positive");
		this.timeout = timeout.toMillis();
		return this;
	}

	/**
	 * Set the saga timeout in milliseconds.
	 * @param timeout the timeout in milliseconds.
	 * @return the spec.
	 */
	public SagaSpec timeout(long timeout) {
		Assert.isTrue(timeout > 0, "'timeout' must be positive");
		this.timeout = timeout;
		return this;
	}

	/**
	 * Set the saga coordinator.
	 * @param sagaService the coordinator.
	 * @return the spec.
	 */
	public SagaSpec sagaService(SagaService sagaService) {
		Assert.notNull(sagaService, "'sagaService' must not be null");
		this.sagaService = sagaService;
		return this;
	}

	/**
	 * Set the saga operations.
	 * @param sagaOperations the operations.
	 * @return the spec.
	 */
	public SagaSpec sagaOperations(SagaOperations sagaOperations) {
		Assert.notNull(sagaOperations, "'sagaOperations' must not be null");
		this.sagaOperations = sagaOperations;
		return this;
	}

	@Override
	public Tuple2<ConsumerEndpointFactoryBean, SagaMessageHandler> doGet() {
		this.handler = new SagaMessageHandler();
		this.handler.setPropagation(this.propagation);
		this.handler.setCompletionMode(this.completionMode);
		this.handler.setCompensationChannelName(this.compensationChannelName);
		this.handler.setCompletionChannelName(this.completionChannelName);
		this.handler.setTimeout(this.timeout);
		this.handler.setSagaService(this.sagaService);
		this.handler.setSagaOperations(this.sagaOperations);
		return super.doGet();
	}

}
