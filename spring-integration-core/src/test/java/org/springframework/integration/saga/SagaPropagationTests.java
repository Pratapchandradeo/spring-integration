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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * @since 7.2
 */
public class SagaPropagationTests {

	private InMemorySagaService sagaService;

	@BeforeEach
	void setup() {
		this.sagaService = new InMemorySagaService();
		this.sagaService.start();
	}

	@AfterEach
	void tearDown() {
		this.sagaService.stop();
	}

	@Test
	void requiredStartsWhenMissingAndJoinsWhenPresent() {
		SagaResolution started = this.sagaService.resolve(null, SagaPropagation.REQUIRED);
		assertThat(started.started()).isTrue();
		assertThat(started.skipped()).isFalse();
		assertThat(started.context()).isNotNull();

		SagaResolution joined = this.sagaService.resolve(started.context().getSagaId(), SagaPropagation.REQUIRED);
		assertThat(joined.started()).isFalse();
		assertThat(joined.context().getSagaId()).isEqualTo(started.context().getSagaId());
	}

	@Test
	void requiresNewAlwaysStartsChild() {
		SagaContext parent = this.sagaService.begin("parent", null);
		SagaResolution child = this.sagaService.resolve(parent.getSagaId(), SagaPropagation.REQUIRES_NEW);
		assertThat(child.started()).isTrue();
		assertThat(child.context().getSagaId()).isNotEqualTo(parent.getSagaId());
		assertThat(child.context().getParentSagaId()).isEqualTo(parent.getSagaId());
	}

	@Test
	void mandatoryFailsWithoutSaga() {
		assertThatExceptionOfType(SagaException.class)
				.isThrownBy(() -> this.sagaService.resolve(null, SagaPropagation.MANDATORY))
				.withMessageContaining("MANDATORY");
	}

	@Test
	void mandatoryJoinsExisting() {
		SagaContext existing = this.sagaService.begin("m1", null);
		SagaResolution resolution = this.sagaService.resolve("m1", SagaPropagation.MANDATORY);
		assertThat(resolution.started()).isFalse();
		assertThat(resolution.context()).isSameAs(existing);
	}

	@Test
	void supportsSkipsWhenMissingAndJoinsWhenPresent() {
		assertThat(this.sagaService.resolve(null, SagaPropagation.SUPPORTS).skipped()).isTrue();
		this.sagaService.begin("s1", null);
		SagaResolution joined = this.sagaService.resolve("s1", SagaPropagation.SUPPORTS);
		assertThat(joined.skipped()).isFalse();
		assertThat(joined.started()).isFalse();
	}

	@Test
	void notSupportedAlwaysSkips() {
		this.sagaService.begin("n1", null);
		assertThat(this.sagaService.resolve("n1", SagaPropagation.NOT_SUPPORTED).skipped()).isTrue();
	}

	@Test
	void neverFailsWhenSagaPresent() {
		this.sagaService.begin("v1", null);
		assertThatExceptionOfType(SagaException.class)
				.isThrownBy(() -> this.sagaService.resolve("v1", SagaPropagation.NEVER))
				.withMessageContaining("NEVER");
	}

	@Test
	void neverSkipsWhenMissing() {
		assertThat(this.sagaService.resolve(null, SagaPropagation.NEVER).skipped()).isTrue();
	}

}
