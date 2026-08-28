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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * @since 7.2
 */
public class InMemorySagaServiceTests {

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
	void beginGeneratesIdAndStoresPendingContext() {
		SagaContext context = this.sagaService.begin(null, null);
		assertThat(context.getSagaId()).isNotBlank();
		assertThat(context.getStatus()).isEqualTo(SagaStatus.PENDING);
		assertThat(this.sagaService.get(context.getSagaId())).isSameAs(context);
	}

	@Test
	void beginWithExplicitIdAndParent() {
		SagaContext context = this.sagaService.begin("order-1", "parent-1");
		assertThat(context.getSagaId()).isEqualTo("order-1");
		assertThat(context.getParentSagaId()).isEqualTo("parent-1");
	}

	@Test
	void beginDuplicateIdFails() {
		this.sagaService.begin("dup", null);
		assertThatExceptionOfType(SagaException.class)
				.isThrownBy(() -> this.sagaService.begin("dup", null))
				.withMessageContaining("already exists");
	}

	@Test
	void completeTransitionsStatus() {
		SagaContext context = this.sagaService.begin("c1", null);
		SagaContext completed = this.sagaService.complete("c1");
		assertThat(completed.getStatus()).isEqualTo(SagaStatus.COMPLETED);
		assertThat(this.sagaService.get("c1").getStatus()).isEqualTo(SagaStatus.COMPLETED);
		assertThat(context.getSagaId()).isEqualTo("c1");
	}

	@Test
	void completeWhenNotPendingFails() {
		this.sagaService.begin("c2", null);
		this.sagaService.complete("c2");
		assertThatExceptionOfType(SagaException.class)
				.isThrownBy(() -> this.sagaService.complete("c2"));
	}

	@Test
	void compensateReturnsStepsInReverseOrder() {
		this.sagaService.begin("comp", null);
		this.sagaService.addStep("comp", new SagaStep("cancelA", null, new GenericMessage<>("a")));
		this.sagaService.addStep("comp", new SagaStep("cancelB", null, new GenericMessage<>("b")));
		List<SagaStep> steps = this.sagaService.compensate("comp");
		assertThat(steps).extracting(step -> (String) step.getMessage().getPayload()).containsExactly("b", "a");
		assertThat(this.sagaService.get("comp").getStatus()).isEqualTo(SagaStatus.COMPENSATING);
		this.sagaService.markCompensated("comp");
		assertThat(this.sagaService.get("comp").getStatus()).isEqualTo(SagaStatus.COMPENSATED);
		assertThat(this.sagaService.compensate("comp")).isEmpty();
	}

	@Test
	void compensateUnknownSagaFails() {
		assertThatExceptionOfType(SagaException.class)
				.isThrownBy(() -> this.sagaService.compensate("missing"));
	}

	@Test
	void markFailedAndRemove() {
		this.sagaService.begin("f1", null);
		this.sagaService.markFailed("f1");
		assertThat(this.sagaService.get("f1").getStatus()).isEqualTo(SagaStatus.FAILED);
		this.sagaService.remove("f1");
		assertThat(this.sagaService.get("f1")).isNull();
	}

	@Test
	void timeoutFiresOnlyWhilePending() throws Exception {
		this.sagaService.begin("t1", null);
		CountDownLatch latch = new CountDownLatch(1);
		AtomicReference<String> timedOut = new AtomicReference<>();
		this.sagaService.scheduleTimeout("t1", 50, (id) -> {
			timedOut.set(id);
			latch.countDown();
		});
		assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
		assertThat(timedOut.get()).isEqualTo("t1");
	}

	@Test
	void timeoutIsCancelledOnComplete() throws Exception {
		this.sagaService.begin("t2", null);
		CountDownLatch latch = new CountDownLatch(1);
		this.sagaService.scheduleTimeout("t2", 100, (id) -> latch.countDown());
		this.sagaService.complete("t2");
		assertThat(latch.await(300, TimeUnit.MILLISECONDS)).isFalse();
	}

	@Test
	void timeoutAfterCompleteDoesNotCompensateOrThrow() throws Exception {
		this.sagaService.begin("race", null);
		this.sagaService.addStep("race", new SagaStep(null, null, new GenericMessage<>("payload")));
		CountDownLatch latch = new CountDownLatch(1);
		AtomicReference<Throwable> error = new AtomicReference<>();
		this.sagaService.complete("race");
		this.sagaService.scheduleTimeout("race", 20, (id) -> {
			try {
				this.sagaService.compensate(id);
			}
			catch (RuntimeException ex) {
				error.set(ex);
			}
			finally {
				latch.countDown();
			}
		});
		assertThat(latch.await(300, TimeUnit.MILLISECONDS)).isFalse();
		assertThat(error.get()).isNull();
		assertThat(this.sagaService.get("race").getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	@Test
	void completeThenTimeoutCallbackIsSkipped() throws Exception {
		this.sagaService.begin("race2", null);
		CountDownLatch latch = new CountDownLatch(1);
		AtomicReference<Throwable> error = new AtomicReference<>();
		this.sagaService.scheduleTimeout("race2", 20, (id) -> {
			try {
				this.sagaService.compensate(id);
			}
			catch (RuntimeException ex) {
				error.set(ex);
			}
			finally {
				latch.countDown();
			}
		});
		this.sagaService.complete("race2");
		assertThat(latch.await(200, TimeUnit.MILLISECONDS)).isFalse();
		assertThat(error.get()).isNull();
		assertThat(this.sagaService.get("race2").getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	@Test
	void compensateAfterCompleteIsNoOp() {
		this.sagaService.begin("done", null);
		this.sagaService.addStep("done", new SagaStep("cancel", null, new GenericMessage<>("x")));
		this.sagaService.complete("done");
		assertThat(this.sagaService.compensate("done")).isEmpty();
		assertThat(this.sagaService.get("done").getStatus()).isEqualTo(SagaStatus.COMPLETED);
	}

	@Test
	void startAfterStopRecreatesSchedulerAndAcceptsTimeouts() throws Exception {
		this.sagaService.begin("old", null);
		this.sagaService.stop();
		assertThat(this.sagaService.isRunning()).isFalse();
		assertThat(this.sagaService.get("old")).isNull();

		this.sagaService.start();
		assertThat(this.sagaService.isRunning()).isTrue();
		this.sagaService.begin("new", null);
		CountDownLatch latch = new CountDownLatch(1);
		this.sagaService.scheduleTimeout("new", 20, (id) -> latch.countDown());
		assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
		assertThat(this.sagaService.get("new").getStatus()).isEqualTo(SagaStatus.PENDING);
	}

	@Test
	void scheduleTimeoutWhenStoppedFails() {
		this.sagaService.begin("stopped", null);
		this.sagaService.stop();
		assertThatExceptionOfType(SagaException.class)
				.isThrownBy(() -> this.sagaService.scheduleTimeout("stopped", 50, (id) -> { }))
				.withMessageContaining("not running");
	}

	@Test
	void stopIsIdempotentAndStartWorksAfterDoubleStop() {
		this.sagaService.stop();
		this.sagaService.stop();
		this.sagaService.start();
		SagaContext context = this.sagaService.begin("after-double-stop", null);
		assertThat(context.getStatus()).isEqualTo(SagaStatus.PENDING);
	}

}
