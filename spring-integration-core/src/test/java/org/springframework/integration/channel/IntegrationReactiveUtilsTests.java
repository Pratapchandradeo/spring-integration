/*
 * Copyright 2019-present the original author or authors.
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

package org.springframework.integration.channel;

import java.time.Duration;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.util.concurrent.Queues;

import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.acks.AcknowledgmentCallback;
import org.springframework.integration.acks.AcknowledgmentCallback.Status;
import org.springframework.integration.core.MessageSource;
import org.springframework.integration.util.IntegrationReactiveUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.messaging.support.MessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * @author Sergei Egorov
 * @author Artem Bilan
 * @author Pratap
 *
 * @since 5.1.9
 */
class IntegrationReactiveUtilsTests {

	private static final Scheduler SCHEDULER = Schedulers.boundedElastic();

	@AfterAll
	static void tearDown() {
		SCHEDULER.dispose();
	}

	@Test
	void testBackpressureWithSubscribableChannel() {
		Disposable.Composite compositeDisposable = Disposables.composite();
		try {
			DirectChannel channel = new DirectChannel();
			int initialRequest = 10;
			StepVerifier.create(IntegrationReactiveUtils.messageChannelToFlux(channel), initialRequest)
					.expectSubscription()
					.then(() -> {
						compositeDisposable.add(
								SCHEDULER.schedule(() -> {
									while (true) {
										if (channel.getSubscriberCount() > 0) {
											channel.send(new GenericMessage<>("foo"));
										}
									}
								})
						);
					})
					.expectNextCount(initialRequest)
					.expectNoEvent(Duration.ofMillis(100))
					.thenCancel()
					.verify(Duration.ofSeconds(1));
		}
		finally {
			compositeDisposable.dispose();
		}
	}

	@Test
	void testOverproducingWithSubscribableChannel() {
		DirectChannel channel = new DirectChannel();

		Disposable.Composite compositeDisposable = Disposables.composite();
		AtomicInteger sendCount = new AtomicInteger();
		try {
			int initialRequest = 10;
			StepVerifier.create(IntegrationReactiveUtils.messageChannelToFlux(channel), initialRequest)
					.expectSubscription()
					.then(() ->
							compositeDisposable.add(
									SCHEDULER.schedule(() -> {
										while (true) {
											if (channel.getSubscriberCount() > 0) {
												channel.send(new GenericMessage<>("foo"));
												sendCount.incrementAndGet();
											}
										}
									})
							))
					.expectNextCount(initialRequest)
					.thenAwait(Duration.ofMillis(100))
					.thenCancel()
					.verify(Duration.ofSeconds(1));
		}
		finally {
			compositeDisposable.dispose();
		}

		assertThat(sendCount.get())
				.as("produced")
				.isLessThanOrEqualTo(Queues.SMALL_BUFFER_SIZE);
	}

	@Test
	void testPublisherPayloadWithNullChannel() throws InterruptedException {
		NullChannel nullChannel = new NullChannel();
		CountDownLatch publisherSubscribed = new CountDownLatch(1);
		Mono<Object> mono = Mono.empty().doOnSubscribe((s) -> publisherSubscribed.countDown());
		nullChannel.send(new GenericMessage<>(mono));
		assertThat(publisherSubscribed.await(10, TimeUnit.SECONDS)).isTrue();
	}

	@Test
	void testRetryOnMessagingExceptionOnly() {
		AtomicInteger retryAttempts = new AtomicInteger(3);
		AtomicReference<Throwable> finalException = new AtomicReference<>();
		MessageSource<?> messageSource =
				() -> {
					if (retryAttempts.getAndDecrement() > 0) {
						throw new MessagingException("retryable MessagingException");
					}
					else {
						throw new RuntimeException("non-retryable RuntimeException");
					}
				};

		StepVerifier.create(IntegrationReactiveUtils.messageSourceToFlux(messageSource).doOnError(finalException::set))
				.expectSubscription()
				.expectErrorMessage("non-retryable RuntimeException")
				.verify(Duration.ofSeconds(1));

		assertThat(retryAttempts.get()).isEqualTo(-1);
		assertThat(finalException.get()).hasMessage("non-retryable RuntimeException");
	}

	@Test
	void pollableChannelDoesNotLoseMessageOnCancelAfterStop() {
		int iterations = 300;
		int stealCount = 0;
		for (int iteration = 0; iteration < iterations; iteration++) {
			QueueChannel channel = new QueueChannel();
			Disposable disposable =
					IntegrationReactiveUtils.<String>messageChannelToFlux(channel)
							.contextWrite((ctx) ->
									ctx.put(IntegrationReactiveUtils.DELAY_WHEN_EMPTY_KEY, Duration.ofMillis(1)))
							.subscribe();

			Message<?> first = new GenericMessage<>("first-" + iteration);
			channel.send(first);
			await().atMost(Duration.ofSeconds(2)).until(() -> channel.getQueueSize() == 0);

			disposable.dispose();
			channel.send(new GenericMessage<>("bait-" + iteration));
			for (int spin = 0; spin < 20000 && channel.getQueueSize() > 0; spin++) {
				// give a concurrent late receive(0) a chance to steal the bait
			}
			if (channel.getQueueSize() == 0) {
				try {
					await().pollInterval(Duration.ofMillis(1))
							.atMost(Duration.ofMillis(200))
							.until(() -> channel.getQueueSize() > 0);
				}
				catch (org.awaitility.core.ConditionTimeoutException ex) {
					stealCount++;
				}
			}
			if (channel.getQueueSize() > 0) {
				assertThat(channel.getQueueSize()).as("cancel rescue must not duplicate").isEqualTo(1);
			}
		}
		assertThat(stealCount).as("messages silently lost on cancel").isZero();
	}

	@Test
	void messageSourceNacksWhenValueIsDiscardedOnCancel() {
		int iterations = 300;
		int lostWithoutNack = 0;
		for (int iteration = 0; iteration < iterations; iteration++) {
			ConcurrentLinkedQueue<Message<String>> queue = new ConcurrentLinkedQueue<>();
			AtomicReference<Status> baitStatus = new AtomicReference<>();
			MessageSource<String> messageSource = queue::poll;
			Disposable disposable =
					IntegrationReactiveUtils.messageSourceToFlux(messageSource)
							.contextWrite((ctx) ->
									ctx.put(IntegrationReactiveUtils.DELAY_WHEN_EMPTY_KEY, Duration.ofMillis(1)))
							.subscribe();

			queue.add(new GenericMessage<>("first-" + iteration));
			await().atMost(Duration.ofSeconds(2)).until(queue::isEmpty);

			disposable.dispose();
			Message<String> bait =
					MessageBuilder.withPayload("bait-" + iteration)
							.setHeader(IntegrationMessageHeaderAccessor.ACKNOWLEDGMENT_CALLBACK,
									new TrackingAcknowledgmentCallback(baitStatus))
							.build();
			queue.add(bait);
			for (int spin = 0; spin < 20000 && queue.peek() != null; spin++) {
				// give a concurrent late receive() a chance to steal the bait
			}
			if (queue.peek() == null && baitStatus.get() != Status.REJECT) {
				try {
					await().pollInterval(Duration.ofMillis(1))
							.atMost(Duration.ofMillis(200))
							.until(() -> baitStatus.get() == Status.REJECT);
				}
				catch (org.awaitility.core.ConditionTimeoutException ex) {
					lostWithoutNack++;
				}
			}
		}
		assertThat(lostWithoutNack).as("MessageSource values lost without nack").isZero();
	}

	@Test
	void pollableChannelNacksWhenRequeueFails() {
		int iterations = 300;
		int lostWithoutNack = 0;
		for (int iteration = 0; iteration < iterations; iteration++) {
			AtomicReference<Message<?>> slot = new AtomicReference<>();
			AtomicReference<Status> baitStatus = new AtomicReference<>();
			AtomicBoolean rejectSend = new AtomicBoolean();
			PollableChannel channel = new PollableChannel() {

				@Override
				public boolean send(Message<?> message, long timeout) {
					return !rejectSend.get() && slot.compareAndSet(null, message);
				}

				@Override
				public boolean send(Message<?> message) {
					return send(message, -1);
				}

				@Override
				public Message<?> receive(long timeout) {
					return slot.getAndSet(null);
				}

				@Override
				public Message<?> receive() {
					return receive(-1);
				}

			};

			Disposable disposable =
					IntegrationReactiveUtils.messageChannelToFlux(channel)
							.contextWrite((ctx) ->
									ctx.put(IntegrationReactiveUtils.DELAY_WHEN_EMPTY_KEY, Duration.ofMillis(1)))
							.subscribe();

			assertThat(channel.send(new GenericMessage<>("first-" + iteration))).isTrue();
			await().atMost(Duration.ofSeconds(2)).until(() -> slot.get() == null);

			disposable.dispose();
			rejectSend.set(true);
			Message<?> bait =
					MessageBuilder.withPayload("bait-" + iteration)
							.setHeader(IntegrationMessageHeaderAccessor.ACKNOWLEDGMENT_CALLBACK,
									new TrackingAcknowledgmentCallback(baitStatus))
							.build();
			slot.set(bait);
			for (int spin = 0; spin < 20000 && slot.get() != null; spin++) {
				// steal window: receive() then failed re-queue
			}
			if (slot.get() == null && baitStatus.get() != Status.REJECT) {
				try {
					await().pollInterval(Duration.ofMillis(1))
							.atMost(Duration.ofMillis(200))
							.until(() -> baitStatus.get() == Status.REJECT);
				}
				catch (org.awaitility.core.ConditionTimeoutException ex) {
					lostWithoutNack++;
				}
			}
		}
		assertThat(lostWithoutNack).as("failed re-queue steals lost without nack").isZero();
	}

	@Test
	void messageSourceAcksOnSuccessfulDelivery() {
		AtomicReference<Status> ackStatus = new AtomicReference<>();
		AtomicReference<Message<String>> once = new AtomicReference<>();
		Message<String> testMessage =
				MessageBuilder.withPayload("ok")
						.setHeader(IntegrationMessageHeaderAccessor.ACKNOWLEDGMENT_CALLBACK,
								new TrackingAcknowledgmentCallback(ackStatus))
						.build();
		once.set(testMessage);

		StepVerifier.create(IntegrationReactiveUtils.messageSourceToFlux(() -> once.getAndSet(null)))
				.expectNext(testMessage)
				.thenCancel()
				.verify(Duration.ofSeconds(5));

		assertThat(ackStatus.get()).isEqualTo(Status.ACCEPT);
	}

	@Test
	void filterDoesNotRequeuePollableMessage() {
		QueueChannel channel = new QueueChannel();
		Message<String> testMessage = new GenericMessage<>("filtered");
		channel.send(testMessage);

		StepVerifier.create(
						IntegrationReactiveUtils.<String>messageChannelToFlux(channel)
								.contextWrite((ctx) ->
										ctx.put(IntegrationReactiveUtils.DELAY_WHEN_EMPTY_KEY, Duration.ofMillis(1)))
								.filter((message) -> false))
				.expectSubscription()
				.expectNoEvent(Duration.ofMillis(100))
				.thenCancel()
				.verify(Duration.ofSeconds(5));

		assertThat(channel.getQueueSize()).isZero();
	}

	@Test
	void pollableChannelDeliversAndDoesNotRequeueOnSuccess() {
		QueueChannel channel = new QueueChannel();
		Message<String> testMessage = new GenericMessage<>("ok");
		channel.send(testMessage);

		StepVerifier.create(
						IntegrationReactiveUtils.<String>messageChannelToFlux(channel)
								.contextWrite((ctx) ->
										ctx.put(IntegrationReactiveUtils.DELAY_WHEN_EMPTY_KEY, Duration.ofMillis(1))))
				.expectNext(testMessage)
				.thenCancel()
				.verify(Duration.ofSeconds(5));

		assertThat(channel.getQueueSize()).isZero();
	}

	@Test
	void messageSourceWithoutAckDoesNotFailOnCancel() {
		MessageSource<String> messageSource = () -> new GenericMessage<>("no-ack");
		Disposable disposable = IntegrationReactiveUtils.messageSourceToFlux(messageSource).subscribe();
		disposable.dispose();
		assertThat(disposable.isDisposed()).isTrue();
	}

	private static final class TrackingAcknowledgmentCallback implements AcknowledgmentCallback {

		private final AtomicReference<Status> status;

		private final AtomicBoolean acknowledged = new AtomicBoolean();

		TrackingAcknowledgmentCallback(AtomicReference<Status> status) {
			this.status = status;
		}

		@Override
		public void acknowledge(Status status) {
			this.status.set(status);
			this.acknowledged.set(true);
		}

		@Override
		public boolean isAcknowledged() {
			return this.acknowledged.get();
		}

	}

}
