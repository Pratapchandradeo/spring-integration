/*
 * Copyright 2020-present the original author or authors.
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

package org.springframework.integration.util;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

import io.micrometer.context.ContextSnapshotFactory;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;
import reactor.util.context.ContextView;
import reactor.util.retry.Retry;

import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.StaticMessageHeaderAccessor;
import org.springframework.integration.acks.AckUtils;
import org.springframework.integration.core.MessageSource;
import org.springframework.integration.support.MutableMessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageHandler;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.SubscribableChannel;
import org.springframework.util.ClassUtils;

/**
 * Utilities for adapting integration components to/from reactive types.
 *
 * @author Artem Bilan
 * @author Pratap
 *
 * @since 5.3
 */
public final class IntegrationReactiveUtils {

	private static final Log LOGGER = LogFactory.getLog(IntegrationReactiveUtils.class);

	/**
	 * The subscriber context entry for {@link Flux#delayElements}
	 * from the {@link Mono#repeatWhenEmpty(java.util.function.Function)}.
	 */
	public static final String DELAY_WHEN_EMPTY_KEY = "DELAY_WHEN_EMPTY_KEY";

	/**
	 * A default delay before repeating an empty source {@link Mono} as 1 second {@link Duration}.
	 */
	public static final Duration DEFAULT_DELAY_WHEN_EMPTY = Duration.ofSeconds(1);

	/**
	 * Reactor subscriber-context key for a local {@code onNextDropped} hook.
	 * The constant on {@code reactor.core.publisher.Hooks} is not public.
	 */
	private static final String ON_NEXT_DROPPED_KEY = "reactor.onNextDropped.local";

	/**
	 * The indicator that {@code io.micrometer:context-propagation} library is on classpath.
	 * @since 6.2.5
	 */
	public static final boolean isContextPropagationPresent = ClassUtils.isPresent(
			"io.micrometer.context.ContextSnapshot", IntegrationReactiveUtils.class.getClassLoader());

	private static final @Nullable ContextSnapshotFactory CONTEXT_SNAPSHOT_FACTORY =
			isContextPropagationPresent ? ContextSnapshotFactory.builder().build() : null;

	private IntegrationReactiveUtils() {
	}

	/**
	 * Capture a Reactor {@link ContextView} from the current thread local state
	 * according to the {@link ContextSnapshotFactory} logic.
	 * If no {@code io.micrometer:context-propagation} library is on classpath,
	 * the {@link Context#empty()} is returned.
	 * @return the Reactor {@link ContextView} from the current thread local state or {@link Context#empty()}.
	 * @since 6.2.5
	 */
	public static ContextView captureReactorContext() {
		if (CONTEXT_SNAPSHOT_FACTORY == null) {
			return Context.empty();
		}

		return isContextPropagationPresent
				? CONTEXT_SNAPSHOT_FACTORY.captureAll().updateContext(Context.empty())
				: Context.empty();
	}

	/**
	 * Populate thread local variables from the provided Reactor {@link ContextView}
	 * according to the {@link ContextSnapshotFactory} logic.
	 * @param context the Reactor {@link ContextView} to populate from.
	 * @return the {@link io.micrometer.context.ContextSnapshot.Scope} as a {@link AutoCloseable}
	 * to not pollute the target classpath. Can be cast if necessary.
	 * Or null if there is no {@code io.micrometer:context-propagation} library is on classpath.
	 * @since 6.2.5
	 */
	public static @Nullable AutoCloseable setThreadLocalsFromReactorContext(ContextView context) {
		if (CONTEXT_SNAPSHOT_FACTORY == null) {
			return null;
		}
		return isContextPropagationPresent ? CONTEXT_SNAPSHOT_FACTORY.setThreadLocalsFrom(context) : null;
	}

	/**
	 * Wrap a provided {@link MessageSource} into a {@link Flux} for pulling messages on demand.
	 * When {@link MessageSource#receive()} returns {@code null}, the source {@link Mono}
	 * goes to the {@link Mono#repeatWhenEmpty} state and performs a {@code delay}
	 * based on the {@link #DELAY_WHEN_EMPTY_KEY} {@link Duration} entry in the subscriber context
	 * or falls back to 1-second duration.
	 * If a produced message has an
	 * {@link org.springframework.integration.IntegrationMessageHeaderAccessor#ACKNOWLEDGMENT_CALLBACK} header
	 * it is ack'ed in {@link Flux#doOnNext} after {@code subscribeOn} (past the cancel-drop window)
	 * and nack'ed in the {@link Mono#doOnError} or when an in-flight pull is discarded on cancel.
	 * If the subscription is cancelled after a value has already been pulled, that in-flight
	 * message is rescued: a {@link PollableChannel}-backed source is re-queued with a
	 * non-blocking {@code send(message, 0)} (falling back to nack if the send fails), and
	 * any other {@link MessageSource} is nack'd via its acknowledgment callback when present.
	 * @param messageSource the {@link MessageSource} to adapt.
	 * @param <T> the expected payload type.
	 * @return a {@link Flux} which pulls messages from the {@link MessageSource} on demand.
	 */
	@SuppressWarnings({"NullAway", "unchecked", "rawtypes"})
	public static <T> Flux<Message<T>> messageSourceToFlux(MessageSource<T> messageSource) {
		AtomicReference<Message<?>> lastRescued = new AtomicReference<>();
		AtomicReference<Message<T>> pending = new AtomicReference<>();
		Consumer<Message> rescueOnce = (message) -> {
			if (message != null && lastRescued.getAndSet(message) != message) {
				rescueUndeliveredMessage(messageSource, message);
			}
		};
		return Mono.
				<Message<T>>create((monoSink) -> {
					lastRescued.set(null);
					pending.set(null);
					AtomicBoolean cancelled = new AtomicBoolean();
					monoSink.onCancel(() -> {
						cancelled.set(true);
						Message<T> leftover = pending.getAndSet(null);
						if (leftover != null) {
							rescueOnce.accept(leftover);
						}
					});
					monoSink.onRequest((value) -> {
						Message<T> message = messageSource.receive();
						if (message == null) {
							monoSink.success();
							return;
						}
						pending.set(message);
						if (cancelled.get()) {
							Message<T> leftover = pending.getAndSet(null);
							if (leftover != null) {
								rescueOnce.accept(leftover);
							}
							return;
						}
						monoSink.success(message);
					});
				})
				.doOnError(MessagingException.class,
						(ex) -> {
							Message<?> failedMessage = ex.getFailedMessage();
							if (failedMessage != null) {
								AckUtils.autoNack(StaticMessageHeaderAccessor.getAcknowledgmentCallback(failedMessage));
							}
							LOGGER.error("Error from Flux for : " + messageSource, ex);
						})
				.doOnDiscard(Message.class, (message) -> {
					if (pending.compareAndSet((Message<T>) message, null)) {
						rescueOnce.accept(message);
					}
				})
				.contextWrite((ctx) ->
						ctx.put(ON_NEXT_DROPPED_KEY, (Consumer<Object>) (dropped) -> {
							if (dropped instanceof Message<?> droppedMessage
									&& pending.compareAndSet((Message<T>) droppedMessage, null)) {
								rescueOnce.accept(droppedMessage);
							}
						}))
				.subscribeOn(Schedulers.single())
				.doOnNext((message) -> {
					pending.compareAndSet(message, null);
					AckUtils.autoAck(StaticMessageHeaderAccessor.getAcknowledgmentCallback(message));
				})
				.repeatWhenEmpty((repeat) ->
						repeat.flatMap((increment) ->
								Mono.deferContextual(ctx ->
										Mono.delay(ctx.getOrDefault(DELAY_WHEN_EMPTY_KEY,
												DEFAULT_DELAY_WHEN_EMPTY)))))
				.repeat()
				.retryWhen(Retry.indefinitely().filter(MessagingException.class::isInstance));
	}

	/**
	 * Adapt a provided {@link MessageChannel} into a {@link Flux} source:
	 * - a {@link org.springframework.integration.channel.FluxMessageChannel}
	 * is returned as is because it is already a {@link Publisher};
	 * - a {@link SubscribableChannel} is subscribed with a {@link MessageHandler}
	 * for the {@link Sinks.Many#tryEmitNext(Object)} which is returned from this method;
	 * - a {@link PollableChannel} is adapted to a {@link MessageSource} that can re-queue
	 * an in-flight message if the reactive subscription is cancelled after {@code receive(0)},
	 * and reuses {@link #messageSourceToFlux(MessageSource)}.
	 * @param messageChannel the {@link MessageChannel} to adapt.
	 * @param <T> the expected payload type.
	 * @return a {@link Flux} which uses a provided {@link MessageChannel} as a source for events to publish.
	 */
	@SuppressWarnings("unchecked")
	public static <T> Flux<Message<T>> messageChannelToFlux(MessageChannel messageChannel) {
		if (messageChannel instanceof Publisher) {
			return Flux.from((Publisher<Message<T>>) messageChannel);
		}
		else if (messageChannel instanceof SubscribableChannel) {
			return adaptSubscribableChannelToPublisher((SubscribableChannel) messageChannel);
		}
		else if (messageChannel instanceof PollableChannel pollableChannel) {
			return messageSourceToFlux(new PollableChannelMessageSource<>(pollableChannel));
		}
		else {
			throw new IllegalArgumentException("The 'messageChannel' must be an instance of Publisher, " +
					"SubscribableChannel or PollableChannel, not: " + messageChannel);
		}
	}

	@SuppressWarnings("unchecked")
	private static <T> Flux<Message<T>> adaptSubscribableChannelToPublisher(SubscribableChannel inputChannel) {
		return Flux.defer(() -> {
			Sinks.Many<Message<T>> sink = Sinks.many().unicast().onBackpressureError();
			MessageHandler messageHandler = (message) -> {
				Message<?> messageToEmit = message;
				ContextView contextView = IntegrationReactiveUtils.captureReactorContext();
				if (!contextView.isEmpty()) {
					messageToEmit = MutableMessageBuilder.fromMessage(message)
							.setHeader(IntegrationMessageHeaderAccessor.REACTOR_CONTEXT, contextView)
							.build();
				}
				while (true) {
					switch (sink.tryEmitNext((Message<T>) messageToEmit)) {
						case FAIL_NON_SERIALIZED:
						case FAIL_OVERFLOW:
							LockSupport.parkNanos(1000); // NOSONAR
							break;
						case FAIL_ZERO_SUBSCRIBER:
							throw new IllegalStateException("The [" + sink +
									"] doesn't have subscribers to accept messages");
						case FAIL_TERMINATED:
						case FAIL_CANCELLED:
							throw new IllegalStateException("Cannot emit messages into the cancelled " +
									"or terminated sink for message channel: " + inputChannel);
						default:
							return;
					}
				}
			};
			inputChannel.subscribe(messageHandler);
			return sink.asFlux()
					.doOnCancel(() -> inputChannel.unsubscribe(messageHandler));
		});
	}

	private static <T> void rescueUndeliveredMessage(MessageSource<T> messageSource, Message<?> message) {
		if (messageSource instanceof PollableChannelMessageSource<?> pollableSource) {
			try {
				if (pollableSource.requeue(message)) {
					return;
				}
			}
			catch (RuntimeException ex) {
				LOGGER.warn("Failed to re-queue undelivered message after reactive cancel: " + message, ex);
			}
		}
		AckUtils.autoNack(StaticMessageHeaderAccessor.getAcknowledgmentCallback(message));
	}

	private static final class PollableChannelMessageSource<T> implements MessageSource<T> {

		private final PollableChannel channel;

		PollableChannelMessageSource(PollableChannel channel) {
			this.channel = channel;
		}

		@Override
		@SuppressWarnings("unchecked")
		public @Nullable Message<T> receive() {
			return (Message<T>) this.channel.receive(0);
		}

		boolean requeue(Message<?> message) {
			return this.channel.send(message, 0);
		}

	}

}
