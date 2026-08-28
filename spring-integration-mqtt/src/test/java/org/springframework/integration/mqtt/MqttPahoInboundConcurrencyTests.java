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

package org.springframework.integration.mqtt;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.mqtt.inbound.MqttPahoMessageDrivenChannelAdapter;
import org.springframework.integration.mqtt.outbound.MqttPahoMessageHandler;
import org.springframework.integration.mqtt.support.MqttHeaders;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Contract tests for inbound MQTT concurrency (GH-2720).
 * Default {@code concurrency == 1} stays single-threaded; {@code concurrency > 1}
 * partitions topics across Paho clients so handlers can overlap.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class MqttPahoInboundConcurrencyTests implements MosquittoContainerTest {

	private static final long QUIESCENT_TIMEOUT = 1;

	private static final long DISCONNECT_COMPLETION_TIMEOUT = 1L;

	private static ThreadPoolTaskScheduler taskScheduler;

	@BeforeAll
	static void setup() {
		taskScheduler = new ThreadPoolTaskScheduler();
		taskScheduler.initialize();
	}

	@AfterAll
	static void teardown() {
		taskScheduler.destroy();
	}

	@Test
	void singleAdapterDeliversEveryTopicOnTheSamePahoCallbackThread() throws Exception {
		String topicA = "si-conc-a";
		String topicB = "si-conc-b";
		String topicC = "si-conc-c";
		int expected = 6;

		CountDownLatch delivered = new CountDownLatch(expected);
		Set<String> deliveryThreads = ConcurrentHashMap.newKeySet();
		Set<String> topicsSeen = ConcurrentHashMap.newKeySet();
		AtomicInteger inFlight = new AtomicInteger();
		AtomicInteger maxInFlight = new AtomicInteger();

		MqttPahoMessageDrivenChannelAdapter inbound =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-single-in", topicA, topicB, topicC);
		DirectChannel output = new DirectChannel();
		output.subscribe((message) -> {
			int current = inFlight.incrementAndGet();
			maxInFlight.accumulateAndGet(current, Math::max);
			deliveryThreads.add(Thread.currentThread().getName());
			topicsSeen.add(message.getHeaders().get(MqttHeaders.RECEIVED_TOPIC, String.class));
			try {
				// Give other topics a chance to overlap if Paho were concurrent.
				Thread.sleep(75);
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
			}
			finally {
				inFlight.decrementAndGet();
				delivered.countDown();
			}
		});
		initializeInboundAdapter(inbound, output);
		inbound.afterPropertiesSet();
		inbound.start();

		MqttPahoMessageHandler outbound = outbound("si-conc-single-out");
		try {
			outbound.handleMessage(message("a1", topicA));
			outbound.handleMessage(message("b1", topicB));
			outbound.handleMessage(message("c1", topicC));
			outbound.handleMessage(message("a2", topicA));
			outbound.handleMessage(message("b2", topicB));
			outbound.handleMessage(message("c2", topicC));

			assertThat(delivered.await(20, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			inbound.stop();
			outbound.stop();
		}

		assertThat(topicsSeen).containsExactlyInAnyOrder(topicA, topicB, topicC);
		assertThat(deliveryThreads)
				.as("one adapter must not fan out topic delivery across threads")
				.hasSize(1);
		assertThat(deliveryThreads.iterator().next())
				.as("deliveries must stay on Paho CommsCallback")
				.startsWith("MQTT Call:");
		assertThat(maxInFlight.get())
				.as("messageArrived must be serialized on the callback thread")
				.isEqualTo(1);
	}

	@Test
	void blockingHandlerOnSingleAdapterPreventsLaterTopicDelivery() throws Exception {
		String topicA = "si-conc-block-a";
		String topicB = "si-conc-block-b";

		CountDownLatch firstArrived = new CountDownLatch(1);
		CountDownLatch releaseFirst = new CountDownLatch(1);
		CountDownLatch secondArrived = new CountDownLatch(1);
		AtomicReference<String> firstThread = new AtomicReference<>();
		AtomicReference<String> secondThread = new AtomicReference<>();

		MqttPahoMessageDrivenChannelAdapter inbound =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-block-in", topicA, topicB);
		DirectChannel output = new DirectChannel();
		output.subscribe((message) -> {
			String topic = message.getHeaders().get(MqttHeaders.RECEIVED_TOPIC, String.class);
			if (topicA.equals(topic)) {
				firstThread.set(Thread.currentThread().getName());
				firstArrived.countDown();
				await(releaseFirst);
			}
			else {
				secondThread.set(Thread.currentThread().getName());
				secondArrived.countDown();
			}
		});
		initializeInboundAdapter(inbound, output);
		inbound.afterPropertiesSet();
		inbound.start();

		MqttPahoMessageHandler outbound = outbound("si-conc-block-out");
		try {
			outbound.handleMessage(message("first", topicA));
			assertThat(firstArrived.await(20, TimeUnit.SECONDS)).isTrue();

			outbound.handleMessage(message("second", topicB));
			assertThat(secondArrived.await(400, TimeUnit.MILLISECONDS))
					.as("a blocked Paho callback must not deliver another topic")
					.isFalse();

			releaseFirst.countDown();
			assertThat(secondArrived.await(20, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			releaseFirst.countDown();
			inbound.stop();
			outbound.stop();
		}

		assertThat(firstThread.get()).isEqualTo(secondThread.get());
		assertThat(firstThread.get()).startsWith("MQTT Call:");
	}

	@Test
	void concurrencyThreeDeliversPartitionedTopicsOnDistinctCallbackThreads() throws Exception {
		String topicA = "si-conc-part-a";
		String topicB = "si-conc-part-b";
		String topicC = "si-conc-part-c";
		int expected = 6;

		CountDownLatch delivered = new CountDownLatch(expected);
		Set<String> deliveryThreads = ConcurrentHashMap.newKeySet();
		Set<String> topicsSeen = ConcurrentHashMap.newKeySet();
		AtomicInteger inFlight = new AtomicInteger();
		AtomicInteger maxInFlight = new AtomicInteger();

		MqttPahoMessageDrivenChannelAdapter inbound =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-part-in", topicA, topicB, topicC);
		inbound.setConcurrency(3);
		DirectChannel output = new DirectChannel();
		output.subscribe((message) -> {
			int current = inFlight.incrementAndGet();
			maxInFlight.accumulateAndGet(current, Math::max);
			deliveryThreads.add(Thread.currentThread().getName());
			topicsSeen.add(message.getHeaders().get(MqttHeaders.RECEIVED_TOPIC, String.class));
			try {
				Thread.sleep(75);
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
			}
			finally {
				inFlight.decrementAndGet();
				delivered.countDown();
			}
		});
		initializeInboundAdapter(inbound, output);
		inbound.afterPropertiesSet();
		inbound.start();

		MqttPahoMessageHandler outbound = outbound("si-conc-part-out");
		try {
			outbound.handleMessage(message("a1", topicA));
			outbound.handleMessage(message("b1", topicB));
			outbound.handleMessage(message("c1", topicC));
			outbound.handleMessage(message("a2", topicA));
			outbound.handleMessage(message("b2", topicB));
			outbound.handleMessage(message("c2", topicC));

			assertThat(delivered.await(20, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			inbound.stop();
			outbound.stop();
		}

		assertThat(topicsSeen).containsExactlyInAnyOrder(topicA, topicB, topicC);
		assertThat(deliveryThreads)
				.as("partitioned topics must be delivered on distinct Paho callback threads")
				.hasSize(3);
		assertThat(deliveryThreads).allMatch((name) -> name.startsWith("MQTT Call:"));
		assertThat(maxInFlight.get())
				.as("handlers on different workers must overlap")
				.isEqualTo(3);
	}

	@Test
	void concurrencyTwoDoesNotBlockOtherTopicWhenOneHandlerIsParked() throws Exception {
		String topicA = "si-conc-free-a";
		String topicB = "si-conc-free-b";

		CountDownLatch firstArrived = new CountDownLatch(1);
		CountDownLatch releaseFirst = new CountDownLatch(1);
		CountDownLatch secondArrived = new CountDownLatch(1);

		MqttPahoMessageDrivenChannelAdapter inbound =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-free-in", topicA, topicB);
		inbound.setConcurrency(2);
		DirectChannel output = new DirectChannel();
		output.subscribe((message) -> {
			String topic = message.getHeaders().get(MqttHeaders.RECEIVED_TOPIC, String.class);
			if (topicA.equals(topic)) {
				firstArrived.countDown();
				await(releaseFirst);
			}
			else {
				secondArrived.countDown();
			}
		});
		initializeInboundAdapter(inbound, output);
		inbound.afterPropertiesSet();
		inbound.start();

		MqttPahoMessageHandler outbound = outbound("si-conc-free-out");
		try {
			outbound.handleMessage(message("first", topicA));
			assertThat(firstArrived.await(20, TimeUnit.SECONDS)).isTrue();

			outbound.handleMessage(message("second", topicB));
			assertThat(secondArrived.await(5, TimeUnit.SECONDS))
					.as("a blocked worker must not stall a different topic")
					.isTrue();
		}
		finally {
			releaseFirst.countDown();
			inbound.stop();
			outbound.stop();
		}
	}

	@Test
	void concurrencyTwoOverlapsOnOneAdapter() throws Exception {
		String topicA = "si-conc-one-a";
		String topicB = "si-conc-one-b";

		CyclicBarrier bothInsideHandler = new CyclicBarrier(2);
		CountDownLatch bothFinished = new CountDownLatch(2);
		Set<String> deliveryThreads = ConcurrentHashMap.newKeySet();

		MqttPahoMessageDrivenChannelAdapter inbound =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-one-in", topicA, topicB);
		inbound.setConcurrency(2);
		DirectChannel output = overlappingChannel(bothInsideHandler, bothFinished, deliveryThreads);
		initializeInboundAdapter(inbound, output);
		inbound.afterPropertiesSet();
		inbound.start();

		MqttPahoMessageHandler outbound = outbound("si-conc-one-out");
		try {
			outbound.handleMessage(message("a", topicA));
			outbound.handleMessage(message("b", topicB));
			assertThat(bothFinished.await(20, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			inbound.stop();
			outbound.stop();
		}

		assertThat(deliveryThreads).hasSize(2);
		assertThat(deliveryThreads).allMatch((name) -> name.startsWith("MQTT Call:"));
	}

	@Test
	void twoAdaptersWithDistinctClientIdsCanOverlapOnDifferentCallbackThreads() throws Exception {
		String topicA = "si-conc-multi-a";
		String topicB = "si-conc-multi-b";

		CyclicBarrier bothInsideHandler = new CyclicBarrier(2);
		CountDownLatch bothFinished = new CountDownLatch(2);
		Set<String> deliveryThreads = ConcurrentHashMap.newKeySet();

		MqttPahoMessageDrivenChannelAdapter inboundA =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-multi-in-a", topicA);
		MqttPahoMessageDrivenChannelAdapter inboundB =
				new MqttPahoMessageDrivenChannelAdapter(MosquittoContainerTest.mqttUrl(),
						"si-conc-multi-in-b", topicB);

		DirectChannel outputA = overlappingChannel(bothInsideHandler, bothFinished, deliveryThreads);
		DirectChannel outputB = overlappingChannel(bothInsideHandler, bothFinished, deliveryThreads);
		initializeInboundAdapter(inboundA, outputA);
		initializeInboundAdapter(inboundB, outputB);
		inboundA.afterPropertiesSet();
		inboundB.afterPropertiesSet();
		inboundA.start();
		inboundB.start();

		MqttPahoMessageHandler outbound = outbound("si-conc-multi-out");
		try {
			outbound.handleMessage(message("a", topicA));
			outbound.handleMessage(message("b", topicB));
			assertThat(bothFinished.await(20, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			inboundA.stop();
			inboundB.stop();
			outbound.stop();
		}

		assertThat(deliveryThreads)
				.as("distinct ClientIDs create distinct Paho callback threads")
				.hasSize(2);
		assertThat(deliveryThreads).allMatch((name) -> name.startsWith("MQTT Call:"));
	}

	private static DirectChannel overlappingChannel(CyclicBarrier barrier, CountDownLatch finished,
			Set<String> deliveryThreads) {

		DirectChannel channel = new DirectChannel();
		channel.subscribe((message) -> {
			deliveryThreads.add(Thread.currentThread().getName());
			try {
				barrier.await(10, TimeUnit.SECONDS);
			}
			catch (Exception ex) {
				throw new IllegalStateException("handlers did not overlap", ex);
			}
			finally {
				finished.countDown();
			}
		});
		return channel;
	}

	private static MqttPahoMessageHandler outbound(String clientId) {
		MqttPahoMessageHandler adapter = new MqttPahoMessageHandler(MosquittoContainerTest.mqttUrl(), clientId);
		adapter.setDefaultTopic("si-conc-unused");
		adapter.setBeanFactory(mock(BeanFactory.class));
		adapter.afterPropertiesSet();
		adapter.start();
		return adapter;
	}

	private static Message<String> message(String payload, String topic) {
		return MessageBuilder.withPayload(payload).setHeader(MqttHeaders.TOPIC, topic).build();
	}

	private static void initializeInboundAdapter(MqttPahoMessageDrivenChannelAdapter inbound, DirectChannel output) {
		inbound.setOutputChannel(output);
		inbound.setTaskScheduler(taskScheduler);
		inbound.setQuiescentTimeout(QUIESCENT_TIMEOUT);
		inbound.setDisconnectCompletionTimeout(DISCONNECT_COMPLETION_TIMEOUT);
		inbound.setBeanFactory(mock(BeanFactory.class));
		inbound.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));
	}

	private static void await(CountDownLatch latch) {
		try {
			if (!latch.await(20, TimeUnit.SECONDS)) {
				throw new IllegalStateException("timed out waiting to release first handler");
			}
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException(ex);
		}
	}

}
