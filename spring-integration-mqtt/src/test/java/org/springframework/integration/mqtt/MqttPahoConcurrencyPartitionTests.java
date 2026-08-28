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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.mqtt.core.DefaultMqttPahoClientFactory;
import org.springframework.integration.mqtt.inbound.MqttPahoMessageDrivenChannelAdapter;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.integration.test.util.TestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for topic partitioning when {@code concurrency > 1} (GH-2720).
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class MqttPahoConcurrencyPartitionTests implements TestApplicationContextAware {

	@Test
	void concurrencyOneUsesSingleClientAndOriginalClientId() throws Exception {
		ClientCapture capture = startAdapter(1, "id", "a", "b");
		try {
			assertThat(capture.clientIds).containsExactly("id");
			assertThat(capture.subscribedTopics()).containsExactlyInAnyOrder("a", "b");
			assertThat(workers(capture.adapter)).hasSize(1);
		}
		finally {
			capture.adapter.stop();
		}
	}

	@Test
	void concurrencyTwoPartitionsTwoTopicsOntoTwoClients() throws Exception {
		ClientCapture capture = startAdapter(2, "id", "a", "b");
		try {
			assertThat(capture.clientIds).containsExactly("id-0", "id-1");
			assertThat(capture.topicsByClientId.get("id-0")).containsOnly("a");
			assertThat(capture.topicsByClientId.get("id-1")).containsOnly("b");
			assertThat(disjoint(capture.topicsByClientId.get("id-0"), capture.topicsByClientId.get("id-1"))).isTrue();
			assertThat(workers(capture.adapter)).hasSize(2);
		}
		finally {
			capture.adapter.stop();
		}
	}

	@Test
	void concurrencyGreaterThanTopicCountCreatesOnlyNeededClients() throws Exception {
		ClientCapture capture = startAdapter(4, "id", "a", "b");
		try {
			assertThat(capture.clientIds).containsExactly("id-0", "id-1");
			assertThat(workers(capture.adapter)).hasSize(2);
		}
		finally {
			capture.adapter.stop();
		}
	}

	@Test
	void singleTopicDoesNotDuplicateSubscriptionWhenConcurrencyGreaterThanOne() throws Exception {
		ClientCapture capture = startAdapter(2, "id", "sensors/#");
		try {
			assertThat(capture.clientIds).containsExactly("id");
			assertThat(capture.subscribedTopics()).containsExactly("sensors/#");
			assertThat(workers(capture.adapter)).hasSize(1);
		}
		finally {
			capture.adapter.stop();
		}
	}

	@Test
	void addTopicWhileRunningGoesToLeastLoadedWorker() throws Exception {
		ClientCapture capture = startAdapter(2, "id", "a", "b");
		try {
			capture.adapter.addTopic("c", 1);
			assertThat(capture.singleTopicSubscribes.get("id-0")).containsExactly("c");
			assertThat(capture.singleTopicSubscribes.get("id-1")).isNull();
			assertThat(capture.topicsByClientId.get("id-0")).doesNotContain("c");
		}
		finally {
			capture.adapter.stop();
		}
	}

	@Test
	void removeTopicUnsubscribesOnlyOnOwningWorker() throws Exception {
		ClientCapture capture = startAdapter(2, "id", "a", "b");
		try {
			capture.adapter.removeTopic("a");
			verify(capture.clients.get("id-0")).unsubscribe(new String[] {"a"});
			verify(capture.clients.get("id-1"), never()).unsubscribe(any(String[].class));
		}
		finally {
			capture.adapter.stop();
		}
	}

	@Test
	void stopWithCleanSessionUnsubscribesEachWorkerOwnTopics() throws Exception {
		ClientCapture capture = startAdapter(2, "id", "a", "b");
		capture.adapter.stop();
		verify(capture.clients.get("id-0")).unsubscribe(new String[] {"a"});
		verify(capture.clients.get("id-1")).unsubscribe(new String[] {"b"});
	}

	@SuppressWarnings("unchecked")
	private static List<Object> workers(MqttPahoMessageDrivenChannelAdapter adapter) {
		return (List<Object>) TestUtils.getPropertyValue(adapter, "workers");
	}

	private static boolean disjoint(List<String> left, List<String> right) {
		return left.stream().noneMatch(right::contains);
	}

	private static ClientCapture startAdapter(int concurrency, String clientId, String... topics) throws MqttException {
		ClientCapture capture = new ClientCapture();
		DefaultMqttPahoClientFactory factory = mock(DefaultMqttPahoClientFactory.class);
		MqttConnectOptions options = new MqttConnectOptions();
		options.setServerURIs(new String[] {"tcp://localhost:1883"});
		options.setCleanSession(true);
		given(factory.getConnectionOptions()).willReturn(options);
		willAnswer((invocation) -> {
			String id = invocation.getArgument(1);
			IMqttAsyncClient client = mock(IMqttAsyncClient.class);
			IMqttToken token = mock(IMqttToken.class);
			given(client.isConnected()).willReturn(true);
			given(client.connect(any(MqttConnectOptions.class))).willReturn(token);
			given(token.getGrantedQos()).willReturn(new int[] {1, 1, 1});
			willAnswer((sub) -> {
				capture.topicsByClientId.computeIfAbsent(id, (key) -> new CopyOnWriteArrayList<>())
						.addAll(List.of(sub.getArgument(0, String[].class)));
				return token;
			}).given(client).subscribe(any(String[].class), any(int[].class), any());
			willAnswer((sub) -> {
				capture.singleTopicSubscribes.computeIfAbsent(id, (key) -> new CopyOnWriteArrayList<>())
						.add(sub.getArgument(0, String.class));
				return token;
			}).given(client).subscribe(anyString(), anyInt(), any());
			willReturn(token).given(client).unsubscribe(any(String[].class));
			capture.clientIds.add(id);
			capture.clients.put(id, client);
			return client;
		}).given(factory).getAsyncClientInstance(anyString(), anyString());

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter("tcp://localhost:1883", clientId, factory, topics);
		adapter.setConcurrency(concurrency);
		adapter.setOutputChannel(new QueueChannel());
		adapter.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));
		adapter.afterPropertiesSet();
		adapter.start();
		adapter.connectComplete(false, null);
		capture.adapter = adapter;
		return capture;
	}

	private static final class ClientCapture {

		private final List<String> clientIds = new ArrayList<>();

		private final Map<String, IMqttAsyncClient> clients = new LinkedHashMap<>();

		private final Map<String, List<String>> topicsByClientId = new ConcurrentHashMap<>();

		private final Map<String, List<String>> singleTopicSubscribes = new ConcurrentHashMap<>();

		private MqttPahoMessageDrivenChannelAdapter adapter;

		private Set<String> subscribedTopics() {
			Set<String> topics = ConcurrentHashMap.newKeySet();
			this.topicsByClientId.values().forEach(topics::addAll);
			return topics;
		}

	}

}
