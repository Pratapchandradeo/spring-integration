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

import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.mqtt.core.DefaultMqttPahoClientFactory;
import org.springframework.integration.mqtt.core.Mqttv3ClientManager;
import org.springframework.integration.mqtt.inbound.MqttPahoMessageDrivenChannelAdapter;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.messaging.Message;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Single-worker extraction tests for {@link MqttPahoMessageDrivenChannelAdapter} (GH-2720 step 2).
 * {@code concurrency == 1} must still use one Paho client and the original client id.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class MqttPahoSubscriptionWorkerTests implements TestApplicationContextAware {

	@Test
	void adapterStillDeclaresConnectAndSubscribe() throws Exception {
		assertThat(MqttPahoMessageDrivenChannelAdapter.class.getDeclaredMethod("connect")).isNotNull();
		assertThat(MqttPahoMessageDrivenChannelAdapter.class.getDeclaredMethod("subscribe")).isNotNull();
	}

	@Test
	void startCreatesOneWorkerWithOriginalClientId() throws Exception {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		DefaultMqttPahoClientFactory factory = factoryReturning(client);
		MqttPahoMessageDrivenChannelAdapter adapter = startedAdapter(factory, client, "si-worker-client", "topic-a");

		try {
			Object worker = firstWorker(adapter);
			assertThat(worker).isNotNull();
			assertThat(TestUtils.<String>getPropertyValue(worker, "workerClientId")).isEqualTo("si-worker-client");
			assertThat(TestUtils.<IMqttAsyncClient>getPropertyValue(worker, "workerClient")).isSameAs(client);
			assertThat(TestUtils.<IMqttAsyncClient>getPropertyValue(adapter, "client")).isSameAs(client);
			assertThat(adapter.getConcurrency()).isEqualTo(1);

			verify(factory, times(1)).getAsyncClientInstance("tcp://localhost:1883", "si-worker-client");
			verify(factory, never()).getAsyncClientInstance(anyString(), eq("si-worker-client-0"));
			verify(client).setCallback(any(MqttCallbackExtended.class));
			verify(client).connect(any(MqttConnectOptions.class));
		}
		finally {
			adapter.stop();
		}
	}

	@Test
	void pahoCallbackIsTheWorker() throws Exception {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		AtomicReference<MqttCallbackExtended> callback = new AtomicReference<>();
		willAnswer((invocation) -> {
			callback.set(invocation.getArgument(0));
			return null;
		}).given(client).setCallback(any(MqttCallbackExtended.class));
		MqttPahoMessageDrivenChannelAdapter adapter =
				startedAdapter(factoryReturning(client), client, "si-worker-cb", "topic-a");

		try {
			Object worker = firstWorker(adapter);
			assertThat(callback.get()).isSameAs(worker);
			assertThat(callback.get()).isNotSameAs(adapter);
		}
		finally {
			adapter.stop();
		}
	}

	@Test
	void workerDeliversInboundMessage() throws Exception {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		AtomicReference<MqttCallbackExtended> callback = new AtomicReference<>();
		willAnswer((invocation) -> {
			callback.set(invocation.getArgument(0));
			return null;
		}).given(client).setCallback(any(MqttCallbackExtended.class));
		QueueChannel output = new QueueChannel();
		MqttPahoMessageDrivenChannelAdapter adapter =
				startedAdapter(factoryReturning(client), client, "si-worker-in", output, "topic-a");
		adapter.connectComplete(false, null);

		try {
			callback.get().messageArrived("topic-a", new MqttMessage("payload".getBytes()));
			Message<?> message = output.receive(0);
			assertThat(message).isNotNull();
			assertThat(message.getPayload()).isEqualTo("payload");
		}
		finally {
			adapter.stop();
		}
	}

	@Test
	void workerStopUnsubscribesAndDisconnectsWhenCleanSession() throws Exception {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		MqttPahoMessageDrivenChannelAdapter adapter =
				startedAdapter(factoryReturning(client), client, "si-worker-stop", "topic-a");
		adapter.connectComplete(false, null);
		adapter.stop();

		verify(client).unsubscribe(new String[] {"topic-a"});
		verify(client).disconnectForcibly(anyLong(), anyLong());
	}

	@Test
	void clientManagerPathDoesNotCreateOwnedClient() throws Exception {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		IMqttToken token = mock(IMqttToken.class);
		given(client.isConnected()).willReturn(true);
		given(client.subscribe(any(String[].class), any(int[].class), any())).willReturn(token);
		given(token.getGrantedQos()).willReturn(new int[] {1});

		Mqttv3ClientManager clientManager = mock(Mqttv3ClientManager.class);
		given(clientManager.getUrl()).willReturn("tcp://localhost:1883");
		given(clientManager.getClientId()).willReturn("shared-client");
		given(clientManager.getConnectionInfo()).willReturn(new MqttConnectOptions());
		given(clientManager.getClient()).willReturn(client);
		given(clientManager.isConnected()).willReturn(false);

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter(clientManager, "topic-a");
		adapter.setOutputChannel(new QueueChannel());
		adapter.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));
		adapter.afterPropertiesSet();
		adapter.start();
		adapter.connectComplete(false, null);

		try {
			Object worker = firstWorker(adapter);
			assertThat(worker).isNotNull();
			assertThat(TestUtils.<IMqttAsyncClient>getPropertyValue(worker, "workerClient")).isSameAs(client);
			assertThat(TestUtils.<IMqttAsyncClient>getPropertyValue(adapter, "client")).isSameAs(client);
			verify(client, never()).connect(any(MqttConnectOptions.class));
			verify(client, never()).setCallback(any(MqttCallbackExtended.class));
			verify(clientManager).addDefaultMessageHandler(any());
		}
		finally {
			adapter.stop();
		}
	}

	@Test
	void connectViaReflectionStillCreatesWorker() throws Exception {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		IMqttToken token = mock(IMqttToken.class);
		given(client.connect(any(MqttConnectOptions.class))).willReturn(token);
		DefaultMqttPahoClientFactory factory = factoryReturning(client);
		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter("tcp://localhost:1883", "si-worker-reflect", factory, "topic-a");
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));

		Method connect = MqttPahoMessageDrivenChannelAdapter.class.getDeclaredMethod("connect");
		connect.setAccessible(true);
		connect.invoke(adapter);

		assertThat(firstWorker(adapter)).isNotNull();
		assertThat(TestUtils.<IMqttAsyncClient>getPropertyValue(adapter, "client")).isSameAs(client);
		verify(factory).getAsyncClientInstance("tcp://localhost:1883", "si-worker-reflect");
	}

	@SuppressWarnings("unchecked")
	private static Object firstWorker(MqttPahoMessageDrivenChannelAdapter adapter) {
		List<Object> workers = (List<Object>) TestUtils.getPropertyValue(adapter, "workers");
		assertThat(workers).isNotEmpty();
		return workers.get(0);
	}

	private static DefaultMqttPahoClientFactory factoryReturning(IMqttAsyncClient client) throws MqttException {
		DefaultMqttPahoClientFactory factory = mock(DefaultMqttPahoClientFactory.class);
		MqttConnectOptions options = new MqttConnectOptions();
		options.setServerURIs(new String[] {"tcp://localhost:1883"});
		options.setCleanSession(true);
		given(factory.getConnectionOptions()).willReturn(options);
		willReturn(client).given(factory).getAsyncClientInstance(anyString(), anyString());
		return factory;
	}

	private static MqttPahoMessageDrivenChannelAdapter startedAdapter(DefaultMqttPahoClientFactory factory,
			IMqttAsyncClient client, String clientId, String... topics) throws MqttException {

		return startedAdapter(factory, client, clientId, new QueueChannel(), topics);
	}

	private static MqttPahoMessageDrivenChannelAdapter startedAdapter(DefaultMqttPahoClientFactory factory,
			IMqttAsyncClient client, String clientId, QueueChannel output, String... topics) throws MqttException {

		IMqttToken token = mock(IMqttToken.class);
		given(client.isConnected()).willReturn(true);
		given(client.connect(any(MqttConnectOptions.class))).willReturn(token);
		given(client.subscribe(any(String[].class), any(int[].class), any())).willReturn(token);
		given(client.subscribe(anyString(), any(Integer.class), any())).willReturn(token);
		given(token.getGrantedQos()).willReturn(new int[] {1});

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter("tcp://localhost:1883", clientId, factory, topics);
		adapter.setOutputChannel(output);
		adapter.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));
		adapter.afterPropertiesSet();
		adapter.start();
		return adapter;
	}

}
