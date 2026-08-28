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

import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.integration.channel.NullChannel;
import org.springframework.integration.mqtt.core.DefaultMqttPahoClientFactory;
import org.springframework.integration.mqtt.core.Mqttv3ClientManager;
import org.springframework.integration.mqtt.inbound.MqttPahoMessageDrivenChannelAdapter;
import org.springframework.integration.test.support.TestApplicationContextAware;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * API and validation tests for inbound MQTT {@code concurrency} (GH-2720).
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class MqttInboundConcurrencyApiTests implements TestApplicationContextAware {

	@Test
	void defaultConcurrencyIsOne() {
		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter("tcp://localhost:1883", "client", "topic");
		assertThat(adapter.getConcurrency()).isEqualTo(1);
	}

	@Test
	void concurrencyMustBeAtLeastOne() {
		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter("tcp://localhost:1883", "client", "topic");

		assertThatIllegalArgumentException()
				.isThrownBy(() -> adapter.setConcurrency(0))
				.withMessage("'concurrency' must be at least 1");
		assertThatIllegalArgumentException()
				.isThrownBy(() -> adapter.setConcurrency(-1))
				.withMessage("'concurrency' must be at least 1");
		assertThat(adapter.getConcurrency()).isEqualTo(1);
	}

	@Test
	void concurrencyCannotBeChangedWhileRunning() throws Exception {
		MqttPahoMessageDrivenChannelAdapter adapter = adapterWithMockClient();
		adapter.start();
		try {
			assertThat(adapter.isRunning()).isTrue();
			assertThatIllegalStateException()
					.isThrownBy(() -> adapter.setConcurrency(2))
					.withMessage("Cannot change 'concurrency' while running.");
			assertThat(adapter.getConcurrency()).isEqualTo(1);
		}
		finally {
			adapter.stop();
		}
	}

	@Test
	void concurrencyGreaterThanOneRejectedWhenClientManagerIsUsed() {
		Mqttv3ClientManager clientManager = mock(Mqttv3ClientManager.class);
		given(clientManager.getUrl()).willReturn("tcp://localhost:1883");
		given(clientManager.getClientId()).willReturn("shared-client");
		given(clientManager.getConnectionInfo()).willReturn(new MqttConnectOptions());

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter(clientManager, "topic");

		assertThatIllegalArgumentException()
				.isThrownBy(() -> adapter.setConcurrency(2))
				.withMessage("'concurrency' > 1 is not supported when a 'ClientManager' is provided.");
		assertThat(adapter.getConcurrency()).isEqualTo(1);

		adapter.setConcurrency(1);
		assertThat(adapter.getConcurrency()).isEqualTo(1);
	}

	@Test
	void onInitRejectsClientManagerWithConcurrencyGreaterThanOne() {
		Mqttv3ClientManager clientManager = mock(Mqttv3ClientManager.class);
		given(clientManager.getUrl()).willReturn("tcp://localhost:1883");
		given(clientManager.getClientId()).willReturn("shared-client");
		given(clientManager.getConnectionInfo()).willReturn(new MqttConnectOptions());

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter(clientManager, "topic");
		new DirectFieldAccessor(adapter).setPropertyValue("concurrency", 2);
		adapter.setOutputChannel(new NullChannel());
		adapter.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));

		assertThatIllegalArgumentException()
				.isThrownBy(adapter::afterPropertiesSet)
				.withMessage("'concurrency' > 1 is not supported when a 'ClientManager' is provided.");
	}

	@Test
	void clientManagerIsAllowedWithDefaultConcurrency() {
		Mqttv3ClientManager clientManager = mock(Mqttv3ClientManager.class);
		given(clientManager.getUrl()).willReturn("tcp://localhost:1883");
		given(clientManager.getClientId()).willReturn("shared-client");
		given(clientManager.getConnectionInfo()).willReturn(new MqttConnectOptions());
		given(clientManager.isConnected()).willReturn(false);

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter(clientManager, "topic");
		adapter.setOutputChannel(new NullChannel());
		adapter.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));
		adapter.afterPropertiesSet();

		assertThat(adapter.getConcurrency()).isEqualTo(1);
	}

	@Test
	void concurrencyCanBeChangedWhenStopped() throws Exception {
		MqttPahoMessageDrivenChannelAdapter adapter = adapterWithMockClient();
		adapter.setConcurrency(2);
		assertThat(adapter.getConcurrency()).isEqualTo(2);

		adapter.start();
		assertThat(adapter.isRunning()).isTrue();
		adapter.stop();
		assertThat(adapter.isRunning()).isFalse();

		adapter.setConcurrency(1);
		assertThat(adapter.getConcurrency()).isEqualTo(1);
		adapter.start();
		try {
			assertThat(adapter.isRunning()).isTrue();
			assertThat(adapter.getConcurrency()).isEqualTo(1);
		}
		finally {
			adapter.stop();
		}
	}

	private static MqttPahoMessageDrivenChannelAdapter adapterWithMockClient() throws MqttException {
		IMqttAsyncClient client = mock(IMqttAsyncClient.class);
		IMqttToken token = mock(IMqttToken.class);
		given(client.isConnected()).willReturn(true);
		given(client.connect(any(MqttConnectOptions.class))).willReturn(token);
		given(client.subscribe(any(String[].class), any(int[].class), any())).willReturn(token);
		given(token.getGrantedQos()).willReturn(new int[] {1});

		DefaultMqttPahoClientFactory factory = new DefaultMqttPahoClientFactory() {

			@Override
			public IMqttAsyncClient getAsyncClientInstance(String uri, String clientId) {
				return client;
			}

		};
		MqttConnectOptions connectOptions = new MqttConnectOptions();
		connectOptions.setServerURIs(new String[] {"tcp://localhost:1883"});
		factory.setConnectionOptions(connectOptions);

		MqttPahoMessageDrivenChannelAdapter adapter =
				new MqttPahoMessageDrivenChannelAdapter("tcp://localhost:1883", "client", factory, "topic");
		adapter.setOutputChannel(new NullChannel());
		adapter.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		adapter.setApplicationEventPublisher(mock(ApplicationEventPublisher.class));
		adapter.afterPropertiesSet();
		return adapter;
	}

}
