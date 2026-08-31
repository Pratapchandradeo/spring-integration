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

package org.springframework.integration.jmx.inbound;

import javax.management.MBeanInfo;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import javax.management.ReflectionException;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.integration.IntegrationPatternType;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.integration.jmx.JmxHeaders;
import org.springframework.jmx.support.MBeanServerFactoryBean;
import org.springframework.jmx.support.ObjectNameManager;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.mock;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class JmxInboundGatewayTests {

	private static MBeanServerFactoryBean serverFactoryBean;

	private static MBeanServer server;

	private ObjectName objectName;

	private JmxInboundGateway gateway;

	@BeforeAll
	static void setupClass() {
		serverFactoryBean = new MBeanServerFactoryBean();
		serverFactoryBean.afterPropertiesSet();
		server = serverFactoryBean.getObject();
	}

	@BeforeEach
	void setup() throws Exception {
		this.objectName = ObjectNameManager.getInstance("si:type=JmxInboundGateway,name=test");
	}

	@AfterEach
	void cleanup() {
		if (this.gateway != null) {
			this.gateway.stop();
			this.gateway.destroy();
		}
	}

	@AfterAll
	static void tearDown() {
		serverFactoryBean.destroy();
	}

	@Test
	void requestReplyString() throws Exception {
		this.gateway = startGateway(replyingChannel(payload -> payload.toString().toUpperCase()), true);
		Object result = invoke("hello", String.class);
		assertThat(result).isEqualTo("HELLO");
	}

	@Test
	void oneWayDoesNotWait() throws Exception {
		QueueChannel requestChannel = new QueueChannel();
		this.gateway = createGateway(requestChannel, false);
		this.gateway.afterPropertiesSet();
		this.gateway.start();

		Object result = invoke("acme", String.class);
		assertThat(result).isNull();
		Message<?> message = requestChannel.receive(0);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo("acme");
	}

	@Test
	void primitiveParameter() throws Exception {
		this.gateway = createGateway(replyingChannel(payload -> ((Integer) payload) + 1), true);
		this.gateway.setParameterType(Integer.class);
		this.gateway.afterPropertiesSet();
		this.gateway.start();

		Object result = server.invoke(this.objectName, "invoke", new Object[] {41},
				new String[] {Integer.class.getName()});
		assertThat(result).isEqualTo(42);
	}

	@Test
	void noArgOperation() throws Exception {
		QueueChannel requestChannel = new QueueChannel();
		this.gateway = createGateway(requestChannel, false);
		this.gateway.setParameterType(void.class);
		this.gateway.setOperationName("trigger");
		this.gateway.afterPropertiesSet();
		this.gateway.start();

		Object result = server.invoke(this.objectName, "trigger", new Object[0], new String[0]);
		assertThat(result).isNull();
		Message<?> message = requestChannel.receive(0);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo("");
	}

	@Test
	void headersPopulated() throws Exception {
		QueueChannel requestChannel = new QueueChannel();
		this.gateway = createGateway(requestChannel, false);
		this.gateway.setOperationName("deleteCustomer");
		this.gateway.afterPropertiesSet();
		this.gateway.start();

		server.invoke(this.objectName, "deleteCustomer", new Object[] {"acme"},
				new String[] {String.class.getName()});
		Message<?> message = requestChannel.receive(0);
		assertThat(message).isNotNull();
		assertThat(message.getHeaders().get(JmxHeaders.OBJECT_NAME)).isEqualTo(this.objectName);
		assertThat(message.getHeaders().get(JmxHeaders.OPERATION_NAME)).isEqualTo("deleteCustomer");
	}

	@Test
	void unknownOperationRejected() {
		this.gateway = startGateway(new QueueChannel(), false);
		assertThatExceptionOfType(ReflectionException.class)
				.isThrownBy(() -> server.invoke(this.objectName, "unknown", new Object[] {"x"},
						new String[] {String.class.getName()}))
				.withCauseInstanceOf(NoSuchMethodException.class);
	}

	@Test
	void flowExceptionSurfaced() {
		DirectChannel requestChannel = new DirectChannel();
		requestChannel.subscribe(message -> {
			throw new IllegalStateException("boom");
		});
		this.gateway = startGateway(requestChannel, true);
		assertThatExceptionOfType(Exception.class)
				.isThrownBy(() -> invoke("hello", String.class))
				.havingRootCause()
				.withMessageContaining("boom");
	}

	@Test
	void replyTimeout() throws Exception {
		this.gateway = createGateway(new QueueChannel(), true);
		this.gateway.setReplyTimeout(10);
		this.gateway.afterPropertiesSet();
		this.gateway.start();

		Object result = invoke("hello", String.class);
		assertThat(result).isNull();
	}

	@Test
	void startRegistersStopUnregisters() throws Exception {
		this.gateway = startGateway(new QueueChannel(), false);
		assertThat(server.queryNames(this.objectName, null)).contains(this.objectName);
		this.gateway.stop();
		assertThat(server.queryNames(this.objectName, null)).isEmpty();
	}

	@Test
	void defaultObjectNameUsesBeanName() {
		JmxInboundGateway named = new JmxInboundGateway(server);
		named.setRequestChannel(new QueueChannel());
		named.setExpectReply(false);
		named.setBeanName("supportOps");
		named.setBeanFactory(mock());
		named.afterPropertiesSet();
		assertThat(named.getObjectName())
				.hasToString("org.springframework.integration:name=supportOps,type=JmxInboundGateway");
		named.destroy();
	}

	@Test
	void duplicateObjectNameFails() {
		this.gateway = startGateway(new QueueChannel(), false);
		JmxInboundGateway duplicate = createGateway(new QueueChannel(), false);
		duplicate.afterPropertiesSet();
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(duplicate::start)
				.withMessageContaining("Cannot register JMX inbound gateway MBean");
		duplicate.destroy();
	}

	@Test
	void mbeanInfoDescribesOperation() throws Exception {
		this.gateway = createGateway(new QueueChannel(), false);
		this.gateway.setOperationName("deleteCustomer");
		this.gateway.setOperationDescription("Delete customer");
		this.gateway.setParameterName("customerName");
		this.gateway.setParameterDescription("Customer name");
		this.gateway.afterPropertiesSet();
		this.gateway.start();

		MBeanInfo info = server.getMBeanInfo(this.objectName);
		assertThat(info.getOperations()).hasSize(1);
		assertThat(info.getOperations()[0].getName()).isEqualTo("deleteCustomer");
		assertThat(info.getOperations()[0].getDescription()).isEqualTo("Delete customer");
		assertThat(info.getOperations()[0].getSignature()).hasSize(1);
		assertThat(info.getOperations()[0].getSignature()[0].getName()).isEqualTo("customerName");
		assertThat(info.getOperations()[0].getSignature()[0].getDescription()).isEqualTo("Customer name");
		assertThat(info.getOperations()[0].getReturnType()).isEqualTo("void");
	}

	@Test
	void componentTypeAndPattern() {
		JmxInboundGateway replyGateway = new JmxInboundGateway(server);
		assertThat(replyGateway.getComponentType()).isEqualTo("jmx:inbound-gateway");
		assertThat(replyGateway.getIntegrationPatternType()).isEqualTo(IntegrationPatternType.inbound_gateway);

		replyGateway.setExpectReply(false);
		assertThat(replyGateway.getIntegrationPatternType()).isEqualTo(IntegrationPatternType.inbound_channel_adapter);
	}

	private JmxInboundGateway startGateway(MessageChannel requestChannel, boolean expectReply) {
		JmxInboundGateway inboundGateway = createGateway(requestChannel, expectReply);
		inboundGateway.afterPropertiesSet();
		inboundGateway.start();
		return inboundGateway;
	}

	private JmxInboundGateway createGateway(MessageChannel requestChannel, boolean expectReply) {
		JmxInboundGateway inboundGateway = new JmxInboundGateway(server);
		inboundGateway.setObjectName(this.objectName);
		inboundGateway.setRequestChannel(requestChannel);
		inboundGateway.setExpectReply(expectReply);
		inboundGateway.setBeanName("testGateway");
		inboundGateway.setBeanFactory(mock());
		return inboundGateway;
	}

	private static DirectChannel replyingChannel(java.util.function.Function<Object, Object> transformer) {
		DirectChannel requestChannel = new DirectChannel();
		requestChannel.subscribe(new AbstractReplyProducingMessageHandler() {

			@Override
			protected Object handleRequestMessage(Message<?> requestMessage) {
				return transformer.apply(requestMessage.getPayload());
			}

		});
		return requestChannel;
	}

	private Object invoke(Object argument, Class<?> parameterType) throws Exception {
		return server.invoke(this.objectName, "invoke", new Object[] {argument},
				new String[] {parameterType.getName()});
	}

}
