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

package org.springframework.integration.jmx.config;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.integration.jmx.inbound.JmxInboundGateway;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.jmx.support.ObjectNameManager;
import org.springframework.messaging.Message;
import org.springframework.messaging.PollableChannel;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
class JmxInboundGatewayParserTests {

	@Autowired
	private MBeanServer mbeanServer;

	@Autowired
	private JmxInboundGateway replyGateway;

	@Autowired
	private JmxInboundGateway oneWayGateway;

	@Autowired
	private PollableChannel oneWayChannel;

	@Test
	void parserWiresGatewayProperties() {
		String operationName = TestUtils.getPropertyValue(this.replyGateway, "operationName");
		String operationDescription = TestUtils.getPropertyValue(this.replyGateway, "operationDescription");
		String parameterName = TestUtils.getPropertyValue(this.replyGateway, "parameterName");
		String parameterDescription = TestUtils.getPropertyValue(this.replyGateway, "parameterDescription");
		Boolean expectReply = TestUtils.getPropertyValue(this.replyGateway, "expectReply");
		Boolean oneWayExpectReply = TestUtils.getPropertyValue(this.oneWayGateway, "expectReply");
		Class<?> parameterType = TestUtils.getPropertyValue(this.oneWayGateway, "parameterType");
		assertThat(operationName).isEqualTo("echo");
		assertThat(operationDescription).isEqualTo("Echo payload");
		assertThat(parameterName).isEqualTo("value");
		assertThat(parameterDescription).isEqualTo("Value to echo");
		assertThat(expectReply).isTrue();
		assertThat(oneWayExpectReply).isFalse();
		assertThat(parameterType).isEqualTo(String.class);
	}

	@Test
	void requestReplyThroughJmx() throws Exception {
		ObjectName objectName = ObjectNameManager.getInstance("si:type=JmxInboundGateway,name=parserReply");
		Object result = this.mbeanServer.invoke(objectName, "echo", new Object[] {"hello"},
				new String[] {String.class.getName()});
		assertThat(result).isEqualTo("HELLO");
	}

	@Test
	void oneWayThroughJmx() throws Exception {
		ObjectName objectName = ObjectNameManager.getInstance("si:type=JmxInboundGateway,name=parserOneWay");
		Object result = this.mbeanServer.invoke(objectName, "deleteCustomer", new Object[] {"acme"},
				new String[] {String.class.getName()});
		assertThat(result).isNull();
		Message<?> message = this.oneWayChannel.receive(1000);
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo("acme");
	}

}
