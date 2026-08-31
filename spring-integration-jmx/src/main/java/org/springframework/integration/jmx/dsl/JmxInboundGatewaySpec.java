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

package org.springframework.integration.jmx.dsl;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.springframework.integration.dsl.MessagingGatewaySpec;
import org.springframework.integration.jmx.inbound.JmxInboundGateway;

/**
 * The {@link MessagingGatewaySpec} implementation for the {@link JmxInboundGateway}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class JmxInboundGatewaySpec extends MessagingGatewaySpec<JmxInboundGatewaySpec, JmxInboundGateway> {

	protected JmxInboundGatewaySpec(MBeanServer server) {
		super(new JmxInboundGateway(server));
	}

	/**
	 * Specify the JMX {@link ObjectName} (as a {@link String}) under which this
	 * gateway is registered.
	 * @param objectName the object name
	 * @return the spec
	 * @see JmxInboundGateway#setObjectName(String)
	 */
	public JmxInboundGatewaySpec objectName(String objectName) {
		this.target.setObjectName(objectName);
		return this;
	}

	/**
	 * Specify the JMX {@link ObjectName} under which this gateway is registered.
	 * @param objectName the object name
	 * @return the spec
	 * @see JmxInboundGateway#setObjectName(ObjectName)
	 */
	public JmxInboundGatewaySpec objectName(ObjectName objectName) {
		this.target.setObjectName(objectName);
		return this;
	}

	/**
	 * Specify the JMX operation name exposed to clients.
	 * @param operationName the operation name
	 * @return the spec
	 * @see JmxInboundGateway#setOperationName(String)
	 */
	public JmxInboundGatewaySpec operationName(String operationName) {
		this.target.setOperationName(operationName);
		return this;
	}

	/**
	 * Specify the JMX operation description shown in management consoles.
	 * @param operationDescription the operation description
	 * @return the spec
	 * @see JmxInboundGateway#setOperationDescription(String)
	 */
	public JmxInboundGatewaySpec operationDescription(String operationDescription) {
		this.target.setOperationDescription(operationDescription);
		return this;
	}

	/**
	 * Specify the single operation parameter type.
	 * @param parameterType the parameter type
	 * @return the spec
	 * @see JmxInboundGateway#setParameterType(Class)
	 */
	public JmxInboundGatewaySpec parameterType(Class<?> parameterType) {
		this.target.setParameterType(parameterType);
		return this;
	}

	/**
	 * Specify the JMX parameter name.
	 * @param parameterName the parameter name
	 * @return the spec
	 * @see JmxInboundGateway#setParameterName(String)
	 */
	public JmxInboundGatewaySpec parameterName(String parameterName) {
		this.target.setParameterName(parameterName);
		return this;
	}

	/**
	 * Specify the JMX parameter description shown in management consoles.
	 * @param parameterDescription the parameter description
	 * @return the spec
	 * @see JmxInboundGateway#setParameterDescription(String)
	 */
	public JmxInboundGatewaySpec parameterDescription(String parameterDescription) {
		this.target.setParameterDescription(parameterDescription);
		return this;
	}

	/**
	 * Specify whether a reply is expected.
	 * @param expectReply {@code true} if a reply is expected
	 * @return the spec
	 * @see JmxInboundGateway#setExpectReply(boolean)
	 */
	public JmxInboundGatewaySpec expectReply(boolean expectReply) {
		this.target.setExpectReply(expectReply);
		return this;
	}

}
