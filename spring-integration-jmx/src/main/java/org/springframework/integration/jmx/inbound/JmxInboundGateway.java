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

import java.util.Hashtable;

import javax.management.Attribute;
import javax.management.AttributeList;
import javax.management.AttributeNotFoundException;
import javax.management.DynamicMBean;
import javax.management.InstanceAlreadyExistsException;
import javax.management.InstanceNotFoundException;
import javax.management.MBeanAttributeInfo;
import javax.management.MBeanConstructorInfo;
import javax.management.MBeanException;
import javax.management.MBeanInfo;
import javax.management.MBeanNotificationInfo;
import javax.management.MBeanOperationInfo;
import javax.management.MBeanParameterInfo;
import javax.management.MBeanRegistrationException;
import javax.management.MBeanServer;
import javax.management.MalformedObjectNameException;
import javax.management.NotCompliantMBeanException;
import javax.management.ObjectName;
import javax.management.ReflectionException;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.integration.IntegrationPatternType;
import org.springframework.integration.gateway.MessagingGatewaySupport;
import org.springframework.integration.jmx.JmxHeaders;
import org.springframework.jmx.support.ObjectNameManager;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * An inbound gateway that exposes a configurable JMX operation and maps invocations
 * onto a Spring Integration request (and optional reply).
 * <p>
 * Typical use is to let operators invoke an MBean operation from a JMX console and
 * have that call enter an integration flow. When {@link #setExpectReply(boolean)
 * expectReply} is {@code true} (the default), the operation is request-reply and the
 * flow's reply payload is returned to the JMX client. When {@code false}, the
 * operation is one-way ({@code void}) and the argument is only sent to the
 * request channel.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class JmxInboundGateway extends MessagingGatewaySupport {

	/**
	 * Default {@link MBeanServer} bean name, matching the other JMX adapters.
	 */
	public static final String DEFAULT_MBEAN_SERVER_BEAN_NAME = "mbeanServer";

	private static final String DEFAULT_OPERATION_NAME = "invoke";

	private static final String DEFAULT_PARAMETER_NAME = "payload";

	private final DynamicMBean mbean = new GatewayMBean();

	private @Nullable MBeanServer server;

	private @Nullable ObjectName objectName;

	private String operationName = DEFAULT_OPERATION_NAME;

	private String operationDescription = DEFAULT_OPERATION_NAME;

	private Class<?> parameterType = String.class;

	private String parameterName = DEFAULT_PARAMETER_NAME;

	private String parameterDescription = DEFAULT_PARAMETER_NAME;

	private boolean expectReply = true;

	/**
	 * Construct an instance; the {@link MBeanServer} can be injected later or resolved
	 * from a bean named {@value #DEFAULT_MBEAN_SERVER_BEAN_NAME}.
	 */
	public JmxInboundGateway() {
	}

	/**
	 * Construct an instance that registers with the provided {@link MBeanServer}.
	 * @param server the MBean server; must not be {@code null}.
	 */
	public JmxInboundGateway(MBeanServer server) {
		Assert.notNull(server, "'server' must not be null");
		this.server = server;
	}

	/**
	 * Provide the {@link MBeanServer} used to register this gateway's MBean.
	 * @param server the MBean server.
	 */
	public void setServer(MBeanServer server) {
		Assert.notNull(server, "'server' must not be null");
		this.server = server;
	}

	/**
	 * Specify the JMX {@link ObjectName} (as a {@link String}) under which this
	 * gateway is registered.
	 * @param objectName the object name.
	 */
	public void setObjectName(String objectName) {
		Assert.hasText(objectName, "'objectName' must not be empty");
		try {
			this.objectName = ObjectNameManager.getInstance(objectName);
		}
		catch (MalformedObjectNameException ex) {
			throw new IllegalArgumentException(ex);
		}
	}

	/**
	 * Specify the JMX {@link ObjectName} under which this gateway is registered.
	 * @param objectName the object name.
	 */
	public void setObjectName(ObjectName objectName) {
		Assert.notNull(objectName, "'objectName' must not be null");
		this.objectName = objectName;
	}

	/**
	 * Return the object name this gateway is (or will be) registered under.
	 * @return the object name, or {@code null} before initialization when none was set.
	 */
	public @Nullable ObjectName getObjectName() {
		return this.objectName;
	}

	/**
	 * Specify the JMX operation name exposed to clients. Defaults to {@code invoke}.
	 * @param operationName the operation name.
	 */
	public void setOperationName(String operationName) {
		Assert.hasText(operationName, "'operationName' must not be empty");
		this.operationName = operationName;
	}

	/**
	 * Specify the JMX operation description shown in management consoles.
	 * @param operationDescription the operation description.
	 */
	public void setOperationDescription(String operationDescription) {
		Assert.hasText(operationDescription, "'operationDescription' must not be empty");
		this.operationDescription = operationDescription;
	}

	/**
	 * Specify the single operation parameter type. Defaults to {@link String}.
	 * Use {@code void.class} (or {@link Void}) for a no-arg operation.
	 * @param parameterType the parameter type.
	 */
	public void setParameterType(Class<?> parameterType) {
		Assert.notNull(parameterType, "'parameterType' must not be null");
		this.parameterType = parameterType;
	}

	/**
	 * Specify the JMX parameter name. Defaults to {@code payload}.
	 * @param parameterName the parameter name.
	 */
	public void setParameterName(String parameterName) {
		Assert.hasText(parameterName, "'parameterName' must not be empty");
		this.parameterName = parameterName;
	}

	/**
	 * Specify the JMX parameter description shown in management consoles.
	 * @param parameterDescription the parameter description.
	 */
	public void setParameterDescription(String parameterDescription) {
		Assert.hasText(parameterDescription, "'parameterDescription' must not be empty");
		this.parameterDescription = parameterDescription;
	}

	/**
	 * Specify whether a reply is expected. When {@code true} (default), the JMX
	 * operation is request-reply. When {@code false}, the operation is {@code void}
	 * and only a send is performed.
	 * @param expectReply {@code true} if a reply is expected.
	 */
	public void setExpectReply(boolean expectReply) {
		this.expectReply = expectReply;
	}

	@Override
	public String getComponentType() {
		return "jmx:inbound-gateway";
	}

	@Override
	public IntegrationPatternType getIntegrationPatternType() {
		return this.expectReply
				? IntegrationPatternType.inbound_gateway
				: IntegrationPatternType.inbound_channel_adapter;
	}

	@Override
	protected void onInit() {
		super.onInit();
		if (this.server == null) {
			BeanFactory beanFactory = getBeanFactory();
			if (beanFactory.containsBean(DEFAULT_MBEAN_SERVER_BEAN_NAME)) {
				this.server = beanFactory.getBean(DEFAULT_MBEAN_SERVER_BEAN_NAME, MBeanServer.class);
			}
		}
		Assert.notNull(this.server,
				"An MBeanServer is required. Set 'server' or define a bean named '"
						+ DEFAULT_MBEAN_SERVER_BEAN_NAME + "'.");
		if (this.objectName == null) {
			this.objectName = createDefaultObjectName();
		}
	}

	private ObjectName createDefaultObjectName() {
		String name = getComponentName();
		if (!StringUtils.hasText(name)) {
			name = "jmxInboundGateway";
		}
		try {
			Hashtable<String, String> keys = new Hashtable<>();
			keys.put("type", "JmxInboundGateway");
			keys.put("name", name);
			return new ObjectName("org.springframework.integration", keys);
		}
		catch (MalformedObjectNameException ex) {
			throw new IllegalArgumentException("Cannot build a default ObjectName", ex);
		}
	}

	@Override
	protected void doStart() {
		super.doStart();
		MBeanServer mbeanServer = this.server;
		ObjectName name = this.objectName;
		Assert.state(mbeanServer != null && name != null, "Gateway has not been initialized");
		try {
			mbeanServer.registerMBean(this.mbean, name);
		}
		catch (InstanceAlreadyExistsException | MBeanRegistrationException | NotCompliantMBeanException ex) {
			throw new IllegalStateException("Cannot register JMX inbound gateway MBean [" + name + "]", ex);
		}
	}

	@Override
	protected void doStop() {
		super.doStop();
		MBeanServer mbeanServer = this.server;
		ObjectName name = this.objectName;
		if (mbeanServer != null && name != null) {
			try {
				mbeanServer.unregisterMBean(name);
			}
			catch (InstanceNotFoundException ex) {
				this.logger.debug(ex, () -> "MBean already unregistered: " + name);
			}
			catch (MBeanRegistrationException ex) {
				this.logger.error(ex, () -> "Cannot unregister JMX inbound gateway MBean [" + name + "]");
			}
		}
	}

	private boolean hasParameter() {
		return this.parameterType != void.class && this.parameterType != Void.class;
	}

	private final class GatewayMBean implements DynamicMBean {

		@Override
		public @Nullable Object getAttribute(String attribute) throws AttributeNotFoundException {
			throw new AttributeNotFoundException(attribute);
		}

		@Override
		public void setAttribute(Attribute attribute) throws AttributeNotFoundException {
			throw new AttributeNotFoundException(attribute.getName());
		}

		@Override
		public AttributeList getAttributes(String[] attributes) {
			return new AttributeList();
		}

		@Override
		public AttributeList setAttributes(AttributeList attributes) {
			return new AttributeList();
		}

		@Override
		public @Nullable Object invoke(String actionName, Object @Nullable [] params, String @Nullable [] signature)
				throws MBeanException, ReflectionException {

			if (!JmxInboundGateway.this.operationName.equals(actionName)) {
				throw new ReflectionException(new NoSuchMethodException(actionName));
			}
			Object payload = resolvePayload(params);
			Message<?> request = getMessageBuilderFactory()
					.withPayload(payload)
					.setHeader(JmxHeaders.OBJECT_NAME, JmxInboundGateway.this.objectName)
					.setHeader(JmxHeaders.OPERATION_NAME, actionName)
					.build();
			try {
				if (JmxInboundGateway.this.expectReply) {
					Message<?> reply = sendAndReceiveMessage(request);
					return reply != null ? reply.getPayload() : null;
				}
				send(request);
				return null;
			}
			catch (Exception ex) {
				throw new MBeanException(ex, "JMX inbound gateway operation '" + actionName + "' failed");
			}
		}

		private Object resolvePayload(Object @Nullable [] params) {
			if (hasParameter() && params != null && params.length > 0 && params[0] != null) {
				return params[0];
			}
			return "";
		}

		@Override
		public MBeanInfo getMBeanInfo() {
			MBeanParameterInfo[] parameters;
			if (hasParameter()) {
				parameters = new MBeanParameterInfo[] {
						new MBeanParameterInfo(JmxInboundGateway.this.parameterName,
								JmxInboundGateway.this.parameterType.getName(),
								JmxInboundGateway.this.parameterDescription)
				};
			}
			else {
				parameters = new MBeanParameterInfo[0];
			}
			String returnType = JmxInboundGateway.this.expectReply ? Object.class.getName() : "void";
			MBeanOperationInfo operation = new MBeanOperationInfo(JmxInboundGateway.this.operationName,
					JmxInboundGateway.this.operationDescription, parameters, returnType, MBeanOperationInfo.ACTION);
			return new MBeanInfo(JmxInboundGateway.class.getName(), JmxInboundGateway.this.operationDescription,
					new MBeanAttributeInfo[0], new MBeanConstructorInfo[0],
					new MBeanOperationInfo[] {operation}, new MBeanNotificationInfo[0]);
		}

	}

}
