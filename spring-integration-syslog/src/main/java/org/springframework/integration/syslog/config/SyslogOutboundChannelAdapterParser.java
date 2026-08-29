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

package org.springframework.integration.syslog.config;

import org.w3c.dom.Element;

import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.beans.factory.support.BeanDefinitionBuilder;
import org.springframework.beans.factory.xml.ParserContext;
import org.springframework.integration.config.xml.AbstractOutboundChannelAdapterParser;
import org.springframework.integration.config.xml.IntegrationNamespaceUtils;
import org.springframework.util.StringUtils;

/**
 * Parser for {@code <int-syslog:outbound-channel-adapter/>}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class SyslogOutboundChannelAdapterParser extends AbstractOutboundChannelAdapterParser {

	@Override
	protected AbstractBeanDefinition parseConsumer(Element element, ParserContext parserContext) {
		BeanDefinitionBuilder builder =
				BeanDefinitionBuilder.genericBeanDefinition(SyslogSendingMessageHandlerFactoryBean.class);
		String protocol = element.getAttribute("protocol");
		if (!StringUtils.hasText(protocol)) {
			protocol = SyslogSendingMessageHandlerFactoryBean.Protocol.udp.toString();
		}
		builder.addConstructorArgValue(protocol);
		boolean hasHost = StringUtils.hasText(element.getAttribute("host"));
		boolean hasConnectionFactory = StringUtils.hasText(element.getAttribute("connection-factory"));
		if (!hasHost && !hasConnectionFactory) {
			parserContext.getReaderContext().error("'host' or 'connection-factory' is required", element);
		}
		IntegrationNamespaceUtils.setValueIfAttributeDefined(builder, element, "host");
		IntegrationNamespaceUtils.setValueIfAttributeDefined(builder, element, "port");
		IntegrationNamespaceUtils.setReferenceIfAttributeDefined(builder, element, "encoder");
		IntegrationNamespaceUtils.setReferenceIfAttributeDefined(builder, element, "connection-factory");
		IntegrationNamespaceUtils.setValueIfAttributeDefined(builder, element, "facility");
		IntegrationNamespaceUtils.setValueIfAttributeDefined(builder, element, "severity");
		IntegrationNamespaceUtils.setValueIfAttributeDefined(builder, element, "app-name", "appName");
		return builder.getBeanDefinition();
	}

}
