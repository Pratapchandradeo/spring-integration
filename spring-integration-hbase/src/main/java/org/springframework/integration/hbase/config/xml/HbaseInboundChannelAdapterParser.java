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

package org.springframework.integration.hbase.config.xml;

import org.w3c.dom.Element;

import org.springframework.beans.BeanMetadataElement;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.support.BeanDefinitionBuilder;
import org.springframework.beans.factory.xml.ParserContext;
import org.springframework.integration.config.xml.AbstractPollingInboundChannelAdapterParser;
import org.springframework.integration.config.xml.IntegrationNamespaceUtils;
import org.springframework.integration.hbase.inbound.HbaseMessageSource;
import org.springframework.util.StringUtils;

/**
 * The parser for the {@code <int-hbase:inbound-channel-adapter>}.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class HbaseInboundChannelAdapterParser extends AbstractPollingInboundChannelAdapterParser {

	@Override
	protected boolean shouldGenerateIdAsFallback() {
		return true;
	}

	@Override
	protected BeanMetadataElement parseSource(Element element, ParserContext parserContext) {
		BeanDefinitionBuilder builder = BeanDefinitionBuilder.genericBeanDefinition(HbaseMessageSource.class);

		String connection = element.getAttribute("connection");
		if (!StringUtils.hasText(connection)) {
			parserContext.getReaderContext().error("'connection' is required", element);
		}
		builder.addConstructorArgReference(connection);

		BeanDefinition tableNameExpressionDef =
				IntegrationNamespaceUtils.createExpressionDefinitionFromValueOrExpression("table",
						"table-expression", parserContext, element, true);
		builder.addConstructorArgValue(tableNameExpressionDef);

		BeanDefinition scanExpressionDef =
				IntegrationNamespaceUtils.createExpressionDefIfAttributeDefined("scan-expression", element);
		if (scanExpressionDef != null) {
			builder.addPropertyValue("scanExpression", scanExpressionDef);
		}

		IntegrationNamespaceUtils.setValueIfAttributeDefined(builder, element, "expect-single-result",
				"expectSingleResult");
		IntegrationNamespaceUtils.setReferenceIfAttributeDefined(builder, element, "row-mapper", "rowMapper");
		return builder.getBeanDefinition();
	}

}
