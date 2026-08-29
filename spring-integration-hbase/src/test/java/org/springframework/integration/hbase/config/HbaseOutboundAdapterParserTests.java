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

package org.springframework.integration.hbase.config;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.integration.hbase.inbound.HbaseMessageSource;
import org.springframework.integration.hbase.outbound.HbaseMessageHandler;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Pratap
 *
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
class HbaseOutboundAdapterParserTests {

	@Autowired
	private ApplicationContext context;

	@Test
	void outboundAdapterConfig() {
		HbaseMessageHandler handler =
				TestUtils.getPropertyValue(this.context.getBean("outbound1"), "handler");

		assertThat(TestUtils.<String>getPropertyValue(handler, "componentName")).isEqualTo("outbound1");
		assertThat(TestUtils.<HbaseMessageHandler.Type>getPropertyValue(handler, "type"))
				.isEqualTo(HbaseMessageHandler.Type.PUT);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "connection"))
				.isSameAs(this.context.getBean("hbaseConnection"));
		assertThat(TestUtils.<Boolean>getPropertyValue(handler, "async")).isFalse();
		assertThat(TestUtils.<Boolean>getPropertyValue(handler, "producesReply")).isFalse();
	}

	@Test
	void outboundGatewayConfig() {
		HbaseMessageHandler handler =
				TestUtils.getPropertyValue(this.context.getBean("outgateway"), "handler");

		assertThat(TestUtils.<Boolean>getPropertyValue(handler, "producesReply")).isTrue();
		assertThat(TestUtils.<HbaseMessageHandler.Type>getPropertyValue(handler, "type"))
				.isEqualTo(HbaseMessageHandler.Type.GET);
		assertThat(TestUtils.<Object>getPropertyValue(handler, "connection"))
				.isSameAs(this.context.getBean("hbaseConnection"));
	}

	@Test
	void inboundAdapterConfig() {
		HbaseMessageSource source =
				TestUtils.getPropertyValue(this.context.getBean("inbound1"), "source");

		assertThat(TestUtils.<Object>getPropertyValue(source, "connection"))
				.isSameAs(this.context.getBean("hbaseConnection"));
		assertThat(TestUtils.<Boolean>getPropertyValue(source, "expectSingleResult")).isTrue();
	}

}
