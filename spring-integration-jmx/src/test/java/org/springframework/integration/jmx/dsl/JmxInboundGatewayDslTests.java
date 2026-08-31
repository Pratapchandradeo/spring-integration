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

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.jmx.support.MBeanServerFactoryBean;
import org.springframework.jmx.support.ObjectNameManager;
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
class JmxInboundGatewayDslTests {

	@Autowired
	private MBeanServer mbeanServer;

	@Test
	void inboundGatewayFromDsl() throws Exception {
		ObjectName objectName = ObjectNameManager.getInstance("si:type=JmxInboundGateway,name=dslGateway");
		Object result = this.mbeanServer.invoke(objectName, "echo", new Object[] {"dsl"},
				new String[] {String.class.getName()});
		assertThat(result).isEqualTo("DSL");
	}

	@Configuration
	@EnableIntegration
	static class Config {

		@Bean
		MBeanServerFactoryBean mbeanServer() {
			return new MBeanServerFactoryBean();
		}

		@Bean
		IntegrationFlow jmxInboundFlow(MBeanServer mbeanServer) {
			return IntegrationFlow.from(
							Jmx.inboundGateway(mbeanServer)
									.objectName("si:type=JmxInboundGateway,name=dslGateway")
									.operationName("echo")
									.operationDescription("Echo payload")
									.parameterDescription("Value to echo")
									.replyTimeout(5000))
					.transform(String.class, String::toUpperCase)
					.get();
		}

	}

}
