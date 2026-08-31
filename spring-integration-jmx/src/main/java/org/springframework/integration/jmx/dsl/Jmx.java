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

import org.springframework.util.Assert;

/**
 * The factory for Spring Integration JMX components.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public final class Jmx {

	/**
	 * Create a {@link JmxInboundGatewaySpec} for an inbound gateway that registers
	 * with the provided {@link MBeanServer}.
	 * @param server the MBean server
	 * @return the spec
	 */
	public static JmxInboundGatewaySpec inboundGateway(MBeanServer server) {
		Assert.notNull(server, "'server' must not be null");
		return new JmxInboundGatewaySpec(server);
	}

	private Jmx() {
	}

}
