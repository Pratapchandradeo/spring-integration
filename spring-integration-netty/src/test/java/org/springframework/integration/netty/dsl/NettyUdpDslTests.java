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

package org.springframework.integration.netty.dsl;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import reactor.netty.resources.LoopResources;
import reactor.netty.udp.UdpServer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.dsl.context.IntegrationFlowContext;
import org.springframework.integration.netty.udp.inbound.NettyUdpMessageProducer;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.GenericMessage;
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
class NettyUdpDslTests {

	@Autowired
	@Qualifier("udpIn")
	NettyUdpMessageProducer udpIn;

	@Autowired
	@Qualifier("fromUdp")
	PollableChannel fromUdp;

	@Autowired
	IntegrationFlowContext integrationFlowContext;

	@Test
	void inboundAndOutboundDslExchangeDatagrams() {
		int port = this.udpIn.getBoundPort();
		assertThat(port).isPositive();

		IntegrationFlow outboundFlow =
				IntegrationFlow.from("udpOutboundRequests")
						.handle(NettyUdp.outboundAdapter("127.0.0.1", port))
						.get();
		IntegrationFlowContext.IntegrationFlowRegistration registration =
				this.integrationFlowContext.registration(outboundFlow).register();
		try {
			MessageChannel outboundRequests = registration.getInputChannel();
			outboundRequests.send(new GenericMessage<>("dsl-hello"));
			Message<?> received = this.fromUdp.receive(10_000);
			assertThat(received).isNotNull();
			assertThat(received.getPayload()).isEqualTo("dsl-hello".getBytes(StandardCharsets.UTF_8));
		}
		finally {
			registration.destroy();
		}
	}

	@Configuration
	@EnableIntegration
	static class Config {

		@Bean
		LoopResources udpLoopResources() {
			return LoopResources.create("dsl-udp", 2, true);
		}

		@Bean
		IntegrationFlow udpInboundFlow(LoopResources udpLoopResources) {
			UdpServer server = UdpServer.create()
					.host("127.0.0.1")
					.port(0)
					.runOn(udpLoopResources);
			return IntegrationFlow
					.from(NettyUdp.inboundAdapter(server).id("udpIn"))
					.channel(fromUdp())
					.get();
		}

		@Bean
		QueueChannel fromUdp() {
			return new QueueChannel();
		}

	}

}
