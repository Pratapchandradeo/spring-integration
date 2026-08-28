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

package org.springframework.integration.netty.udp.support;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.integration.ip.IpHeaders;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
class NettyUdpMessageMapperTests implements TestApplicationContextAware {

	@Test
	void fromMessageCopiesByteArrayPayload() {
		NettyUdpMessageMapper mapper = new NettyUdpMessageMapper();
		byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);
		assertThat(mapper.fromMessage(new GenericMessage<>(payload))).isEqualTo(payload);
	}

	@Test
	void fromMessageConvertsStringAsUtf8() {
		NettyUdpMessageMapper mapper = new NettyUdpMessageMapper();
		assertThat(mapper.fromMessage(new GenericMessage<>("hello")))
				.isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
	}

	@Test
	void fromMessageRejectsUnsupportedPayload() {
		NettyUdpMessageMapper mapper = new NettyUdpMessageMapper();
		assertThatIllegalArgumentException()
				.isThrownBy(() -> mapper.fromMessage(new GenericMessage<>(42)));
	}

	@Test
	void toMessageUsesPayloadAndHeaders() {
		NettyUdpMessageMapper mapper = new NettyUdpMessageMapper();
		mapper.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		byte[] payload = "data".getBytes(StandardCharsets.UTF_8);
		Message<?> message = mapper.toMessage(payload, Map.of("foo", "bar"));
		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(payload);
		assertThat(message.getHeaders().get("foo")).isEqualTo("bar");
	}

	@Test
	void createIpHeadersDoesNotLookupHostByDefault() throws Exception {
		NettyUdpMessageMapper mapper = new NettyUdpMessageMapper();
		InetSocketAddress sender = new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 4321);
		InetSocketAddress recipient = new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 9000);
		Map<String, Object> headers = mapper.createIpHeaders(sender, recipient);
		assertThat(headers.get(IpHeaders.IP_ADDRESS)).isEqualTo("127.0.0.1");
		assertThat(headers.get(IpHeaders.HOSTNAME)).isEqualTo("127.0.0.1");
		assertThat(headers.get(IpHeaders.PORT)).isEqualTo(4321);
		assertThat(headers.get(IpHeaders.PACKET_ADDRESS)).isEqualTo(sender);
		assertThat(headers.get(IpHeaders.LOCAL_ADDRESS)).isEqualTo(recipient.getAddress());
		assertThat(mapper.isLookupHost()).isFalse();
	}

}
