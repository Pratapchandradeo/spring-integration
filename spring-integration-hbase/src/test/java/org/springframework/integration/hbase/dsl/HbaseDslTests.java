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

package org.springframework.integration.hbase.dsl;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.FluxMessageChannel;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.dsl.Pollers;
import org.springframework.integration.hbase.outbound.HbaseMessageHandler;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.PollableChannel;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * @author Pratap
 *
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
class HbaseDslTests {

	@Autowired
	@Qualifier("hbaseWriteFlow.input")
	MessageChannel writeInput;

	@Autowired
	@Qualifier("hbaseGetFlow.input")
	MessageChannel getInput;

	@Autowired
	FluxMessageChannel resultChannel;

	@Autowired
	PollableChannel inboundChannel;

	@Autowired
	AsyncConnection connection;

	@Autowired
	AsyncTable<AdvancedScanResultConsumer> table;

	@Test
	void dslWriteUsesPutAll() {
		List<Put> puts = List.of(put("r1"), put("r2"));
		this.writeInput.send(new GenericMessage<>(puts));
		verify(this.table).putAll(puts);
	}

	@Test
	void dslGatewayReturnsMono() {
		Get get = new Get(Bytes.toBytes("r1"));
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.get(get)).willReturn(CompletableFuture.completedFuture(result));

		this.getInput.send(new GenericMessage<>(get));

		StepVerifier.create(Mono.from(this.resultChannel).map(Message::getPayload).cast(Result.class))
				.expectNext(result)
				.thenCancel()
				.verify();
	}

	@Test
	void dslInboundPollsScan() {
		Message<?> message = this.inboundChannel.receive(5_000);
		assertThat(message).isNotNull();
		assertThat((List<?>) message.getPayload()).hasSize(1);
	}

	private static Put put(String row) {
		Put put = new Put(Bytes.toBytes(row));
		put.addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
		return put;
	}

	@Configuration
	@EnableIntegration
	static class Config {

		@SuppressWarnings("unchecked")
		@Bean
		AsyncTable<AdvancedScanResultConsumer> table() {
			AsyncTable<AdvancedScanResultConsumer> table = mock(AsyncTable.class);
			given(table.putAll(anyList())).willReturn(CompletableFuture.completedFuture(null));
			given(table.scanAll(any(Scan.class)))
					.willReturn(CompletableFuture.completedFuture(
							List.of(Result.create(new org.apache.hadoop.hbase.Cell[0]))));
			return table;
		}

		@Bean
		AsyncConnection connection(AsyncTable<AdvancedScanResultConsumer> table) {
			AsyncConnection connection = mock(AsyncConnection.class);
			given(connection.getTable(any(TableName.class))).willReturn(table);
			return connection;
		}

		@Bean
		IntegrationFlow hbaseWriteFlow(AsyncConnection connection) {
			return IntegrationFlow.from("hbaseWriteFlow.input")
					.handle(Hbase.outboundChannelAdapter(connection)
							.tableName("orders")
							.type(HbaseMessageHandler.Type.PUT), e -> e.async(false))
					.get();
		}

		@Bean
		IntegrationFlow hbaseGetFlow(AsyncConnection connection) {
			return IntegrationFlow.from("hbaseGetFlow.input")
					.handle(Hbase.outboundGateway(connection, HbaseMessageHandler.Type.GET)
							.tableName("orders"))
					.channel(resultChannel())
					.get();
		}

		@Bean
		FluxMessageChannel resultChannel() {
			return new FluxMessageChannel();
		}

		@Bean
		IntegrationFlow hbasePollFlow(AsyncConnection connection) {
			return IntegrationFlow
					.from(Hbase.inboundChannelAdapter(connection, "orders")
									.scan(new Scan().setLimit(10)),
							e -> e.poller(Pollers.fixedDelay(50).maxMessagesPerPoll(1)))
					.channel(inboundChannel())
					.get();
		}

		@Bean
		PollableChannel inboundChannel() {
			return new QueueChannel();
		}

	}

}
