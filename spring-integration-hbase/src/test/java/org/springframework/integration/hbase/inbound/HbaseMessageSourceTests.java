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

package org.springframework.integration.hbase.inbound;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.integration.hbase.HbaseIntegrationTestConfig;
import org.springframework.messaging.Message;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * @author Pratap
 *
 * @since 7.2
 */
class HbaseMessageSourceTests {

	private AsyncConnection connection;

	private AsyncTable<AdvancedScanResultConsumer> table;

	private AnnotationConfigApplicationContext context;

	@BeforeEach
	@SuppressWarnings("unchecked")
	void setup() {
		this.connection = mock(AsyncConnection.class);
		this.table = mock(AsyncTable.class);
		given(this.connection.getTable(any(TableName.class))).willReturn(this.table);
		this.context = new AnnotationConfigApplicationContext();
		this.context.register(HbaseIntegrationTestConfig.class);
		this.context.refresh();
	}

	@AfterEach
	void tearDown() {
		if (this.context != null) {
			this.context.close();
		}
	}

	@Test
	void receiveReturnsMappedList() {
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.scanAll(any(Scan.class))).willReturn(CompletableFuture.completedFuture(List.of(result)));

		HbaseMessageSource source = source();
		Message<?> message = source.receive();

		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isInstanceOf(List.class);
		assertThat((List<?>) message.getPayload()).hasSize(1);
		verify(this.connection).getTable(TableName.valueOf("orders"));
	}

	@Test
	void emptyScanReturnsNull() {
		given(this.table.scanAll(any(Scan.class))).willReturn(CompletableFuture.completedFuture(List.of()));

		assertThat(source().receive()).isNull();
	}

	@Test
	void expectSingleResultReturnsOne() {
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.scanAll(any(Scan.class))).willReturn(CompletableFuture.completedFuture(List.of(result)));

		HbaseMessageSource source = source();
		source.setExpectSingleResult(true);
		Message<?> message = source.receive();

		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isSameAs(result);
	}

	@Test
	void expectSingleResultFailsWhenMultipleRows() {
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.scanAll(any(Scan.class)))
				.willReturn(CompletableFuture.completedFuture(List.of(result, result)));

		HbaseMessageSource source = source();
		source.setExpectSingleResult(true);
		assertThatIllegalArgumentException()
				.isThrownBy(source::receive)
				.withMessageContaining("expectSingleResult");
	}

	@Test
	void rowMapperIsApplied() {
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.scanAll(any(Scan.class))).willReturn(CompletableFuture.completedFuture(List.of(result)));

		HbaseMessageSource source = source();
		source.setRowMapper(r -> "mapped");
		Message<?> message = source.receive();

		assertThat(message).isNotNull();
		assertThat(message.getPayload()).isEqualTo(List.of("mapped"));
	}

	private HbaseMessageSource source() {
		HbaseMessageSource source = new HbaseMessageSource(this.connection, "orders");
		source.setBeanFactory(this.context);
		source.afterPropertiesSet();
		return source;
	}

}
