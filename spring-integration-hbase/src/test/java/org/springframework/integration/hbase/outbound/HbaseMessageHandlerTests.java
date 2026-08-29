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

package org.springframework.integration.hbase.outbound;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.expression.common.LiteralExpression;
import org.springframework.integration.hbase.HbaseIntegrationTestConfig;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.integration.hbase.support.HbaseHeaders;
import org.springframework.integration.hbase.support.HbaseMutation;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * @author Pratap
 *
 * @since 7.2
 */
class HbaseMessageHandlerTests {

	private static final byte[] FAMILY = Bytes.toBytes("cf");

	private static final byte[] QUALIFIER = Bytes.toBytes("q");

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
	void putSingleUsesPut() {
		Put put = put("row-1", "v1");
		given(this.table.put(put)).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(put));

		verify(this.table).put(put);
		verify(this.table, never()).putAll(anyList());
	}

	@Test
	void putListUsesPutAll() {
		List<Put> puts = List.of(put("row-1", "v1"), put("row-2", "v2"));
		given(this.table.putAll(puts)).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(puts));

		verify(this.table).putAll(puts);
		verify(this.table, never()).put(any(Put.class));
	}

	@Test
	void putMutationListUsesPutAll() {
		List<HbaseMutation> mutations = List.of(
				HbaseMutation.put("r1", "cf", "q", Bytes.toBytes("a")),
				HbaseMutation.put("r2", "cf", "q", Bytes.toBytes("b")));
		given(this.table.putAll(anyList())).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(mutations));

		@SuppressWarnings("unchecked")
		ArgumentCaptor<List<Put>> captor = ArgumentCaptor.forClass(List.class);
		verify(this.table).putAll(captor.capture());
		assertThat(captor.getValue()).hasSize(2);
		verify(this.table, never()).put(any(Put.class));
	}

	@Test
	void putMutationUsesPut() {
		HbaseMutation mutation = HbaseMutation.put("row-1", "cf", "q", Bytes.toBytes("v1"));
		given(this.table.put(any(Put.class))).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(mutation));

		verify(this.table).put(any(Put.class));
		verify(this.table, never()).putAll(anyList());
	}

	@Test
	void deleteSingleUsesDelete() {
		Delete delete = new Delete(Bytes.toBytes("row-1"));
		given(this.table.delete(delete)).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(delete));

		verify(this.table).delete(delete);
		verify(this.table, never()).deleteAll(anyList());
	}

	@Test
	void deleteListUsesDeleteAll() {
		List<Delete> deletes = List.of(new Delete(Bytes.toBytes("r1")), new Delete(Bytes.toBytes("r2")));
		given(this.table.deleteAll(deletes)).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(deletes));

		verify(this.table).deleteAll(deletes);
		verify(this.table, never()).delete(any(Delete.class));
	}

	@Test
	void getGatewayReturnsResult() {
		Get get = new Get(Bytes.toBytes("row-1"));
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.get(get)).willReturn(CompletableFuture.completedFuture(result));

		HbaseMessageHandler handler = handler(true);
		handler.setType(HbaseMessageHandler.Type.GET);
		handler.afterPropertiesSet();

		Object reply = handler.handleRequestMessage(new GenericMessage<>(get));
		assertThat(reply).isInstanceOf(Mono.class);
		StepVerifier.create(((Mono<?>) reply).cast(Result.class))
				.expectNext(result)
				.verifyComplete();
	}

	@Test
	void getAllUsesBulkApi() {
		List<Get> gets = List.of(new Get(Bytes.toBytes("r1")), new Get(Bytes.toBytes("r2")));
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.getAll(gets)).willReturn(CompletableFuture.completedFuture(List.of(result, result)));

		HbaseMessageHandler handler = handler(true);
		handler.setType(HbaseMessageHandler.Type.GET);
		handler.afterPropertiesSet();

		Object reply = handler.handleRequestMessage(new GenericMessage<>(gets));
		StepVerifier.create((Mono<?>) reply)
				.assertNext(payload -> assertThat((List<?>) payload).hasSize(2))
				.verifyComplete();
		verify(this.table).getAll(gets);
		verify(this.table, never()).get(any(Get.class));
	}

	@Test
	void getStringRowKeyWhenTypeIsGet() {
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.get(any(Get.class))).willReturn(CompletableFuture.completedFuture(result));

		HbaseMessageHandler handler = handler(true);
		handler.setType(HbaseMessageHandler.Type.GET);
		handler.afterPropertiesSet();

		Object reply = handler.handleRequestMessage(new GenericMessage<>("row-1"));
		StepVerifier.create(((Mono<?>) reply).cast(Result.class))
				.expectNext(result)
				.verifyComplete();
	}

	@Test
	void scanUsesScanAll() {
		Scan scan = new Scan();
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.scanAll(scan)).willReturn(CompletableFuture.completedFuture(List.of(result)));

		HbaseMessageHandler handler = handler(true);
		handler.setType(HbaseMessageHandler.Type.SCAN);
		handler.afterPropertiesSet();

		Object reply = handler.handleRequestMessage(new GenericMessage<>(scan));
		StepVerifier.create((Mono<?>) reply)
				.assertNext(payload -> assertThat((List<?>) payload).hasSize(1))
				.verifyComplete();
	}

	@Test
	void mutateListUsesBatchAll() {
		List<Row> mutations = List.of(put("r1", "v1"), new Delete(Bytes.toBytes("r2")));
		given(this.table.batchAll(mutations)).willReturn(CompletableFuture.completedFuture(List.of(new Object(), new Object())));

		HbaseMessageHandler handler = handler(false);
		handler.setType(HbaseMessageHandler.Type.MUTATE);
		handler.afterPropertiesSet();
		handler.handleMessage(new GenericMessage<>(mutations));

		verify(this.table).batchAll(mutations);
	}

	@Test
	void tableNameExpressionIsUsed() {
		Put put = put("row-1", "v1");
		given(this.table.put(put)).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = new HbaseMessageHandler(this.connection);
		handler.setTableNameExpression(new LiteralExpression("from-expression"));
		handler.setBeanFactory(this.context);
		handler.afterPropertiesSet();
		handler.handleMessage(new GenericMessage<>(put));

		verify(this.connection).getTable(TableName.valueOf("from-expression"));
	}

	@Test
	void getPayloadOnAdapterFails() {
		HbaseMessageHandler handler = handler(false);
		assertThatIllegalArgumentException()
				.isThrownBy(() -> handler.handleRequestMessage(new GenericMessage<>(new Get(Bytes.toBytes("r1")))))
				.withMessageContaining("producesReply");
	}

	@Test
	void syncFailurePropagates() {
		Put put = put("row-1", "v1");
		given(this.table.put(put)).willReturn(CompletableFuture.failedFuture(new IllegalStateException("hbase down")));

		HbaseMessageHandler handler = handler(false);
		handler.setAsync(false);
		assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> handler.handleMessage(new GenericMessage<>(put))))
				.isInstanceOf(MessageHandlingException.class)
				.hasRootCauseMessage("hbase down");
	}

	@Test
	void tableHeaderOverridesConfiguredTable() {
		Put put = put("row-1", "v1");
		given(this.table.put(put)).willReturn(CompletableFuture.completedFuture(null));

		HbaseMessageHandler handler = handler(false);
		Message<Put> message = MessageBuilder.withPayload(put)
				.setHeader(HbaseHeaders.TABLE_NAME, "other")
				.build();
		handler.handleMessage(message);

		verify(this.connection).getTable(TableName.valueOf("other"));
	}

	@Test
	void blockingModeReturnsUnwrappedReply() {
		Get get = new Get(Bytes.toBytes("row-1"));
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.get(get)).willReturn(CompletableFuture.completedFuture(result));

		HbaseMessageHandler handler = handler(true);
		handler.setType(HbaseMessageHandler.Type.GET);
		handler.setAsync(false);
		handler.afterPropertiesSet();

		Object reply = handler.handleRequestMessage(new GenericMessage<>(get));
		assertThat(reply).isSameAs(result);
	}

	@Test
	void getWithoutProducesReplyFailsOnInit() {
		HbaseMessageHandler handler = new HbaseMessageHandler(this.connection, HbaseMessageHandler.Type.GET);
		handler.setTableName("orders");
		handler.setBeanFactory(this.context);
		assertThatIllegalArgumentException()
				.isThrownBy(handler::afterPropertiesSet)
				.withMessageContaining("producesReply");
	}

	@Test
	void emptyPutListDoesNotCallClient() {
		HbaseMessageHandler handler = handler(false);
		handler.handleMessage(new GenericMessage<>(List.of()));
		verify(this.table, never()).putAll(anyList());
		verify(this.table, never()).put(any(Put.class));
	}

	@Test
	void missingTableNameFails() {
		HbaseMessageHandler handler = new HbaseMessageHandler(this.connection);
		handler.setBeanFactory(this.context);
		handler.afterPropertiesSet();
		assertThatIllegalStateException()
				.isThrownBy(() -> handler.handleRequestMessage(new GenericMessage<>(put("r1", "v"))))
				.withMessageContaining("table");
	}

	@Test
	void rowMapperIsApplied() {
		Get get = new Get(Bytes.toBytes("row-1"));
		Result result = Result.create(new org.apache.hadoop.hbase.Cell[0]);
		given(this.table.get(get)).willReturn(CompletableFuture.completedFuture(result));

		HbaseMessageHandler handler = handler(true);
		handler.setType(HbaseMessageHandler.Type.GET);
		handler.setRowMapper(r -> "mapped");
		handler.setAsync(false);
		handler.afterPropertiesSet();

		assertThat(handler.handleRequestMessage(new GenericMessage<>(get))).isEqualTo("mapped");
	}

	private HbaseMessageHandler handler(boolean producesReply) {
		HbaseMessageHandler handler = new HbaseMessageHandler(this.connection);
		handler.setTableName("orders");
		handler.setProducesReply(producesReply);
		handler.setBeanFactory(this.context);
		if (!producesReply) {
			handler.afterPropertiesSet();
		}
		return handler;
	}

	private static Put put(String row, String value) {
		Put put = new Put(Bytes.toBytes(row));
		put.addColumn(FAMILY, QUALIFIER, Bytes.toBytes(value));
		return put;
	}

}
