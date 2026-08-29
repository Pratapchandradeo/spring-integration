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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.common.LiteralExpression;
import org.springframework.integration.expression.ExpressionUtils;
import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.integration.hbase.support.HbaseHeaders;
import org.springframework.integration.hbase.support.HbaseMutation;
import org.springframework.messaging.Message;
import org.springframework.util.Assert;

/**
 * An {@link AbstractReplyProducingMessageHandler} for Apache HBase outbound operations.
 * <p>
 * The handler is asynchronous by default ({@link #setAsync(boolean) setAsync(true)}) and
 * delegates to {@link AsyncTable}. In one-way mode the result is subscribed (or blocked
 * when async is false). In request-reply mode the {@link Mono} is returned, or
 * {@link Mono#block()} is called when async is false.
 * <p>
 * A {@link List} payload uses the native bulk APIs ({@code putAll}, {@code deleteAll},
 * {@code getAll}, {@code batchAll}) instead of looping single-row calls.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class HbaseMessageHandler extends AbstractReplyProducingMessageHandler {

	private final AsyncConnection connection;

	private Type type = Type.PUT;

	private boolean producesReply;

	@Nullable
	private Expression tableNameExpression;

	@Nullable
	private Scan scan;

	@Nullable
	private Expression scanExpression;

	@Nullable
	private Function<Result, ?> rowMapper;

	@SuppressWarnings("NullAway.Init")
	private EvaluationContext evaluationContext;

	/**
	 * Construct a handler for the provided connection in {@link Type#PUT} mode.
	 * @param connection the HBase async connection
	 */
	public HbaseMessageHandler(AsyncConnection connection) {
		this(connection, Type.PUT);
	}

	/**
	 * Construct a handler for the provided connection and operation type.
	 * @param connection the HBase async connection
	 * @param type the operation type
	 */
	@SuppressWarnings("this-escape")
	public HbaseMessageHandler(AsyncConnection connection, Type type) {
		Assert.notNull(connection, "'connection' must not be null");
		Assert.notNull(type, "'type' must not be null");
		this.connection = connection;
		this.type = type;
		setAsync(true);
	}

	/**
	 * Set a static table name.
	 * @param tableName the table name
	 */
	public void setTableName(String tableName) {
		Assert.hasText(tableName, "'tableName' must not be empty");
		this.tableNameExpression = new LiteralExpression(tableName);
	}

	/**
	 * Set a SpEL expression that evaluates to a table name against the request message.
	 * @param tableNameExpression the expression
	 */
	public void setTableNameExpression(Expression tableNameExpression) {
		Assert.notNull(tableNameExpression, "'tableNameExpression' must not be null");
		this.tableNameExpression = tableNameExpression;
	}

	/**
	 * Configure whether this handler produces a reply (gateway) or is one-way (adapter).
	 * @param producesReply true to act as an outbound gateway
	 */
	public void setProducesReply(boolean producesReply) {
		this.producesReply = producesReply;
	}

	/**
	 * Set the default operation type used when the payload type cannot be inferred.
	 * @param type the operation type
	 */
	public void setType(Type type) {
		Assert.notNull(type, "'type' must not be null");
		this.type = type;
	}

	/**
	 * Set a default {@link Scan} used in {@link Type#SCAN} mode when the payload is not a
	 * {@link Scan}.
	 * @param scan the scan
	 */
	public void setScan(Scan scan) {
		Assert.notNull(scan, "'scan' must not be null");
		this.scan = scan;
	}

	/**
	 * Set a SpEL expression that evaluates to a {@link Scan} against the request message.
	 * @param scanExpression the expression
	 */
	public void setScanExpression(Expression scanExpression) {
		Assert.notNull(scanExpression, "'scanExpression' must not be null");
		this.scanExpression = scanExpression;
	}

	/**
	 * Optionally map each {@link Result} before it is returned from a GET or SCAN.
	 * @param rowMapper the mapper
	 */
	public void setRowMapper(Function<Result, ?> rowMapper) {
		Assert.notNull(rowMapper, "'rowMapper' must not be null");
		this.rowMapper = rowMapper;
	}

	@Override
	public String getComponentType() {
		return "hbase:outbound-" + (this.producesReply ? "gateway" : "channel-adapter");
	}

	@Override
	protected void doInit() {
		super.doInit();
		if ((this.type == Type.GET || this.type == Type.SCAN) && !this.producesReply) {
			throw new IllegalArgumentException(
					"GET and SCAN operations require outbound gateway mode (producesReply=true)");
		}
		this.evaluationContext = ExpressionUtils.createStandardEvaluationContext(getBeanFactory());
	}

	@Override
	@Nullable
	protected Object handleRequestMessage(Message<?> requestMessage) {
		Object payload = requestMessage.getPayload();
		Assert.notNull(payload, "payload must not be null");
		TableName tableName = resolveTableName(requestMessage);
		AsyncTable<?> table = this.connection.getTable(tableName);
		Type typeToUse = inferType(payload);
		if ((typeToUse == Type.GET || typeToUse == Type.SCAN) && !this.producesReply) {
			throw new IllegalArgumentException(
					"GET and SCAN operations require outbound gateway mode (producesReply=true)");
		}
		Mono<?> result =
				switch (typeToUse) {
					case PUT -> handlePut(table, payload);
					case DELETE -> handleDelete(table, payload);
					case GET -> handleGet(table, payload);
					case SCAN -> handleScan(table, payload, requestMessage);
					case MUTATE -> handleMutate(table, payload);
				};

		if (this.producesReply) {
			return isAsync() ? result : result.block();
		}
		else {
			if (isAsync()) {
				result.subscribe(null, ex -> this.logger.error(ex, "HBase outbound operation failed"));
			}
			else {
				result.block();
			}
			return null;
		}
	}

	private Mono<Integer> handlePut(AsyncTable<?> table, Object payload) {
		if (payload instanceof Put put) {
			return Mono.fromFuture(table.put(put)).thenReturn(1);
		}
		if (payload instanceof HbaseMutation mutation) {
			return Mono.fromFuture(table.put(mutation.toPut())).thenReturn(1);
		}
		if (payload instanceof List<?> list) {
			if (list.isEmpty()) {
				return Mono.just(0);
			}
			List<Put> puts = convertPuts(list);
			return Mono.fromFuture(table.putAll(puts)).thenReturn(puts.size());
		}
		throw new IllegalArgumentException(
				"PUT expects a Put, HbaseMutation or List of those, but was: " + payload.getClass().getName());
	}

	private Mono<Integer> handleDelete(AsyncTable<?> table, Object payload) {
		if (payload instanceof Delete delete) {
			return Mono.fromFuture(table.delete(delete)).thenReturn(1);
		}
		if (payload instanceof HbaseMutation mutation) {
			return Mono.fromFuture(table.delete(mutation.toDelete())).thenReturn(1);
		}
		if (payload instanceof List<?> list) {
			if (list.isEmpty()) {
				return Mono.just(0);
			}
			List<Delete> deletes = convertDeletes(list);
			return Mono.fromFuture(table.deleteAll(deletes)).thenReturn(deletes.size());
		}
		throw new IllegalArgumentException(
				"DELETE expects a Delete, HbaseMutation or List of those, but was: " + payload.getClass().getName());
	}

	private Mono<?> handleGet(AsyncTable<?> table, Object payload) {
		if (payload instanceof Get get) {
			return Mono.fromFuture(table.get(get)).map(this::mapOne);
		}
		if (payload instanceof String row) {
			return Mono.fromFuture(table.get(new Get(Bytes.toBytes(row)))).map(this::mapOne);
		}
		if (payload instanceof byte[] row) {
			return Mono.fromFuture(table.get(new Get(row))).map(this::mapOne);
		}
		if (payload instanceof List<?> list) {
			if (list.isEmpty()) {
				return Mono.just(List.of());
			}
			List<Get> gets = convertGets(list);
			return Mono.fromFuture(table.getAll(gets)).map(this::mapMany);
		}
		throw new IllegalArgumentException(
				"GET expects a Get, row key (String or byte[]) or List of Get, but was: "
						+ payload.getClass().getName());
	}

	private Mono<?> handleScan(AsyncTable<?> table, Object payload, Message<?> requestMessage) {
		Scan scan;
		if (payload instanceof Scan payloadScan) {
			scan = payloadScan;
		}
		else {
			scan = resolveScan(requestMessage);
		}
		return Mono.fromFuture(table.scanAll(scan)).map(this::mapMany);
	}

	private Mono<Integer> handleMutate(AsyncTable<?> table, Object payload) {
		if (payload instanceof RowMutations rowMutations) {
			return Mono.fromFuture(table.mutateRow(rowMutations)).thenReturn(1);
		}
		if (payload instanceof List<?> list) {
			if (list.isEmpty()) {
				return Mono.just(0);
			}
			List<Row> actions = convertRows(list);
			return Mono.fromFuture(table.batchAll(actions)).map(List::size);
		}
		throw new IllegalArgumentException(
				"MUTATE expects a RowMutations or List of Mutation/HbaseMutation, but was: "
						+ payload.getClass().getName());
	}

	private Type inferType(Object payload) {
		if (payload instanceof Put || isHomogeneousListOf(payload, Put.class)
				|| isMutationOfType(payload, HbaseMutation.Type.PUT)) {
			return Type.PUT;
		}
		if (payload instanceof Delete || isHomogeneousListOf(payload, Delete.class)
				|| isMutationOfType(payload, HbaseMutation.Type.DELETE)) {
			return Type.DELETE;
		}
		if (payload instanceof Get || isHomogeneousListOf(payload, Get.class) || payload instanceof String
				|| payload instanceof byte[]) {
			if (payload instanceof String || payload instanceof byte[]) {
				return this.type == Type.GET ? Type.GET : this.type;
			}
			return Type.GET;
		}
		if (payload instanceof Scan) {
			return Type.SCAN;
		}
		if (payload instanceof RowMutations || isHomogeneousListOf(payload, Mutation.class)
				|| isHomogeneousListOf(payload, HbaseMutation.class) || isHomogeneousListOf(payload, Row.class)) {
			return Type.MUTATE;
		}
		return this.type;
	}

	private static boolean isHomogeneousListOf(Object payload, Class<?> elementType) {
		if (!(payload instanceof List<?> list) || list.isEmpty()) {
			return false;
		}
		for (Object element : list) {
			if (!elementType.isInstance(element)) {
				return false;
			}
		}
		return true;
	}

	private static boolean isMutationOfType(Object payload, HbaseMutation.Type mutationType) {
		if (payload instanceof HbaseMutation mutation) {
			return mutation.getType() == mutationType;
		}
		if (payload instanceof List<?> list && !list.isEmpty() && list.get(0) instanceof HbaseMutation first) {
			if (first.getType() != mutationType) {
				return false;
			}
			for (Object element : list) {
				if (!(element instanceof HbaseMutation mutation) || mutation.getType() != mutationType) {
					return false;
				}
			}
			return true;
		}
		return false;
	}

	private static List<Put> convertPuts(List<?> list) {
		List<Put> puts = new ArrayList<>(list.size());
		for (Object element : list) {
			if (element instanceof Put put) {
				puts.add(put);
			}
			else if (element instanceof HbaseMutation mutation) {
				puts.add(mutation.toPut());
			}
			else {
				throw new IllegalArgumentException(
						"PUT list elements must be Put or HbaseMutation, but was: "
								+ (element != null ? element.getClass().getName() : "null"));
			}
		}
		return puts;
	}

	private static List<Delete> convertDeletes(List<?> list) {
		List<Delete> deletes = new ArrayList<>(list.size());
		for (Object element : list) {
			if (element instanceof Delete delete) {
				deletes.add(delete);
			}
			else if (element instanceof HbaseMutation mutation) {
				deletes.add(mutation.toDelete());
			}
			else {
				throw new IllegalArgumentException(
						"DELETE list elements must be Delete or HbaseMutation, but was: "
								+ (element != null ? element.getClass().getName() : "null"));
			}
		}
		return deletes;
	}

	private static List<Get> convertGets(List<?> list) {
		List<Get> gets = new ArrayList<>(list.size());
		for (Object element : list) {
			if (element instanceof Get get) {
				gets.add(get);
			}
			else if (element instanceof String row) {
				gets.add(new Get(Bytes.toBytes(row)));
			}
			else if (element instanceof byte[] row) {
				gets.add(new Get(row));
			}
			else {
				throw new IllegalArgumentException(
						"GET list elements must be Get, String or byte[], but was: "
								+ (element != null ? element.getClass().getName() : "null"));
			}
		}
		return gets;
	}

	private static List<Row> convertRows(List<?> list) {
		List<Row> actions = new ArrayList<>(list.size());
		for (Object element : list) {
			if (element instanceof Row row) {
				actions.add(row);
			}
			else if (element instanceof HbaseMutation mutation) {
				actions.add(mutation.toMutation());
			}
			else {
				throw new IllegalArgumentException(
						"MUTATE list elements must be Row or HbaseMutation, but was: "
								+ (element != null ? element.getClass().getName() : "null"));
			}
		}
		return actions;
	}

	private TableName resolveTableName(Message<?> requestMessage) {
		Object header = requestMessage.getHeaders().get(HbaseHeaders.TABLE_NAME);
		if (header != null) {
			return convertTableName(header);
		}
		Assert.state(this.tableNameExpression != null,
				"A table name, tableNameExpression, or '" + HbaseHeaders.TABLE_NAME + "' header is required");
		Object value = this.tableNameExpression.getValue(this.evaluationContext, requestMessage);
		Assert.notNull(value, "'tableNameExpression' must not evaluate to null");
		return convertTableName(value);
	}

	private static TableName convertTableName(Object tableName) {
		if (tableName instanceof TableName name) {
			return name;
		}
		if (tableName instanceof String name) {
			Assert.hasText(name, "table name must not be empty");
			return TableName.valueOf(name);
		}
		if (tableName instanceof byte[] name) {
			return TableName.valueOf(name);
		}
		throw new IllegalArgumentException(
				"Table name must be a String, byte[] or TableName, but was: " + tableName.getClass().getName());
	}

	private Scan resolveScan(Message<?> requestMessage) {
		if (this.scanExpression != null) {
			Object value = this.scanExpression.getValue(this.evaluationContext, requestMessage);
			if (value instanceof Scan resolved) {
				return resolved;
			}
			if (value != null) {
				throw new IllegalArgumentException(
						"'scanExpression' must evaluate to a Scan, but was: " + value.getClass().getName());
			}
		}
		return this.scan != null ? this.scan : new Scan();
	}

	private Object mapOne(Result result) {
		return this.rowMapper != null ? this.rowMapper.apply(result) : result;
	}

	private List<?> mapMany(List<Result> results) {
		if (this.rowMapper == null) {
			return results;
		}
		List<Object> mapped = new ArrayList<>(results.size());
		for (Result result : results) {
			mapped.add(this.rowMapper.apply(result));
		}
		return mapped;
	}

	/**
	 * The mode for the {@link HbaseMessageHandler}.
	 */
	public enum Type {

		/**
		 * Put one or more rows.
		 */
		PUT,

		/**
		 * Delete one or more rows or cells.
		 */
		DELETE,

		/**
		 * Get one or more rows. Requires gateway mode.
		 */
		GET,

		/**
		 * Scan rows. Requires gateway mode.
		 */
		SCAN,

		/**
		 * Mixed mutations via {@link RowMutations} or {@code batchAll}.
		 */
		MUTATE

	}

}
