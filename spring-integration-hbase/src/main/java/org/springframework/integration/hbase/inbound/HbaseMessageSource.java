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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.AsyncTable;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.common.LiteralExpression;
import org.springframework.integration.endpoint.AbstractMessageSource;
import org.springframework.integration.expression.ExpressionUtils;
import org.springframework.util.Assert;

/**
 * A polling {@link org.springframework.integration.core.MessageSource} that executes an
 * HBase {@link Scan} through {@link AsyncTable#scanAll(Scan)}.
 * <p>
 * By default the message payload is a {@link List} of {@link Result}. When
 * {@code expectSingleResult} is true, the payload is a single {@link Result} or
 * {@code null} when the scan is empty (the poller then skips the cycle).
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class HbaseMessageSource extends AbstractMessageSource<Object> {

	private final AsyncConnection connection;

	private final Expression tableNameExpression;

	private Scan scan = new Scan();

	@Nullable
	private Expression scanExpression;

	@Nullable
	private Function<Result, ?> rowMapper;

	private boolean expectSingleResult;

	private EvaluationContext evaluationContext = ExpressionUtils.createStandardEvaluationContext();

	private volatile boolean initialized;

	/**
	 * Create a source for the provided connection and static table name.
	 * @param connection the HBase async connection
	 * @param tableName the table to scan
	 */
	public HbaseMessageSource(AsyncConnection connection, String tableName) {
		this(connection, new LiteralExpression(tableName));
	}

	/**
	 * Create a source for the provided connection and table-name expression.
	 * @param connection the HBase async connection
	 * @param tableNameExpression the expression that evaluates to a table name
	 */
	public HbaseMessageSource(AsyncConnection connection, Expression tableNameExpression) {
		Assert.notNull(connection, "'connection' must not be null");
		Assert.notNull(tableNameExpression, "'tableNameExpression' must not be null");
		this.connection = connection;
		this.tableNameExpression = tableNameExpression;
	}

	/**
	 * Set the scan executed on each poll when no {@link #setScanExpression(Expression)}
	 * is configured.
	 * @param scan the scan
	 */
	public void setScan(Scan scan) {
		Assert.notNull(scan, "'scan' must not be null");
		this.scan = scan;
	}

	/**
	 * Set a SpEL expression that evaluates to a {@link Scan} on each poll.
	 * @param scanExpression the expression
	 */
	public void setScanExpression(Expression scanExpression) {
		Assert.notNull(scanExpression, "'scanExpression' must not be null");
		this.scanExpression = scanExpression;
	}

	/**
	 * Optionally map each {@link Result} before it is emitted.
	 * @param rowMapper the mapper
	 */
	public void setRowMapper(Function<Result, ?> rowMapper) {
		Assert.notNull(rowMapper, "'rowMapper' must not be null");
		this.rowMapper = rowMapper;
	}

	/**
	 * When true, emit a single mapped result (or {@code null} if the scan is empty).
	 * When false (default), emit a list.
	 * @param expectSingleResult whether a single result is expected
	 */
	public void setExpectSingleResult(boolean expectSingleResult) {
		this.expectSingleResult = expectSingleResult;
	}

	@Override
	public String getComponentType() {
		return "hbase:inbound-channel-adapter";
	}

	@Override
	protected void onInit() {
		this.evaluationContext = ExpressionUtils.createStandardEvaluationContext(getBeanFactory());
		this.initialized = true;
	}

	@Override
	protected @Nullable Object doReceive() {
		Assert.isTrue(this.initialized, "The instance is not yet initialized. Invoke its afterPropertiesSet() method");
		Object tableNameValue = this.tableNameExpression.getValue(this.evaluationContext);
		Assert.notNull(tableNameValue, "'tableNameExpression' must not evaluate to null");
		TableName tableName = convertTableName(tableNameValue);
		AsyncTable<?> table = this.connection.getTable(tableName);
		Scan scanToUse = resolveScan();
		List<Result> results = Mono.fromFuture(table.scanAll(scanToUse)).block();
		if (results == null || results.isEmpty()) {
			return null;
		}
		List<?> payload = mapMany(results);
		if (this.expectSingleResult) {
			Assert.isTrue(payload.size() == 1,
					"The scan returned " + payload.size() + " rows but expectSingleResult is true");
			return payload.get(0);
		}
		return payload;
	}

	private Scan resolveScan() {
		if (this.scanExpression != null) {
			Object value = this.scanExpression.getValue(this.evaluationContext);
			if (value instanceof Scan resolved) {
				return resolved;
			}
			if (value != null) {
				throw new IllegalArgumentException(
						"'scanExpression' must evaluate to a Scan, but was: " + value.getClass().getName());
			}
		}
		return this.scan;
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

}
