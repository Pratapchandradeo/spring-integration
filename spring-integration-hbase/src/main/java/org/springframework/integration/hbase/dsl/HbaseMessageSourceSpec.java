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

import java.util.function.Function;

import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;

import org.springframework.expression.Expression;
import org.springframework.integration.dsl.MessageSourceSpec;
import org.springframework.integration.hbase.inbound.HbaseMessageSource;

/**
 * The {@link MessageSourceSpec} for {@link HbaseMessageSource}.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class HbaseMessageSourceSpec extends MessageSourceSpec<HbaseMessageSourceSpec, HbaseMessageSource> {

	protected HbaseMessageSourceSpec(AsyncConnection connection, String tableName) {
		this.target = new HbaseMessageSource(connection, tableName);
	}

	protected HbaseMessageSourceSpec(AsyncConnection connection, Expression tableNameExpression) {
		this.target = new HbaseMessageSource(connection, tableNameExpression);
	}

	/**
	 * Set the scan executed on each poll.
	 * @param scan the scan
	 * @return this spec
	 */
	public HbaseMessageSourceSpec scan(Scan scan) {
		this.target.setScan(scan);
		return this;
	}

	/**
	 * Set a SpEL expression that evaluates to a {@link Scan} on each poll.
	 * @param scanExpression the expression string
	 * @return this spec
	 */
	public HbaseMessageSourceSpec scanExpression(String scanExpression) {
		return scanExpression(PARSER.parseExpression(scanExpression));
	}

	/**
	 * Set a SpEL expression that evaluates to a {@link Scan} on each poll.
	 * @param scanExpression the expression
	 * @return this spec
	 */
	public HbaseMessageSourceSpec scanExpression(Expression scanExpression) {
		this.target.setScanExpression(scanExpression);
		return this;
	}

	/**
	 * Map each {@link Result} before it is emitted.
	 * @param rowMapper the mapper
	 * @return this spec
	 */
	public HbaseMessageSourceSpec rowMapper(Function<Result, ?> rowMapper) {
		this.target.setRowMapper(rowMapper);
		return this;
	}

	/**
	 * When true, emit a single mapped result (or {@code null} if the scan is empty).
	 * @param expectSingleResult whether a single result is expected
	 * @return this spec
	 */
	public HbaseMessageSourceSpec expectSingleResult(boolean expectSingleResult) {
		this.target.setExpectSingleResult(expectSingleResult);
		return this;
	}

}
