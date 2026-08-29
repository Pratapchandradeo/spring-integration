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
import org.springframework.integration.dsl.MessageHandlerSpec;
import org.springframework.integration.expression.FunctionExpression;
import org.springframework.integration.hbase.outbound.HbaseMessageHandler;
import org.springframework.messaging.Message;

/**
 * The {@link MessageHandlerSpec} for {@link HbaseMessageHandler}.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public class HbaseMessageHandlerSpec extends MessageHandlerSpec<HbaseMessageHandlerSpec, HbaseMessageHandler> {

	protected HbaseMessageHandlerSpec(AsyncConnection connection) {
		this.target = new HbaseMessageHandler(connection);
	}

	protected HbaseMessageHandlerSpec(AsyncConnection connection, HbaseMessageHandler.Type type) {
		this.target = new HbaseMessageHandler(connection, type);
	}

	protected HbaseMessageHandlerSpec producesReply(boolean producesReply) {
		this.target.setProducesReply(producesReply);
		return _this();
	}

	/**
	 * Set a static table name.
	 * @param tableName the table name
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec tableName(String tableName) {
		this.target.setTableName(tableName);
		return _this();
	}

	/**
	 * Set a function that resolves the table name from the request message.
	 * @param tableNameFunction the function
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec tableNameFunction(Function<Message<?>, String> tableNameFunction) {
		return tableNameExpression(new FunctionExpression<>(tableNameFunction));
	}

	/**
	 * Set a SpEL expression that evaluates to a table name.
	 * @param tableNameExpression the expression string
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec tableNameExpression(String tableNameExpression) {
		return tableNameExpression(PARSER.parseExpression(tableNameExpression));
	}

	/**
	 * Set a SpEL expression that evaluates to a table name.
	 * @param tableNameExpression the expression
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec tableNameExpression(Expression tableNameExpression) {
		this.target.setTableNameExpression(tableNameExpression);
		return _this();
	}

	/**
	 * Set the default operation type.
	 * @param type the type
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec type(HbaseMessageHandler.Type type) {
		this.target.setType(type);
		return _this();
	}

	/**
	 * Set a default {@link Scan} for {@link HbaseMessageHandler.Type#SCAN} mode.
	 * @param scan the scan
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec scan(Scan scan) {
		this.target.setScan(scan);
		return _this();
	}

	/**
	 * Set a SpEL expression that evaluates to a {@link Scan}.
	 * @param scanExpression the expression string
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec scanExpression(String scanExpression) {
		return scanExpression(PARSER.parseExpression(scanExpression));
	}

	/**
	 * Set a SpEL expression that evaluates to a {@link Scan}.
	 * @param scanExpression the expression
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec scanExpression(Expression scanExpression) {
		this.target.setScanExpression(scanExpression);
		return _this();
	}

	/**
	 * Map each {@link Result} before it is returned from a GET or SCAN.
	 * @param rowMapper the mapper
	 * @return this spec
	 */
	public HbaseMessageHandlerSpec rowMapper(Function<Result, ?> rowMapper) {
		this.target.setRowMapper(rowMapper);
		return _this();
	}

}
