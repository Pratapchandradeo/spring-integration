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

import org.apache.hadoop.hbase.client.AsyncConnection;

import org.springframework.expression.Expression;
import org.springframework.integration.hbase.outbound.HbaseMessageHandler;

/**
 * Factory class for Apache HBase components DSL.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public final class Hbase {

	/**
	 * Create an outbound channel adapter spec for the provided connection.
	 * @param connection the HBase async connection
	 * @return the spec
	 */
	public static HbaseMessageHandlerSpec outboundChannelAdapter(AsyncConnection connection) {
		return new HbaseMessageHandlerSpec(connection);
	}

	/**
	 * Create an outbound channel adapter spec for the provided connection and type.
	 * @param connection the HBase async connection
	 * @param type the operation type
	 * @return the spec
	 */
	public static HbaseMessageHandlerSpec outboundChannelAdapter(AsyncConnection connection,
			HbaseMessageHandler.Type type) {

		return new HbaseMessageHandlerSpec(connection, type);
	}

	/**
	 * Create an outbound gateway spec for the provided connection.
	 * @param connection the HBase async connection
	 * @return the spec
	 */
	public static HbaseMessageHandlerSpec outboundGateway(AsyncConnection connection) {
		return new HbaseMessageHandlerSpec(connection)
				.producesReply(true);
	}

	/**
	 * Create an outbound gateway spec for the provided connection and type.
	 * @param connection the HBase async connection
	 * @param type the operation type
	 * @return the spec
	 */
	public static HbaseMessageHandlerSpec outboundGateway(AsyncConnection connection, HbaseMessageHandler.Type type) {
		return new HbaseMessageHandlerSpec(connection, type)
				.producesReply(true);
	}

	/**
	 * Create an inbound channel adapter spec for the provided connection and table name.
	 * @param connection the HBase async connection
	 * @param tableName the table to scan
	 * @return the spec
	 */
	public static HbaseMessageSourceSpec inboundChannelAdapter(AsyncConnection connection, String tableName) {
		return new HbaseMessageSourceSpec(connection, tableName);
	}

	/**
	 * Create an inbound channel adapter spec for the provided connection and table
	 * expression.
	 * @param connection the HBase async connection
	 * @param tableNameExpression the table name expression
	 * @return the spec
	 */
	public static HbaseMessageSourceSpec inboundChannelAdapter(AsyncConnection connection,
			Expression tableNameExpression) {

		return new HbaseMessageSourceSpec(connection, tableNameExpression);
	}

	private Hbase() {
	}

}
