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

package org.springframework.integration.hbase.support;

/**
 * Pre-defined names and prefixes to be used for HBase-specific message headers.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public final class HbaseHeaders {

	private HbaseHeaders() {
	}

	/**
	 * A prefix for HBase-specific message headers.
	 */
	public static final String PREFIX = "hbase_";

	/**
	 * The header for the HBase table name.
	 * Accepts a {@link String}, {@code byte[]} or {@link org.apache.hadoop.hbase.TableName}.
	 */
	public static final String TABLE_NAME = PREFIX + "tableName";

	/**
	 * The header for the HBase row key of a mapped result, when present as {@code byte[]}.
	 */
	public static final String ROW = PREFIX + "row";

	/**
	 * The header for an HBase cell timestamp, when a mapped result exposes one.
	 */
	public static final String TIMESTAMP = PREFIX + "timestamp";

}
