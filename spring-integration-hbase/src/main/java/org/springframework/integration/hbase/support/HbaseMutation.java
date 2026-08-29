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

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;

/**
 * A convenience value object for a single HBase cell mutation.
 * <p>
 * Native HBase {@link Put} and {@link Delete} instances are the preferred payload types.
 * Use this type when the flow only has a row, family, qualifier and optional value.
 *
 * @author Pratap
 *
 * @since 7.2
 */
public final class HbaseMutation {

	/**
	 * The mutation kind.
	 */
	public enum Type {

		/**
		 * A put of one cell.
		 */
		PUT,

		/**
		 * A delete of one cell.
		 */
		DELETE

	}

	private final Type type;

	private final byte[] row;

	private final byte[] family;

	private final byte[] qualifier;

	private final byte @Nullable [] value;

	private HbaseMutation(Type type, byte[] row, byte[] family, byte[] qualifier, byte @Nullable [] value) {
		Assert.notNull(type, "'type' must not be null");
		Assert.notNull(row, "'row' must not be null");
		Assert.notNull(family, "'family' must not be null");
		Assert.notNull(qualifier, "'qualifier' must not be null");
		this.type = type;
		this.row = row.clone();
		this.family = family.clone();
		this.qualifier = qualifier.clone();
		this.value = value != null ? value.clone() : null;
	}

	/**
	 * Create a put mutation from string coordinates.
	 * @param row the row key
	 * @param family the column family
	 * @param qualifier the qualifier
	 * @param value the cell value
	 * @return the mutation
	 */
	public static HbaseMutation put(String row, String family, String qualifier, byte[] value) {
		Assert.hasText(row, "'row' must not be empty");
		Assert.hasText(family, "'family' must not be empty");
		Assert.hasText(qualifier, "'qualifier' must not be empty");
		Assert.notNull(value, "'value' must not be null");
		return put(Bytes.toBytes(row), Bytes.toBytes(family), Bytes.toBytes(qualifier), value);
	}

	/**
	 * Create a put mutation from binary coordinates.
	 * @param row the row key
	 * @param family the column family
	 * @param qualifier the qualifier
	 * @param value the cell value
	 * @return the mutation
	 */
	public static HbaseMutation put(byte[] row, byte[] family, byte[] qualifier, byte[] value) {
		Assert.notNull(value, "'value' must not be null");
		return new HbaseMutation(Type.PUT, row, family, qualifier, value);
	}

	/**
	 * Create a delete mutation from string coordinates.
	 * @param row the row key
	 * @param family the column family
	 * @param qualifier the qualifier
	 * @return the mutation
	 */
	public static HbaseMutation delete(String row, String family, String qualifier) {
		Assert.hasText(row, "'row' must not be empty");
		Assert.hasText(family, "'family' must not be empty");
		Assert.hasText(qualifier, "'qualifier' must not be empty");
		return delete(Bytes.toBytes(row), Bytes.toBytes(family), Bytes.toBytes(qualifier));
	}

	/**
	 * Create a delete mutation from binary coordinates.
	 * @param row the row key
	 * @param family the column family
	 * @param qualifier the qualifier
	 * @return the mutation
	 */
	public static HbaseMutation delete(byte[] row, byte[] family, byte[] qualifier) {
		return new HbaseMutation(Type.DELETE, row, family, qualifier, null);
	}

	public Type getType() {
		return this.type;
	}

	public byte[] getRow() {
		return this.row.clone();
	}

	public byte[] getFamily() {
		return this.family.clone();
	}

	public byte[] getQualifier() {
		return this.qualifier.clone();
	}

	public byte @Nullable [] getValue() {
		return this.value != null ? this.value.clone() : null;
	}

	/**
	 * Convert this instance to a native {@link Put}.
	 * @return the put
	 */
	public Put toPut() {
		Assert.state(this.type == Type.PUT, "This mutation is not a PUT");
		Assert.state(this.value != null, "A PUT mutation requires a value");
		Put put = new Put(this.row);
		put.addColumn(this.family, this.qualifier, this.value);
		return put;
	}

	/**
	 * Convert this instance to a native {@link Delete}.
	 * @return the delete
	 */
	public Delete toDelete() {
		Assert.state(this.type == Type.DELETE, "This mutation is not a DELETE");
		Delete delete = new Delete(this.row);
		delete.addColumn(this.family, this.qualifier);
		return delete;
	}

	/**
	 * Convert this instance to the matching native {@link Mutation}.
	 * @return the mutation
	 */
	public Mutation toMutation() {
		return this.type == Type.PUT ? toPut() : toDelete();
	}

}
