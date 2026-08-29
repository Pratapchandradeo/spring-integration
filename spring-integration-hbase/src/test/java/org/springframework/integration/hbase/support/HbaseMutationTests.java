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
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/**
 * @author Pratap
 *
 * @since 7.2
 */
class HbaseMutationTests {

	@Test
	void putConvertsToNativePut() {
		HbaseMutation mutation = HbaseMutation.put("row", "cf", "q", Bytes.toBytes("v"));
		Put put = mutation.toPut();
		assertThat(put.getRow()).isEqualTo(Bytes.toBytes("row"));
		assertThat(put.has(Bytes.toBytes("cf"), Bytes.toBytes("q"))).isTrue();
	}

	@Test
	void deleteConvertsToNativeDelete() {
		HbaseMutation mutation = HbaseMutation.delete("row", "cf", "q");
		Delete delete = mutation.toDelete();
		assertThat(delete.getRow()).isEqualTo(Bytes.toBytes("row"));
	}

	@Test
	void coordinatesAreCopied() {
		byte[] row = Bytes.toBytes("row");
		HbaseMutation mutation = HbaseMutation.put(row, Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
		row[0] = 'x';
		assertThat(mutation.getRow()).isEqualTo(Bytes.toBytes("row"));
		byte[] exposed = mutation.getRow();
		exposed[0] = 'y';
		assertThat(mutation.getRow()).isEqualTo(Bytes.toBytes("row"));
	}

	@Test
	void putCannotBeConvertedToDelete() {
		HbaseMutation mutation = HbaseMutation.put("row", "cf", "q", Bytes.toBytes("v"));
		assertThatIllegalStateException()
				.isThrownBy(mutation::toDelete)
				.withMessageContaining("DELETE");
	}

}
