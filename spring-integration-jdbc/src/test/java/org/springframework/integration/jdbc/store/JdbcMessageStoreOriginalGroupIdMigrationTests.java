/*
 * Copyright 2002-present the original author or authors.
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

package org.springframework.integration.jdbc.store;

import java.sql.Timestamp;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.util.UUIDConverter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * Migration and missing-column coverage for original JDBC group ids.
 *
 * @since 7.2
 */
public class JdbcMessageStoreOriginalGroupIdMigrationTests {

	@Test
	public void alterOnLegacyDatabasePreservesNullOriginalId() {
		EmbeddedDatabase dataSource = new EmbeddedDatabaseBuilder()
				.setType(EmbeddedDatabaseType.HSQL)
				.setName("legacy-group-id-" + System.nanoTime())
				.addScript("classpath:org/springframework/integration/jdbc/legacy/schema-hsqldb.sql")
				.build();
		try {
			JdbcTemplate template = new JdbcTemplate(dataSource);
			String groupId = "order-123";
			Timestamp now = new Timestamp(System.currentTimeMillis());
			template.update("""
							INSERT into INT_MESSAGE_GROUP
								(GROUP_KEY, REGION, COMPLETE, LAST_RELEASED_SEQUENCE, CREATED_DATE, UPDATED_DATE)
							values (?, ?, 0, 0, ?, ?)
							""",
					UUIDConverter.getUUID(groupId).toString(), "DEFAULT", now, now);

			new ResourceDatabasePopulator(
					new ClassPathResource(
							"org/springframework/integration/jdbc/schema-alter-group-id-hsqldb.sql"))
					.execute(dataSource);

			JdbcMessageStore store = new JdbcMessageStore(dataSource);
			assertThat(store.getMessageGroup(groupId).getGroupId()).isEqualTo(groupId);
			assertThat(store.countLegacyGroupIds()).isEqualTo(1);
			Map<String, Object> row = template.queryForMap(
					"SELECT GROUP_ID, GROUP_ID_TYPE from INT_MESSAGE_GROUP where GROUP_KEY=?",
					UUIDConverter.getUUID(groupId).toString());
			assertThat(row.get("GROUP_ID")).isNull();
			assertThat(row.get("GROUP_ID_TYPE")).isNull();
			assertThat(store.preservesOriginalGroupId()).isFalse();
		}
		finally {
			dataSource.shutdown();
		}
	}

	@Test
	public void newSchemaStillDefaultsCapabilityToFalse() {
		EmbeddedDatabase dataSource = new EmbeddedDatabaseBuilder()
				.setType(EmbeddedDatabaseType.HSQL)
				.setName("new-group-id-" + System.nanoTime())
				.addScript("classpath:org/springframework/integration/jdbc/schema-hsqldb.sql")
				.build();
		try {
			JdbcMessageStore store = new JdbcMessageStore(dataSource);
			assertThat(store.preservesOriginalGroupId()).isFalse();
			store.addMessagesToGroup("order-123", MessageBuilder.withPayload("foo").build());
			assertThat(store.iterator().next().getGroupId()).isEqualTo("order-123");
			store.setPreservesOriginalGroupId(true);
			assertThat(store.preservesOriginalGroupId()).isTrue();
		}
		finally {
			dataSource.shutdown();
		}
	}

	@Test
	public void missingColumnsFailLegacyCount() {
		EmbeddedDatabase dataSource = new EmbeddedDatabaseBuilder()
				.setType(EmbeddedDatabaseType.HSQL)
				.setName("missing-group-id-" + System.nanoTime())
				.addScript("classpath:org/springframework/integration/jdbc/legacy/schema-hsqldb.sql")
				.build();
		try {
			JdbcMessageStore store = new JdbcMessageStore(dataSource);
			assertThat(store.preservesOriginalGroupId()).isFalse();
			assertThatExceptionOfType(DataAccessException.class)
					.isThrownBy(store::countLegacyGroupIds);
			assertThatExceptionOfType(DataAccessException.class)
					.isThrownBy(() -> store.setPreservesOriginalGroupId(true));
		}
		finally {
			dataSource.shutdown();
		}
	}

}
