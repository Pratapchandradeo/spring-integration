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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Lock;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.integration.aggregator.AggregatingMessageHandler;
import org.springframework.integration.aggregator.DefaultAggregatingMessageGroupProcessor;
import org.springframework.integration.jdbc.lock.DefaultLockRepository;
import org.springframework.integration.jdbc.lock.JdbcLockRegistry;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.integration.support.locks.DefaultLockRegistry;
import org.springframework.integration.support.locks.LockRegistry;
import org.springframework.integration.test.support.TestApplicationContextAware;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.integration.util.UUIDConverter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;
import org.springframework.messaging.Message;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * JDBC lock-identity tests for correlating handlers.
 *
 * @since 7.2
 */
public class JdbcAggregatorLockIdentityTests implements TestApplicationContextAware {

	private EmbeddedDatabase dataSource;

	private JdbcMessageStore messageStore;

	@BeforeEach
	public void setup() {
		this.dataSource = new EmbeddedDatabaseBuilder()
				.setType(EmbeddedDatabaseType.H2)
				.setName("acmh-lock-" + System.nanoTime())
				.addScript("classpath:/org/springframework/integration/jdbc/schema-drop-h2.sql")
				.addScript("classpath:/org/springframework/integration/jdbc/schema-h2.sql")
				.build();
		this.messageStore = new JdbcMessageStore(this.dataSource);
	}

	@AfterEach
	public void tearDown() {
		this.dataSource.shutdown();
	}

	@Test
	public void defaultJdbcUsesUuidLockKeysOnBothPaths() {
		RecordingLockRegistry registry = new RecordingLockRegistry(new DefaultLockRegistry());
		AggregatingMessageHandler handler = handler(this.messageStore, registry);

		handler.handleMessage(message("foo", "order-123"));
		this.messageStore.expireMessageGroups(-1);

		String expected = UUIDConverter.getUUID("order-123").toString();
		assertThat(registry.obtained).containsExactly(expected, expected);
	}

	@Test
	public void optedInJdbcUsesOriginalStringOnBothPaths() {
		this.messageStore.setPreservesOriginalGroupId(true);
		RecordingLockRegistry registry = new RecordingLockRegistry(new DefaultLockRegistry());
		AggregatingMessageHandler handler = handler(this.messageStore, registry);

		handler.handleMessage(message("foo", "order-123"));
		this.messageStore.expireMessageGroups(-1);

		assertThat(registry.obtained).containsExactly("order-123", "order-123");
	}

	@Test
	public void tooLongStringUsesUuidOnBothPathsDefaultAndOptIn() {
		String tooLong = "x".repeat(this.messageStoreDefaultMaxLength() + 1);
		assertTooLongUuidBothSides(false, tooLong);

		this.dataSource.shutdown();
		setup();
		assertTooLongUuidBothSides(true, tooLong);
	}

	@Test
	public void optedInJdbcLockRegistrySharesCacheEntryAndLockRow() throws InterruptedException {
		this.messageStore.setPreservesOriginalGroupId(true);
		JdbcLockRegistry jdbcLockRegistry = jdbcLockRegistry(this.dataSource);
		RecordingLockRegistry registry = new RecordingLockRegistry(jdbcLockRegistry);
		AggregatingMessageHandler handler = handler(this.messageStore, registry);

		handler.handleMessage(message("foo", "order-123"));
		this.messageStore.expireMessageGroups(-1);

		assertThat(registry.obtained).containsExactly("order-123", "order-123");
		@SuppressWarnings("unchecked")
		Map<String, ?> locks = TestUtils.getPropertyValue(jdbcLockRegistry, "locks");
		assertThat(locks).hasSize(1).containsKey("order-123");
		Lock lock = jdbcLockRegistry.obtain("order-123");
		lock.lockInterruptibly();
		try {
			Integer rows = new JdbcTemplate(this.dataSource)
					.queryForObject("SELECT COUNT(*) from INT_LOCK where LOCK_KEY=?", Integer.class,
							UUIDConverter.getUUID("order-123").toString());
			assertThat(rows).isEqualTo(1);
		}
		finally {
			lock.unlock();
		}
	}

	@Test
	public void legacyRowDefaultHandlerUsesUuidBothSides() {
		insertLegacyGroup("legacy-group");
		RecordingLockRegistry registry = new RecordingLockRegistry(new DefaultLockRegistry());
		AggregatingMessageHandler handler = handler(this.messageStore, registry);

		handler.handleMessage(message("foo", "legacy-group"));
		this.messageStore.expireMessageGroups(-1);

		String expected = UUIDConverter.getUUID("legacy-group").toString();
		assertThat(registry.obtained).containsExactly(expected, expected);
	}

	@Test
	public void unsafeConvertFalseWithLegacyRowUsesDifferentKeys() {
		insertLegacyGroup("legacy-group");
		RecordingLockRegistry registry = new RecordingLockRegistry(new DefaultLockRegistry());
		AggregatingMessageHandler handler = handlerWithoutInit(this.messageStore, registry);
		handler.setConvertGroupIdToUuidLockKey(false);
		handler.afterPropertiesSet();

		// Reaper first, before a 7.2 writer backfills the row.
		this.messageStore.expireMessageGroups(-1);
		handler.handleMessage(message("foo", "legacy-group"));

		assertThat(registry.obtained).containsExactly(
				UUIDConverter.getUUID("legacy-group").toString(),
				"legacy-group");
	}

	@Test
	public void onInitBeforeStoreStartDefaultsToUuidMode() {
		this.messageStore.setCheckDatabaseOnStart(false);
		AggregatingMessageHandler handler = handlerWithoutInit(this.messageStore, new DefaultLockRegistry());
		handler.afterPropertiesSet();
		assertThat((Boolean) TestUtils.getPropertyValue(handler, "convertGroupIdToUuidLockKey")).isTrue();

		this.messageStore.setPreservesOriginalGroupId(true);
		AggregatingMessageHandler optedIn = handlerWithoutInit(this.messageStore, new DefaultLockRegistry());
		optedIn.afterPropertiesSet();
		assertThat((Boolean) TestUtils.getPropertyValue(optedIn, "convertGroupIdToUuidLockKey")).isFalse();
	}

	private void assertTooLongUuidBothSides(boolean optIn, String tooLong) {
		if (optIn) {
			this.messageStore.setPreservesOriginalGroupId(true);
		}
		RecordingLockRegistry registry = new RecordingLockRegistry(new DefaultLockRegistry());
		AggregatingMessageHandler handler = handler(this.messageStore, registry);
		handler.handleMessage(message("foo", tooLong));
		this.messageStore.expireMessageGroups(-1);
		String expected = UUIDConverter.getUUID(tooLong).toString();
		assertThat(registry.obtained).containsExactly(expected, expected);
	}

	private int messageStoreDefaultMaxLength() {
		return JdbcMessageStore.DEFAULT_GROUP_ID_MAX_LENGTH;
	}

	private void insertLegacyGroup(String groupId) {
		Timestamp now = new Timestamp(System.currentTimeMillis());
		new JdbcTemplate(this.dataSource).update("""
						INSERT into INT_MESSAGE_GROUP
							(GROUP_KEY, REGION, COMPLETE, LAST_RELEASED_SEQUENCE, CREATED_DATE, UPDATED_DATE)
						values (?, ?, 0, 0, ?, ?)
						""",
				UUIDConverter.getUUID(groupId).toString(), "DEFAULT", now, now);
	}

	private AggregatingMessageHandler handler(JdbcMessageStore store, LockRegistry<?> lockRegistry) {
		AggregatingMessageHandler handler = handlerWithoutInit(store, lockRegistry);
		handler.afterPropertiesSet();
		return handler;
	}

	private AggregatingMessageHandler handlerWithoutInit(JdbcMessageStore store, LockRegistry<?> lockRegistry) {
		AggregatingMessageHandler handler =
				new AggregatingMessageHandler(new DefaultAggregatingMessageGroupProcessor(), store);
		handler.setLockRegistry(lockRegistry);
		handler.setReleaseStrategy(group -> false);
		handler.setBeanFactory(TEST_INTEGRATION_CONTEXT);
		return handler;
	}

	private static JdbcLockRegistry jdbcLockRegistry(DataSource dataSource) {
		DefaultLockRepository repository = new DefaultLockRepository(dataSource);
		repository.setTransactionManager(new DataSourceTransactionManager(dataSource));
		repository.afterPropertiesSet();
		repository.afterSingletonsInstantiated();
		repository.start();
		return new JdbcLockRegistry(repository);
	}

	private static Message<String> message(String payload, Object correlationId) {
		return MessageBuilder.withPayload(payload).setCorrelationId(correlationId).build();
	}

	private static final class RecordingLockRegistry implements LockRegistry<Lock> {

		private final LockRegistry<?> delegate;

		private final List<Object> obtained = new ArrayList<>();

		RecordingLockRegistry(LockRegistry<?> delegate) {
			this.delegate = delegate;
		}

		@Override
		public Lock obtain(Object lockKey) {
			this.obtained.add(lockKey);
			return (Lock) this.delegate.obtain(lockKey);
		}

	}

}
