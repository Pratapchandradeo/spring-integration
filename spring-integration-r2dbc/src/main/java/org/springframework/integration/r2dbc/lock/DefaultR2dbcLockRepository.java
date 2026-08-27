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

package org.springframework.integration.r2dbc.lock;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.log.LogAccessor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import org.springframework.util.Assert;

/**
 * The default {@link R2dbcLockRepository} using the same {@code INT_LOCK} table
 * as the JDBC {@code DefaultLockRepository}.
 *
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class DefaultR2dbcLockRepository implements R2dbcLockRepository, InitializingBean, SmartLifecycle {

	private static final LogAccessor LOGGER = new LogAccessor(DefaultR2dbcLockRepository.class);

	/**
	 * Default value for the table prefix property.
	 */
	public static final String DEFAULT_TABLE_PREFIX = "INT_";

	private final String id;

	private final DatabaseClient databaseClient;

	private final ConnectionFactory connectionFactory;

	private final AtomicBoolean started = new AtomicBoolean();

	private String prefix = DEFAULT_TABLE_PREFIX;

	private String region = "DEFAULT";

	private String deleteQuery = """
			DELETE FROM %sLOCK
			WHERE REGION = :region AND LOCK_KEY = :lockKey AND CLIENT_ID = :clientId
			""";

	private String deleteExpiredQuery = """
			DELETE FROM %sLOCK
			WHERE REGION = :region AND EXPIRED_AFTER < :expiredAfter
			""";

	private String deleteAllQuery = """
			DELETE FROM %sLOCK
			WHERE REGION = :region AND CLIENT_ID = :clientId
			""";

	private String updateQuery = """
			UPDATE %sLOCK
			SET CLIENT_ID = :clientId, EXPIRED_AFTER = :expiredAfter
			WHERE REGION = :region AND LOCK_KEY = :lockKey
				AND (CLIENT_ID = :owner OR EXPIRED_AFTER < :now)
			""";

	private String insertQuery = """
			INSERT INTO %sLOCK (REGION, LOCK_KEY, CLIENT_ID, CREATED_DATE, EXPIRED_AFTER)
			VALUES (:region, :lockKey, :clientId, :createdDate, :expiredAfter)
			""";

	private String countQuery = """
			SELECT COUNT(REGION)
			FROM %sLOCK
			WHERE REGION = :region AND LOCK_KEY = :lockKey AND CLIENT_ID = :clientId AND EXPIRED_AFTER >= :now
			""";

	private String renewQuery = """
			UPDATE %sLOCK
			SET EXPIRED_AFTER = :expiredAfter
			WHERE REGION = :region AND LOCK_KEY = :lockKey AND CLIENT_ID = :clientId
			""";

	private String countAllQuery = """
			SELECT COUNT(REGION) FROM %sLOCK
			""";

	@SuppressWarnings("NullAway.Init")
	private TransactionalOperator defaultOperator;

	@SuppressWarnings("NullAway.Init")
	private TransactionalOperator readOnlyOperator;

	@SuppressWarnings("NullAway.Init")
	private TransactionalOperator readCommittedOperator;

	private boolean checkDatabaseOnStart = true;

	/**
	 * Construct a repository with a random client id.
	 * @param connectionFactory the R2DBC connection factory
	 */
	public DefaultR2dbcLockRepository(ConnectionFactory connectionFactory) {
		this(connectionFactory, UUID.randomUUID().toString());
	}

	/**
	 * Construct a repository with the supplied client id.
	 * @param connectionFactory the R2DBC connection factory
	 * @param id the client id associated with locks handled by this repository
	 */
	public DefaultR2dbcLockRepository(ConnectionFactory connectionFactory, String id) {
		Assert.notNull(connectionFactory, "'connectionFactory' must not be null");
		Assert.hasText(id, "id must not be null nor empty");
		this.connectionFactory = connectionFactory;
		this.databaseClient = DatabaseClient.create(connectionFactory);
		this.id = id;
	}

	/**
	 * A unique grouping identifier for all locks persisted with this store.
	 * Defaults to {@code DEFAULT}.
	 * @param region the region name to set
	 */
	public void setRegion(String region) {
		Assert.hasText(region, "Region must not be null or empty.");
		this.region = region;
	}

	/**
	 * Specify the prefix for the target database table used from queries.
	 * @param prefix the prefix to set (default {@code INT_})
	 */
	public void setPrefix(String prefix) {
		Assert.notNull(prefix, "'prefix' must not be null");
		this.prefix = prefix;
	}

	/**
	 * Set a custom {@code UPDATE} query for a lock record.
	 * @param updateQuery the query to update a lock record
	 */
	public void setUpdateQuery(String updateQuery) {
		Assert.hasText(updateQuery, "'updateQuery' must not be empty");
		this.updateQuery = updateQuery;
	}

	/**
	 * Return the current update query.
	 * @return the current update query
	 */
	public String getUpdateQuery() {
		return this.updateQuery;
	}

	/**
	 * Set a custom {@code INSERT} query for a lock record.
	 * @param insertQuery the insert query for a lock record
	 */
	public void setInsertQuery(String insertQuery) {
		Assert.hasText(insertQuery, "'insertQuery' must not be empty");
		this.insertQuery = insertQuery;
	}

	/**
	 * Return the current insert query.
	 * @return the current insert query
	 */
	public String getInsertQuery() {
		return this.insertQuery;
	}

	/**
	 * Set a custom renew query for a lock record.
	 * @param renewQuery the update query to renew a lock record
	 */
	public void setRenewQuery(String renewQuery) {
		Assert.hasText(renewQuery, "'renewQuery' must not be empty");
		this.renewQuery = renewQuery;
	}

	/**
	 * Return the current renew query.
	 * @return the current renew query
	 */
	public String getRenewQuery() {
		return this.renewQuery;
	}

	/**
	 * The flag to perform a database check query on start or not.
	 * @param checkDatabaseOnStart false to not perform the database check
	 */
	public void setCheckDatabaseOnStart(boolean checkDatabaseOnStart) {
		this.checkDatabaseOnStart = checkDatabaseOnStart;
		if (!checkDatabaseOnStart) {
			LOGGER.info("The 'DefaultR2dbcLockRepository' won't be started automatically " +
					"and required table is not going to be checked.");
		}
	}

	@Override
	public void afterPropertiesSet() {
		this.deleteQuery = String.format(this.deleteQuery, this.prefix);
		this.deleteExpiredQuery = String.format(this.deleteExpiredQuery, this.prefix);
		this.deleteAllQuery = String.format(this.deleteAllQuery, this.prefix);
		this.updateQuery = String.format(this.updateQuery, this.prefix);
		this.insertQuery = String.format(this.insertQuery, this.prefix);
		this.countQuery = String.format(this.countQuery, this.prefix);
		this.renewQuery = String.format(this.renewQuery, this.prefix);
		this.countAllQuery = String.format(this.countAllQuery, this.prefix);

		R2dbcTransactionManager transactionManager = new R2dbcTransactionManager(this.connectionFactory);

		DefaultTransactionDefinition defaultDefinition =
				new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
		this.defaultOperator = TransactionalOperator.create(transactionManager, defaultDefinition);

		DefaultTransactionDefinition readOnlyDefinition =
				new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
		readOnlyDefinition.setReadOnly(true);
		this.readOnlyOperator = TransactionalOperator.create(transactionManager, readOnlyDefinition);

		DefaultTransactionDefinition readCommittedDefinition =
				new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
		readCommittedDefinition.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
		this.readCommittedOperator = TransactionalOperator.create(transactionManager, readCommittedDefinition);
	}

	@Override
	public boolean isAutoStartup() {
		return this.checkDatabaseOnStart;
	}

	@Override
	public void start() {
		if (this.started.compareAndSet(false, true) && this.checkDatabaseOnStart) {
			this.databaseClient.sql(this.countAllQuery)
					.map(row -> {
						Number count = row.get(0, Number.class);
						return count != null ? count : 0;
					})
					.first()
					.block();
		}
	}

	@Override
	public void stop() {
		this.started.set(false);
	}

	@Override
	public boolean isRunning() {
		return this.started.get();
	}

	@Override
	public void close() {
		this.defaultOperator.transactional(
						this.databaseClient.sql(this.deleteAllQuery)
								.bind("region", this.region)
								.bind("clientId", this.id)
								.fetch()
								.rowsUpdated()
								.then())
				.block();
	}

	@Override
	public Mono<Boolean> delete(String lock) {
		return this.defaultOperator.transactional(
				this.databaseClient.sql(this.deleteQuery)
						.bind("region", this.region)
						.bind("lockKey", lock)
						.bind("clientId", this.id)
						.fetch()
						.rowsUpdated()
						.map(updated -> updated == 1));
	}

	@Override
	public Mono<Boolean> acquire(String lock, Duration ttlDuration) {
		return this.readCommittedOperator.transactional(
				Mono.defer(() -> {
					LocalDateTime currentTime = currentTime();
					return this.databaseClient.sql(this.updateQuery)
							.bind("clientId", this.id)
							.bind("expiredAfter", currentTime.plus(ttlDuration))
							.bind("region", this.region)
							.bind("lockKey", lock)
							.bind("owner", this.id)
							.bind("now", currentTime)
							.fetch()
							.rowsUpdated()
							.flatMap(updated -> {
								if (updated > 0) {
									return Mono.just(true);
								}
								LocalDateTime insertTime = currentTime();
								return this.databaseClient.sql(this.insertQuery)
										.bind("region", this.region)
										.bind("lockKey", lock)
										.bind("clientId", this.id)
										.bind("createdDate", insertTime)
										.bind("expiredAfter", insertTime.plus(ttlDuration))
										.fetch()
										.rowsUpdated()
										.map(inserted -> inserted > 0)
										.onErrorResume(DataIntegrityViolationException.class, ex -> Mono.just(false));
							});
				}));
	}

	@Override
	public Mono<Boolean> isAcquired(String lock) {
		return this.readOnlyOperator.transactional(
				this.databaseClient.sql(this.countQuery)
						.bind("region", this.region)
						.bind("lockKey", lock)
						.bind("clientId", this.id)
						.bind("now", currentTime())
						.map(row -> {
							Number count = row.get(0, Number.class);
							return count != null ? count : 0;
						})
						.one()
						.map(count -> count.intValue() == 1)
						.defaultIfEmpty(false));
	}

	@Override
	public Mono<Void> deleteExpired() {
		return this.defaultOperator.transactional(
				this.databaseClient.sql(this.deleteExpiredQuery)
						.bind("region", this.region)
						.bind("expiredAfter", currentTime())
						.fetch()
						.rowsUpdated()
						.then());
	}

	@Override
	public Mono<Boolean> renew(String lock, Duration ttlDuration) {
		return this.defaultOperator.transactional(
				this.databaseClient.sql(this.renewQuery)
						.bind("expiredAfter", currentTime().plus(ttlDuration))
						.bind("region", this.region)
						.bind("lockKey", lock)
						.bind("clientId", this.id)
						.fetch()
						.rowsUpdated()
						.map(updated -> updated == 1));
	}

	@Override
	public String toString() {
		return "DefaultR2dbcLockRepository{" +
				"id='" + this.id + '\'' +
				", region='" + this.region + '\'' +
				'}';
	}

	private static LocalDateTime currentTime() {
		return LocalDateTime.now(ZoneOffset.UTC);
	}

}
