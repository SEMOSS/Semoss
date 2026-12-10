/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.util;

import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.interpreters.sql.ParameterizedSqlInterpreter;
import prerna.query.interpreters.sql.ParameterizedSqlInterpreter.CompiledQuery;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.rdf.engine.wrappers.RawRDBMSSelectWrapper;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Executes database queries and materializes their results as Java scalars and
 * collections.
 *
 * <p>
 * Methods accepting an engine manage their query resources and close them on
 * completion or failure. Query-structure and raw-query methods obtain wrappers
 * through {@link WrapperManager}; parameterized queries use prepared
 * statements. Methods accepting an existing {@link IRawSelectWrapper} consume
 * its remaining rows; the caller remains responsible for closing that wrapper.
 *
 * <p>
 * Collection methods materialize all available rows in memory. The
 * {@link ParameterizedQuery} overload applies its requested JDBC row limit;
 * other overloads require callers to set any limit in the query or statement.
 * Lists preserve wrapper iteration order; set and map ordering is described by
 * the individual methods.
 */
public class QueryExecutionUtility {

	private static final Logger classLogger = LogManager.getLogger(QueryExecutionUtility.class);

	private static final Gson GSON = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.disableHtmlEscaping().create();

	// The SQLSTATE of a unique key violation in H2, PostgreSQL, Derby and DB2
	private static final String UNIQUE_VIOLATION_STATE = "23505";
	// The SQLSTATE of any integrity constraint violation, which SQL Server, MySQL,
	// MariaDB and Oracle report a duplicate key under, with a vendor code
	private static final String INTEGRITY_VIOLATION_STATE = "23000";
	// The vendor codes of a duplicate key under 23000: SQL Server 2601 and 2627,
	// MySQL and MariaDB 1062, Oracle 1 (ORA-00001)
	private static final Set<Integer> DUPLICATE_KEY_CODES = Set.of(2601, 2627, 1062, 1);

	/**
	 * Binds nothing, for a statement that takes no parameters.
	 */
	public static final StatementBinder NO_PARAMETERS = statement -> {
	};

	/**
	 * Binds a list of strings to consecutive placeholders, in list order, such as
	 * the values of an {@code IN (?, ?, ?)} list.
	 *
	 * @param ps     the statement to bind
	 * @param first  the 1-based index of the placeholder the first value binds to
	 * @param values the values, one per placeholder
	 * @throws SQLException when a value cannot be bound
	 */
	public static void bindAll(PreparedStatement ps, int first, List<String> values) throws SQLException {
		for (int i = 0; i < values.size(); i++) {
			ps.setString(first + i, values.get(i));
		}
	}

	/**
	 * The placeholders for a list of values, such as {@code ?, ?, ?} for three, to
	 * write inside an {@code IN (...)} list and bind with {@link #bindAll}.
	 *
	 * @param count the number of values
	 * @return the placeholders, separated by commas
	 */
	public static String placeholders(int count) {
		return String.join(", ", Collections.nCopies(count, "?"));
	}

	/**
	 * Describes SQL text, ordered JDBC bind values, and a requested result-row
	 * limit for reuse by query consumers.
	 *
	 * <p>
	 * This record only carries data: the consumer validates and executes the SQL,
	 * binds the parameters, and applies the limit. The parameter list is stored by
	 * reference without a defensive copy.
	 *
	 * @param sql        SQL containing parameter placeholders
	 * @param parameters values in placeholder order, starting with JDBC parameter 1
	 * @param limit      maximum rows to be applied by the query consumer
	 */
	public record ParameterizedQuery(String sql, List<Object> parameters, int limit) {
	}

	private QueryExecutionUtility() {

	}

	/**
	 * Synchronous work in a transaction owned by this utility. Close all statements
	 * and result sets before returning a materialized result. Do not close the
	 * connection, change auto-commit, or commit/roll back. Nested operations must
	 * use connection-based helpers, not another engine-based read/write call.
	 */
	@FunctionalInterface
	public interface JdbcWork<T> {
		T run(Connection connection) throws Exception;
	}

	/**
	 * One stage of {@link QueryExecutionUtility#writeInStages}: a short name and a
	 * description, written to the log when the stage starts, and the work it runs.
	 *
	 * @param name        a short name for the stage, such as "tables"
	 * @param description what the stage does, such as "Creating the audit log
	 *                    tables, columns and indexes"
	 * @param work        the statements the stage runs
	 */
	public record JdbcStage(String name, String description, Work work) {

		/**
		 * The statements of a stage, run on the connection the stages share in one
		 * transaction and committed together when they return. The work does not
		 * commit, roll back, close the connection or change auto-commit.
		 * <ul>
		 * <li>A statement the work expects may fail, and goes on after, runs in
		 * {@link QueryExecutionUtility#runUndoingOnFailure}: Postgres refuses every
		 * later statement of a transaction once one fails.</li>
		 * <li>A check of the schema the stage changes, such as whether an index exists,
		 * runs on the stage's connection. A pooled engine runs its own checks on
		 * another connection, which does not see the stage's changes and can wait on
		 * the locks the stage holds.</li>
		 * <li>The work may save rows with {@link QueryExecutionUtility#write} of its
		 * own, which sees every stage before it. On a non-pooled connection that write
		 * runs on the stage's connection and also commits what the stage ran before it,
		 * and an engine read, such as {@link QueryExecutionUtility#read}, rolls it
		 * back.</li>
		 * </ul>
		 */
		@FunctionalInterface
		public interface Work {
			void run(Connection connection) throws Exception;
		}

		/**
		 * Checks that the stage has a name, a description and work, and trims the name
		 * and description.
		 *
		 * @throws IllegalArgumentException when the name or the description is blank
		 * @throws NullPointerException     when the work is null
		 */
		public JdbcStage {
			name = ValueUtils.requireNonBlank(name, "A JDBC stage needs a name");
			description = ValueUtils.requireNonBlank(description, "A JDBC stage needs a description");
			Objects.requireNonNull(work, "work");
		}
	}

	/** Binds values/settings without executing or closing the statement. */
	@FunctionalInterface
	public interface StatementBinder {
		void bind(PreparedStatement statement) throws Exception;
	}

	/**
	 * Binds every parameter for one batch row; the utility adds it to the batch.
	 */
	@FunctionalInterface
	public interface BatchBinder<T> {
		void bind(PreparedStatement statement, T row) throws Exception;
	}

	/**
	 * Maps the current row to a materialized value without advancing the cursor.
	 */
	@FunctionalInterface
	public interface RowMapper<T> {
		T map(ResultSet result) throws Exception;
	}

	/**
	 * Executes one prepared DML statement in an owned write transaction.
	 */
	public static int executeUpdate(IRDBMSEngine engine, String sql, StatementBinder binder) throws Exception {
		return write(engine, connection -> executeUpdate(connection, sql, binder));
	}

	/**
	 * Closes the statement; leaves the supplied connection and transaction owned by
	 * the caller.
	 */
	public static int executeUpdate(Connection connection, String sql, StatementBinder binder) throws Exception {
		Objects.requireNonNull(binder, "binder");
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			binder.bind(statement);
			return statement.executeUpdate();
		}
	}

	/**
	 * Executes a batch atomically; the binder must bind and add each batch entry.
	 */
	public static int[] executeBatch(IRDBMSEngine engine, String sql, StatementBinder batch) throws Exception {
		return write(engine, connection -> executeBatch(connection, sql, batch));
	}

	/**
	 * Supports custom/nested batch assembly within the caller's transaction.
	 * Returns JDBC update counts unchanged.
	 */
	public static int[] executeBatch(Connection connection, String sql, StatementBinder batch) throws Exception {
		Objects.requireNonNull(batch, "batch");
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			batch.bind(statement);
			return statement.executeBatch();
		}
	}

	/**
	 * Binds each row once and executes the whole batch in one owned transaction.
	 */
	public static <T> int[] executeBatch(IRDBMSEngine engine, String sql, Iterable<T> rows, BatchBinder<T> binder)
			throws Exception {
		return write(engine, connection -> executeBatch(connection, sql, rows, binder));
	}

	/**
	 * Clears parameters between rows; empty input executes an empty batch. Does not
	 * complete the caller's transaction.
	 */
	public static <T> int[] executeBatch(Connection connection, String sql, Iterable<T> rows, BatchBinder<T> binder)
			throws Exception {
		Objects.requireNonNull(rows, "rows");
		Objects.requireNonNull(binder, "binder");
		return executeBatch(connection, sql, statement -> {
			for (T row : rows) {
				statement.clearParameters();
				binder.bind(statement, row);
				statement.addBatch();
			}
		});
	}

	/**
	 * Binds a batch entry for each row a query reads from the source, and executes
	 * the batch every {@code flushEvery} rows, all in one owned transaction on the
	 * target.
	 *
	 * @return the number of rows batched
	 */
	public static int executeBatchFromQuery(IRDBMSEngine target, String sql, IDatabaseEngine source,
			SelectQueryStruct qs, int flushEvery, BatchBinder<IHeadersDataRow> binder) throws Exception {
		return write(target, connection -> executeBatchFromQuery(connection, sql, source, qs, flushEvery, binder));
	}

	/**
	 * Binds a batch entry for each row a query reads from the source, and executes
	 * the batch every {@code flushEvery} rows, so a large source never builds one
	 * batch in memory. Values that must go in as read, such as a clob, are in
	 * {@link IHeadersDataRow#getRawValues()}. Closes the wrapper and the statement;
	 * does not complete the caller's transaction.
	 *
	 * @return the number of rows batched
	 * @throws IllegalArgumentException when {@code flushEvery} is not positive
	 */
	public static int executeBatchFromQuery(Connection connection, String sql, IDatabaseEngine source,
			SelectQueryStruct qs, int flushEvery, BatchBinder<IHeadersDataRow> binder) throws Exception {
		Objects.requireNonNull(source, "source");
		Objects.requireNonNull(qs, "qs");
		Objects.requireNonNull(binder, "binder");
		if (flushEvery < 1) {
			throw new IllegalArgumentException("flushEvery must be positive");
		}
		int count = 0;
		try (PreparedStatement statement = connection.prepareStatement(sql);
				IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(source, qs)) {
			while (wrapper.hasNext()) {
				statement.clearParameters();
				binder.bind(statement, wrapper.next());
				statement.addBatch();
				if (++count % flushEvery == 0) {
					statement.executeBatch();
				}
			}
			if (count % flushEvery != 0) {
				statement.executeBatch();
			}
		}
		return count;
	}

	/**
	 * Returns the mapped first row, or null if absent; later rows are ignored. Owns
	 * a read transaction.
	 */
	public static <T> T queryOne(IRDBMSEngine engine, String sql, StatementBinder binder, RowMapper<T> mapper)
			throws Exception {
		return read(engine, connection -> queryOne(connection, sql, binder, mapper));
	}

	/**
	 * Maps at most one row and closes query resources without completing the
	 * caller's transaction.
	 */
	public static <T> T queryOne(Connection connection, String sql, StatementBinder binder, RowMapper<T> mapper)
			throws Exception {
		Objects.requireNonNull(binder, "binder");
		Objects.requireNonNull(mapper, "mapper");
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			binder.bind(statement);
			try (ResultSet result = statement.executeQuery()) {
				return result.next() ? mapper.map(result) : null;
			}
		}
	}

	/**
	 * Materializes a mutable list in row order, retaining duplicates and mapped
	 * nulls. Owns a read transaction.
	 */
	public static <T> List<T> queryList(IRDBMSEngine engine, String sql, StatementBinder binder, RowMapper<T> mapper)
			throws Exception {
		return read(engine, connection -> queryList(connection, sql, binder, mapper));
	}

	/**
	 * Returns an empty list for no rows; mapping/cursor failures propagate without
	 * returning a partial list.
	 */
	public static <T> List<T> queryList(Connection connection, String sql, StatementBinder binder, RowMapper<T> mapper)
			throws Exception {
		return queryList(connection, sql, binder, mapper, new ArrayList<>());
	}

	/**
	 * Appends into the caller's list, preserving accumulated rows if a later read
	 * or cleanup fails.
	 */
	public static <T> List<T> queryList(IRDBMSEngine engine, String sql, StatementBinder binder, RowMapper<T> mapper,
			List<T> rows) throws Exception {
		return read(engine, connection -> queryList(connection, sql, binder, mapper, rows));
	}

	/**
	 * Appends mapped rows without clearing the list or completing the caller's
	 * transaction.
	 */
	public static <T> List<T> queryList(Connection connection, String sql, StatementBinder binder, RowMapper<T> mapper,
			List<T> rows) throws Exception {
		Objects.requireNonNull(binder, "binder");
		Objects.requireNonNull(mapper, "mapper");
		Objects.requireNonNull(rows, "rows");
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			binder.bind(statement);
			try (ResultSet result = statement.executeQuery()) {
				while (result.next()) {
					rows.add(mapper.map(result));
				}
				return rows;
			}
		}
	}

	/**
	 * Compiles a structured SELECT into SQL with separate bindings, as
	 * {@link #flushPreparedRsToMap(IRDBMSEngine, SelectQueryStruct)} does, and maps
	 * each row with no statement timeout. See
	 * {@link #queryList(IRDBMSEngine, SelectQueryStruct, RowMapper, int)}.
	 *
	 * @param engine relational engine whose dialect and metadata compile the query
	 * @param qs     structured SELECT, with its filters, ordering and pagination
	 * @param mapper maps the current row without advancing the cursor
	 * @return a mutable list of the mapped rows in result order, or an empty list
	 *         for no rows
	 * @throws Exception if the query cannot be compiled, or preparing, executing or
	 *                   mapping fails
	 */
	public static <T> List<T> queryList(IRDBMSEngine engine, SelectQueryStruct qs, RowMapper<T> mapper)
			throws Exception {
		return queryList(engine, qs, mapper, 0);
	}

	/**
	 * Compiles a structured SELECT into SQL with separate bindings, as
	 * {@link #flushPreparedRsToMap(IRDBMSEngine, SelectQueryStruct)} does, and maps
	 * each row with the caller's mapper. The mapper reads the JDBC values itself,
	 * so a column keeps its own type, such as a timestamp's exact value, rather
	 * than the wrapper's conversion. Values are bound in order with
	 * {@link PreparedStatement#setObject(int, Object)}. Owns a read transaction and
	 * closes the statement and result set on all paths.
	 *
	 * @param engine              relational engine whose dialect and metadata
	 *                            compile the query
	 * @param qs                  structured SELECT, with its filters, ordering and
	 *                            pagination
	 * @param mapper              maps the current row without advancing the cursor
	 * @param queryTimeoutSeconds non-negative JDBC timeout in seconds; zero means
	 *                            no timeout
	 * @return a mutable list of the mapped rows in result order, or an empty list
	 *         for no rows
	 * @throws IllegalArgumentException if the timeout is negative, or the query
	 *                                  shape or a value is unsupported
	 * @throws Exception                if preparing, executing or mapping fails
	 */
	public static <T> List<T> queryList(IRDBMSEngine engine, SelectQueryStruct qs, RowMapper<T> mapper,
			int queryTimeoutSeconds) throws Exception {
		if (queryTimeoutSeconds < 0) {
			throw new IllegalArgumentException("The query timeout cannot be negative");
		}
		CompiledQuery query = new ParameterizedSqlInterpreter(engine).compile(qs);
		return queryList(engine, query.sql(), statement -> {
			statement.setQueryTimeout(queryTimeoutSeconds);
			for (int i = 0; i < query.parameters().size(); i++) {
				statement.setObject(i + 1, query.parameters().get(i));
			}
		}, mapper);
	}

	/**
	 * Executes query-only work, rolling back a successful manual read transaction
	 * before releasing the connection. This is a caller contract: SQL is not
	 * inspected and the connection is not made read-only. Owns the entire
	 * transaction; do not use with another caller's unfinished transaction.
	 */
	public static <T> T read(IRDBMSEngine engine, JdbcWork<T> work) throws Exception {
		return executeJdbc(engine, false, work);
	}

	/**
	 * Executes one atomic operation and commits before returning its result,
	 * including when the acquired connection already has auto-commit disabled. Owns
	 * the entire transaction; do not use with another caller's unfinished
	 * transaction. A cleanup failure after commit does not undo committed writes.
	 * No failures are retried automatically.
	 */
	public static <T> T write(IRDBMSEngine engine, JdbcWork<T> work) throws Exception {
		return executeJdbc(engine, true, work);
	}

	/**
	 * Runs work that reads before it inserts in one write, as {@link #write} does,
	 * and runs it once more when a unique key refuses its insert, as
	 * {@link #isDuplicateKey(Throwable)} tells. Another writer saved the same key
	 * between this write's read and its insert, so the second run reads that row
	 * and takes the work's path for a row that exists. A failure of the second run,
	 * or any failure that is not a duplicate key, is thrown.
	 *
	 * @param engine the database
	 * @param work   the work, which reads the row it would insert first
	 * @return the result of the run that saved
	 * @throws Exception when the write fails for another reason, or fails again
	 */
	public static <T> T writeRetryingOnDuplicateKey(IRDBMSEngine engine, JdbcWork<T> work) throws Exception {
		try {
			return write(engine, work);
		} catch (Exception e) {
			if (!isDuplicateKey(e)) {
				throw e;
			}
			classLogger.info("A unique key on {} refused a row another writer saved first; running the write again",
					engine.getEngineId());
			return write(engine, work);
		}
	}

	/**
	 * Whether a failure, or a failure it wraps, is a unique key refusing a row:
	 * SQLSTATE 23505, or SQLSTATE 23000 with the vendor's duplicate key code. The
	 * causes of each failure and the next exceptions of a SQL failure, such as a
	 * failed batch, are checked.
	 *
	 * @param failure the failure, or null
	 * @return true when a unique key refused a row
	 */
	public static boolean isDuplicateKey(Throwable failure) {
		Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
		Deque<Throwable> pending = new ArrayDeque<>();
		if (failure != null) {
			pending.push(failure);
		}
		while (!pending.isEmpty()) {
			Throwable current = pending.pop();
			if (!seen.add(current)) {
				continue;
			}
			if (current instanceof SQLException sqlFailure) {
				String state = sqlFailure.getSQLState();
				if (UNIQUE_VIOLATION_STATE.equals(state) || (INTEGRITY_VIOLATION_STATE.equals(state)
						&& DUPLICATE_KEY_CODES.contains(sqlFailure.getErrorCode()))) {
					return true;
				}
				if (sqlFailure.getNextException() != null) {
					pending.push(sqlFailure.getNextException());
				}
			}
			if (current.getCause() != null) {
				pending.push(current.getCause());
			}
		}
		return false;
	}

	/**
	 * Runs stages in order on one connection, each in a transaction of its own that
	 * is committed when the stage returns, so every stage sees what the stages
	 * before it saved. A system database's start up sync is the case it is for: the
	 * stage that syncs the schema is committed before the stage that fills the new
	 * columns runs. When a stage or its commit fails, that stage is rolled back,
	 * the stages after it do not run, and the stages before it stay saved. A
	 * connection that auto commits has auto commit turned off while the stages run,
	 * and turned back on once the last commit or rollback goes through. The
	 * connection is released either way. A non-pooled connection is held for every
	 * stage, as {@link #write} holds it. Each stage's number, name and description
	 * are written to the log as it starts, such as "Starting stage 2 of 3 (sync) on
	 * security: Creating the tables, columns and indexes SecurityOwlCreator
	 * declares".
	 *
	 * <p>
	 * H2, MySQL and Oracle commit each schema statement as it runs, so on them a
	 * stage's tables, columns and indexes stay saved when a later statement of the
	 * stage fails.
	 *
	 * @param engine the database
	 * @param stages the stages, in the order they run
	 * @throws Exception when a stage or its commit fails, with any rollback or
	 *                   release failure suppressed on it, or when only the release
	 *                   fails
	 */
	public static void writeInStages(IRDBMSEngine engine, JdbcStage... stages) throws Exception {
		Objects.requireNonNull(engine, "engine");
		Objects.requireNonNull(stages, "stages");
		for (JdbcStage stage : stages) {
			Objects.requireNonNull(stage, "stage");
		}
		Connection connection = Objects.requireNonNull(engine.getConnection(), "connection");
		if (engine.isConnectionPooling()) {
			runStagesOnConnection(engine, connection, stages);
			return;
		}
		// Engine proxies can share the same non-pooled connection.
		synchronized (connection) {
			runStagesOnConnection(engine, connection, stages);
		}
	}

	private static void runStagesOnConnection(IRDBMSEngine engine, Connection connection, JdbcStage[] stages)
			throws Exception {
		Boolean originalAutoCommit = null;
		boolean changeAttempted = false;
		boolean transactionEnded = false;
		Throwable failure = null;
		try {
			originalAutoCommit = connection.getAutoCommit();
			if (originalAutoCommit) {
				// A driver may change state before reporting failure.
				changeAttempted = true;
				connection.setAutoCommit(false);
			}
			for (int i = 0; i < stages.length; i++) {
				JdbcStage stage = stages[i];
				classLogger.info("Starting stage {} of {} ({}) on {}: {}", i + 1, stages.length, stage.name(),
						engine.getEngineId(), stage.description());
				stage.work().run(connection);
				connection.commit();
			}
			transactionEnded = true;
		} catch (Exception | Error e) {
			failure = e;
			// A failure reading auto-commit leaves no transaction open
			if (originalAutoCommit != null) {
				Throwable cleanup = ConnectionUtils.rollbackConnection(connection);
				transactionEnded = cleanup == null;
				failure = ConnectionUtils.jdbcCleanupFailure(failure, cleanup);
			}
		}
		// Never enable auto-commit after a failed rollback.
		if (changeAttempted && transactionEnded) {
			try {
				connection.setAutoCommit(true);
			} catch (Exception | Error cleanup) {
				failure = ConnectionUtils.jdbcCleanupFailure(failure, cleanup, "Error restoring JDBC auto-commit");
			}
		}
		failure = ConnectionUtils.jdbcCleanupFailure(failure,
				ConnectionUtils.closeConnectionIfPooling(engine, connection));
		if (failure instanceof Exception) {
			throw (Exception) failure;
		}
		if (failure instanceof Error) {
			throw (Error) failure;
		}
	}

	/**
	 * Runs work that may fail inside a transaction the caller goes on with, such as
	 * a stage's drop of a constraint that may not exist. On a connection that does
	 * not auto commit, a failure rolls back to a savepoint set before the work, so
	 * only the work's own statements are undone and the transaction stays usable:
	 * Postgres refuses every later statement of a transaction once one fails. On a
	 * connection that auto commits, the work runs as it is. The failure is thrown
	 * for the caller to handle.
	 *
	 * @param connection connection whose transaction the caller owns
	 * @param work       the statements that may fail
	 * @throws Exception the work's failure, with any failure to roll back to the
	 *                   savepoint suppressed on it, or a failure to set the
	 *                   savepoint
	 */
	public static void runUndoingOnFailure(Connection connection, JdbcStage.Work work) throws Exception {
		Objects.requireNonNull(connection, "connection");
		Objects.requireNonNull(work, "work");
		if (connection.getAutoCommit()) {
			work.run(connection);
			return;
		}
		Savepoint savepoint = connection.setSavepoint();
		try {
			work.run(connection);
		} catch (Exception | Error e) {
			try {
				connection.rollback(savepoint);
			} catch (Exception | Error cleanup) {
				ConnectionUtils.jdbcCleanupFailure(e, cleanup, "Error rolling back to a JDBC savepoint");
			}
			throw e;
		}
	}

	private static <T> T executeJdbc(IRDBMSEngine engine, boolean write, JdbcWork<T> work) throws Exception {
		Objects.requireNonNull(engine, "engine");
		Objects.requireNonNull(work, "work");
		boolean pooling = engine.isConnectionPooling();
		Connection connection = Objects.requireNonNull(engine.getConnection(), "connection");
		if (pooling) {
			return withJdbcConnection(engine, connection, write, work);
		}
		// Engine proxies can share the same non-pooled connection.
		synchronized (connection) {
			return withJdbcConnection(engine, connection, write, work);
		}
	}

	private static <T> T withJdbcConnection(IRDBMSEngine engine, Connection connection, boolean write, JdbcWork<T> work)
			throws Exception {
		Boolean originalAutoCommit = null;
		boolean manualTransaction = false;
		boolean changeAttempted = false;
		boolean transactionEnded = false;
		boolean rollbackAttempted = false;
		Throwable failure = null;
		T result = null;
		try {
			originalAutoCommit = connection.getAutoCommit();
			manualTransaction = !originalAutoCommit;
			if (write && originalAutoCommit) {
				// A driver may change state before reporting failure.
				changeAttempted = true;
				connection.setAutoCommit(false);
				manualTransaction = true;
			}
			result = work.run(connection);
			if (write) {
				connection.commit();
			} else if (manualTransaction) {
				rollbackAttempted = true;
				failure = ConnectionUtils.rollbackConnection(connection);
			}
			transactionEnded = failure == null;
		} catch (Exception | Error e) {
			failure = e;
			if (!rollbackAttempted && (manualTransaction || changeAttempted)) {
				Throwable cleanup = ConnectionUtils.rollbackConnection(connection);
				transactionEnded = cleanup == null;
				failure = ConnectionUtils.jdbcCleanupFailure(failure, cleanup);
			}
		}
		// Never enable auto-commit after a failed rollback, or guess an unread state.
		if (changeAttempted && transactionEnded && originalAutoCommit != null) {
			try {
				connection.setAutoCommit(originalAutoCommit);
			} catch (Exception | Error cleanup) {
				failure = ConnectionUtils.jdbcCleanupFailure(failure, cleanup, "Error restoring JDBC auto-commit");
			}
		}
		failure = ConnectionUtils.jdbcCleanupFailure(failure,
				ConnectionUtils.closeConnectionIfPooling(engine, connection));
		if (failure instanceof Exception) {
			throw (Exception) failure;
		}
		if (failure instanceof Error) {
			throw (Error) failure;
		}
		return result;
	}

	/**
	 * Executes a query and returns the first column of its first row as a string.
	 * The value is cast to {@link String}, not converted with {@code toString()}.
	 * Later rows and columns are ignored.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query whose first column is a string or {@code null}
	 * @return the first value, or {@code null} if it is null or there are no rows
	 * @throws IllegalArgumentException if execution, casting, iteration, or wrapper
	 *                                  closure fails
	 */
	public static String flushToString(IDatabaseEngine engine, SelectQueryStruct qs) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				return (String) wrapper.next().getValues()[0];
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result to String", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return null;
	}

	/**
	 * Executes a query and returns the first non-null value in its first column,
	 * converted with {@link Number#intValue()}. Rows with a null first column are
	 * skipped; other columns are ignored.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query whose first column contains numbers or nulls
	 * @return the converted value, or {@code null} if no non-null value is found
	 * @throws IllegalArgumentException if execution, numeric conversion, iteration,
	 *                                  or wrapper closure fails
	 */
	public static Integer flushToInteger(IDatabaseEngine engine, SelectQueryStruct qs) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				Number val = ((Number) wrapper.next().getValues()[0]);
				if (val != null) {
					return val.intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result to Integer", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return null;
	}

	/**
	 * Executes a query and returns the first non-null value in its first column,
	 * converted with {@link Number#longValue()}. Rows with a null first column are
	 * skipped; other columns are ignored.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query whose first column contains numbers or nulls
	 * @return the converted value, or {@code null} if no non-null value is found
	 * @throws IllegalArgumentException if execution, numeric conversion, iteration,
	 *                                  or wrapper closure fails
	 */
	public static Long flushToLong(IDatabaseEngine engine, SelectQueryStruct qs) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				Number val = ((Number) wrapper.next().getValues()[0]);
				if (val != null) {
					return val.longValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result to Long", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return null;
	}

	/**
	 * Executes a query and converts each first-column value with
	 * {@link Object#toString()}. Null first-column values are not supported.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query whose first-column values are non-null
	 * @return a mutable list in row order, retaining duplicates; empty for no rows
	 * @throws IllegalArgumentException if a first-column value is null, or
	 *                                  execution, conversion, iteration, or wrapper
	 *                                  closure fails
	 */
	public static List<String> flushToListString(IDatabaseEngine engine, SelectQueryStruct qs) {
		List<String> values = new ArrayList<String>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				values.add(wrapper.next().getValues()[0].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result to List<String>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return values;
	}

	/**
	 * Executes a query and collects distinct first-column values after converting
	 * them with {@link Object#toString()}. Null first-column values are not
	 * supported.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query whose first-column values are non-null
	 * @param order  {@code true} for natural string ordering in a {@link TreeSet};
	 *               {@code false} for a {@link HashSet} with unspecified order
	 * @return a mutable set of distinct strings, or an empty set for no rows
	 * @throws IllegalArgumentException if a first-column value is null, or
	 *                                  execution, conversion, iteration, or wrapper
	 *                                  closure fails
	 */
	public static Set<String> flushToSetString(IDatabaseEngine engine, SelectQueryStruct qs, boolean order) {
		Set<String> values = null;
		if (order) {
			values = new TreeSet<String>();
		} else {
			values = new HashSet<String>();
		}
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				values.add(wrapper.next().getValues()[0].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result to Set<String>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return values;
	}

	/**
	 * Executes a raw query and collects distinct first-column values after
	 * converting them with {@link Object#toString()}. The query text is passed to
	 * {@link WrapperManager} unchanged; this overload does not bind parameters.
	 * Null first-column values are not supported.
	 *
	 * @param engine database engine used to execute the query
	 * @param query  raw query whose first-column values are non-null
	 * @param order  {@code true} for natural string ordering in a {@link TreeSet};
	 *               {@code false} for a {@link HashSet} with unspecified order
	 * @return a mutable set of distinct strings, or an empty set for no rows
	 * @throws IllegalArgumentException if a first-column value is null, or
	 *                                  execution, conversion, iteration, or wrapper
	 *                                  closure fails
	 */
	public static Set<String> flushToSetString(IDatabaseEngine engine, String query, boolean order) {
		Set<String> values = null;
		if (order) {
			values = new TreeSet<String>();
		} else {
			values = new HashSet<String>();
		}
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, query)) {
			while (wrapper.hasNext()) {
				values.add(wrapper.next().getValues()[0].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error flushing raw query result to Set<String>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return values;
	}

	/**
	 * Executes a query and converts every row to a new array of strings in column
	 * order. String conversion represents null values as the literal
	 * {@code "null"}.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query to execute
	 * @return a mutable list of string arrays in row order, or an empty list for no
	 *         rows
	 * @throws IllegalArgumentException if execution, conversion, iteration, or
	 *                                  wrapper closure fails
	 */
	public static List<String[]> flushRsToListOfStrArray(IDatabaseEngine engine, SelectQueryStruct qs) {
		List<String[]> ret = new ArrayList<String[]>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				Object[] values = headerRow.getValues();
				int len = values.length;
				String[] strVals = new String[len];
				for (int i = 0; i < len; i++) {
					strVals[i] = values[i] + "";
				}
				ret.add(strVals);
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result set to List<String[]>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return ret;
	}

	/**
	 * Executes a query and collects each row's value array in column order. Values,
	 * including nulls, retain their wrapper-provided types; arrays are not copied.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query to execute
	 * @return a mutable list of value arrays in row order, or an empty list for no
	 *         rows
	 * @throws IllegalArgumentException if execution, iteration, or wrapper closure
	 *                                  fails
	 */
	public static List<Object[]> flushRsToListOfObjArray(IDatabaseEngine engine, SelectQueryStruct qs) {
		List<Object[]> ret = new ArrayList<Object[]>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				ret.add(wrapper.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result set to List<Object[]>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return ret;
	}

	/**
	 * Executes a query and collects the wrapper-provided row arrays without copying
	 * their values or changing nulls.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query to execute
	 * @return a mutable list of value arrays in row order, or an empty list for no
	 *         rows
	 * @throws IllegalArgumentException if execution, iteration, or wrapper closure
	 *                                  fails
	 * @deprecated Use
	 *             {@link #flushRsToListOfObjArray(IDatabaseEngine, SelectQueryStruct)}.
	 */
	@Deprecated
	static List<Object[]> flushRsToMatrix(IDatabaseEngine engine, SelectQueryStruct qs) {
		List<Object[]> ret = new ArrayList<Object[]>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				ret.add(wrapper.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error flushing query result set to matrix", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return ret;
	}

	/**
	 * Executes a query and maps each row's headers to its values using
	 * {@link #flushWrapperToMap(IRawSelectWrapper)}. JDBC CLOB and BLOB values are
	 * read as strings; other values, including nulls, retain their types.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query to execute
	 * @return a mutable list of row maps in row order, or an empty list for no rows
	 * @throws IllegalArgumentException if execution, conversion, iteration, or
	 *                                  wrapper closure fails
	 */
	public static List<Map<String, Object>> flushRsToMap(IDatabaseEngine engine, SelectQueryStruct qs) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			return flushWrapperToMap(wrapper);
		} catch (Exception e) {
			classLogger.error("Error flushing query result set to List<Map>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}
	}

	/**
	 * Compiles a structured JDBC query with separate bindings and materializes the
	 * usual wrapper-provided headers and value types. Closes the owned read on all
	 * paths.
	 */
	public static List<Map<String, Object>> flushPreparedRsToMap(IRDBMSEngine engine, SelectQueryStruct qs) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getPreparedWrapper(engine, qs)) {
			return flushWrapperToMap(wrapper);
		} catch (Exception e) {
			throw new IllegalArgumentException("Error executing prepared query", e);
		}
	}

	/**
	 * Executes a query and maps each row's headers to values, optionally parsing
	 * selected columns as JSON objects. Conversion follows
	 * {@link #flushWrapperToMap(IRawSelectWrapper, Set)}.
	 *
	 * @param engine  database engine used to execute the query
	 * @param qs      query to execute
	 * @param mapKeys exact, case-sensitive headers to parse as JSON objects; null
	 *                or empty disables JSON parsing. All columns remain in each
	 *                row.
	 * @return a mutable list of row maps in row order, or an empty list for no rows
	 * @throws IllegalArgumentException if execution, LOB conversion, iteration, or
	 *                                  wrapper closure fails
	 */
	public static List<Map<String, Object>> flushRsToMap(IDatabaseEngine engine, SelectQueryStruct qs,
			Set<String> mapKeys) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			return flushWrapperToMap(wrapper, mapKeys);
		} catch (Exception e) {
			classLogger.error("Error flushing query result set to List<Map> with key filter", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}
	}

	/**
	 * Executes a parameterized read and maps result headers to values using
	 * {@link #flushWrapperToMap(IRawSelectWrapper)}. Values are bound in list order
	 * with {@link PreparedStatement#setObject(int, Object)}, including nulls.
	 * Headers and wrapper-provided value types are preserved; JDBC CLOBs and BLOBs
	 * are read as strings. No JSON parsing or API-specific formatting is applied.
	 *
	 * <p>
	 * The query limit is applied with {@link PreparedStatement#setMaxRows(int)} and
	 * the timeout with {@link PreparedStatement#setQueryTimeout(int)}. Zero
	 * disables the respective JDBC limit. Callers enforce any application-specific
	 * maximums before calling this method.
	 *
	 * <p>
	 * The result set and statement are closed on success or failure. Pooled
	 * connections are released through {@link ConnectionUtils}; non-pooled engine
	 * connections remain open. Manual read transactions are completed by rollback.
	 * Cleanup failures are logged and retain the original failure when one exists.
	 *
	 * @param engine              relational database engine used to prepare the
	 *                            query
	 * @param query               non-null query with non-blank SQL, a non-null
	 *                            parameter list, and a non-negative row limit
	 * @param queryTimeoutSeconds non-negative JDBC timeout in seconds; zero means
	 *                            no timeout
	 * @return a mutable list of row maps in result order, or an empty list for no
	 *         rows; map key order is unspecified
	 * @throws IllegalArgumentException if arguments are invalid or preparing,
	 *                                  binding, executing, reading, or converting
	 *                                  the query fails; execution failures retain
	 *                                  their cause without including database
	 *                                  details in the exception message
	 */
	public static List<Map<String, Object>> flushRsToMap(IRDBMSEngine engine, ParameterizedQuery query,
			int queryTimeoutSeconds) {
		if (engine == null || query == null || query.sql() == null || query.sql().isBlank()
				|| query.parameters() == null || query.limit() < 0 || queryTimeoutSeconds < 0) {
			throw new IllegalArgumentException(
					"A database engine, SQL, parameters, and non-negative limits are required");
		}
		try {
			return read(engine, connection -> flushRsToMap(connection, query, queryTimeoutSeconds));
		} catch (Exception e) {
			classLogger.error("Error executing parameterized query", e);
			throw new IllegalArgumentException("Error executing parameterized query", e);
		}
	}

	/**
	 * Executes a parameterized query within a caller-owned transaction. Preserves
	 * the engine overload's limits, timeout, binding and result mapping, but only
	 * closes the statement and result set it creates. Does not change or close the
	 * connection, commit, or roll back. Failures propagate to the transaction
	 * owner.
	 */
	public static List<Map<String, Object>> flushRsToMap(Connection connection, ParameterizedQuery query,
			int queryTimeoutSeconds) throws Exception {
		if (connection == null || query == null || query.sql() == null || query.sql().isBlank()
				|| query.parameters() == null || query.limit() < 0 || queryTimeoutSeconds < 0) {
			throw new IllegalArgumentException(
					"A database connection, SQL, parameters, and non-negative limits are required");
		}
		try (PreparedStatement statement = connection.prepareStatement(query.sql())) {
			statement.setMaxRows(query.limit());
			statement.setQueryTimeout(queryTimeoutSeconds);
			for (int i = 0; i < query.parameters().size(); i++) {
				statement.setObject(i + 1, query.parameters().get(i));
			}
			try (ResultSet result = statement.executeQuery()) {
				return flushWrapperToMap(RawRDBMSSelectWrapper.flushRsToWrapper(result));
			}
		}
	}

	/**
	 * Executes a query and maps each row's first column to its second column.
	 * Additional columns are ignored. Later rows replace earlier values for the
	 * same key; null keys and values are retained.
	 *
	 * @param engine database engine used to execute the query
	 * @param qs     query returning at least two columns per row
	 * @return a mutable map with unspecified key order, or an empty map for no rows
	 * @throws IllegalArgumentException if a row has fewer than two columns, or
	 *                                  execution, iteration, or wrapper closure
	 *                                  fails
	 */
	public static Map<Object, Object> flushRsToKeyValueMap(IDatabaseEngine engine, SelectQueryStruct qs) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			Map<Object, Object> result = new HashMap<>();
			try {
				while (wrapper.hasNext()) {
					IHeadersDataRow headerRow = wrapper.next();
					Object[] values = headerRow.getValues();
					result.put(values[0], values[1]);
				}
			} catch (Exception e) {
				classLogger.error("Error iterating query result set to key-value Map", e);
				throw new IllegalArgumentException("Error executing query: " + e.getMessage());
			}
			return result;
		} catch (Exception e) {
			classLogger.error("Error flushing query result set to key-value Map", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}
	}

	/**
	 * Consumes the remaining rows of an existing wrapper and maps headers to
	 * values. Equivalent to {@link #flushWrapperToMap(IRawSelectWrapper, Set)} with
	 * no JSON columns selected. JDBC CLOB and BLOB values are read as strings;
	 * other values, including nulls, retain their types.
	 *
	 * <p>
	 * This method does not close the wrapper; the caller owns its lifecycle.
	 *
	 * @param wrapper executed wrapper positioned before the next row to consume
	 * @return a mutable list of row maps in iteration order, or an empty list if
	 *         the wrapper has no remaining rows; map key order is unspecified
	 * @throws IllegalArgumentException if reading or converting a row fails
	 */
	public static List<Map<String, Object>> flushWrapperToMap(IRawSelectWrapper wrapper) {
		return flushWrapperToMap(wrapper, null);
	}

	/**
	 * Consumes the remaining rows of an existing wrapper and maps each row's
	 * headers to values. Header spelling is preserved; duplicate headers overwrite
	 * earlier columns with the same header.
	 *
	 * <p>
	 * For headers in {@code mapKeys}, string values (including text read from JDBC
	 * CLOBs or BLOBs) are parsed as JSON objects. Successful parsing produces
	 * nested maps and lists, with numbers represented as {@link Long} or
	 * {@link Double}. If parsing does not produce an object, the original wrapper
	 * value is retained. For other headers, CLOBs and BLOBs are converted to
	 * strings and other values, including nulls, are retained unchanged. The
	 * selected headers do not filter which columns are returned.
	 *
	 * <p>
	 * This method does not close the wrapper; the caller owns its lifecycle.
	 *
	 * @param wrapper executed wrapper positioned before the next row to consume
	 * @param mapKeys exact, case-sensitive headers to parse as JSON objects; null
	 *                or empty disables JSON parsing
	 * @return a mutable list of row maps in iteration order, or an empty list if
	 *         the wrapper has no remaining rows; map key order is unspecified
	 * @throws IllegalArgumentException if iteration or LOB conversion fails;
	 *                                  invalid JSON retains the original value
	 *                                  instead
	 */
	public static List<Map<String, Object>> flushWrapperToMap(IRawSelectWrapper wrapper, Set<String> mapKeys) {
		List<Map<String, Object>> result = new ArrayList<>();
		try {
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				String[] headers = headerRow.getHeaders();
				Object[] values = headerRow.getValues();
				Map<String, Object> map = new HashMap<String, Object>();
				for (int i = 0; i < headers.length; i++) {
					String value = null;
					if (values[i] instanceof java.sql.Clob) {
						value = AbstractSqlQueryUtil.flushClobToString((java.sql.Clob) values[i]);
					} else if (values[i] instanceof java.sql.Blob) {
						value = AbstractSqlQueryUtil.flushBlobToString((java.sql.Blob) values[i]);
					}
					if (mapKeys != null && mapKeys.contains(headers[i])) {
						Map<String, Object> processedValue = convertJsonString(value == null ? values[i] : value);
						map.put(headers[i], processedValue == null ? values[i] : processedValue);
					} else {
						map.put(headers[i], value == null ? values[i] : value);
					}
				}
				result.add(map);
			}
		} catch (Exception e) {
			classLogger.error("Error flushing wrapper result set to List<Map>", e);
			throw new IllegalArgumentException("Error executing query: " + e.getMessage());
		}

		return result;
	}

	/**
	 * Attempts to parse a string value as a JSON object using the shared Gson
	 * configuration. Conversion errors are treated as an unavailable conversion.
	 *
	 * @param jsonString candidate value, expected to be a string containing a JSON
	 *                   object
	 * @return the parsed map, or {@code null} for null, non-string, or unparseable
	 *         input, or when parsing produces null
	 */
	private static Map<String, Object> convertJsonString(Object jsonString) {
		if (jsonString == null) {
			return null;
		}
		try {
			String json = (String) jsonString;
			Type type = new TypeToken<Map<String, Object>>() {
			}.getType();
			return GSON.fromJson(json, type);
		} catch (Exception e) {
			// Not a valid JSON object return null
			return null;
		}
	}
}
