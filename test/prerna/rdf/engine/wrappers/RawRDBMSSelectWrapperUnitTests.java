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
package prerna.rdf.engine.wrappers;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.zaxxer.hikari.HikariDataSource;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.util.JdbcTestDatabase;

/**
 * Tests how {@link RawRDBMSSelectWrapper} reads the rows of a SQL query, runs
 * it again after a reset, and closes what it opened. The queries run on a real
 * database in memory.
 */
class RawRDBMSSelectWrapperUnitTests {

	/**
	 * A query that runs on a given connection returns its headers, types, counts
	 * and rows, and leaves the connection open.
	 */
	@Test
	void legacyConnectionExecutionStillMapsRowsAndCounts() throws Exception {
		try (var db = new JdbcTestDatabase();
				var wrapper = RawRDBMSSelectWrapper.directExecutionViaConnection(db.connection, "SELECT 42 AS ANSWER",
						false)) {
			assertEquals(RawRDBMSSelectWrapper.class, wrapper.getClass());
			assertArrayEquals(new String[] { "ANSWER" }, wrapper.getHeaders());
			assertArrayEquals(new SemossDataType[] { SemossDataType.INT }, wrapper.getTypes());
			assertEquals(1, wrapper.getMetaData().getColumnCount());
			assertEquals(1, wrapper.getNumRows());
			assertEquals(1, wrapper.getNumRecords());
			assertFalse(wrapper.flushable());
			assertNull(wrapper.flush());
			assertTrue(wrapper.hasNext());
			assertTrue(wrapper.hasNext()); // Reading ahead must not skip a row.
			assertEquals(42, wrapper.next().getValues()[0]);
			assertFalse(wrapper.hasNext());
			assertThrows(NoSuchElementException.class, wrapper::next);
			assertFalse(db.connection.isClosed());
		}
	}

	/**
	 * Each JDBC type is read as its matching Java value, a text in a binary column
	 * is read as text, and a missing value is null.
	 */
	@Test
	void sharedConverterPreservesJdbcValueTypesAndNulls() throws Exception {
		// one column for each JDBC type, and a last one without a value
		String sql = "SELECT 42, CAST(5000000000 AS BIGINT), CAST(1.25 AS DECIMAL(8,2)), "
				+ "DATE '2026-01-02', TIMESTAMP '2026-01-02 03:04:05', CAST('text' AS CLOB), "
				+ "CAST(X'68656c6c6f' AS BLOB), CAST(X'616263' AS BINARY(3)), "
				+ "CAST(X'646566' AS VARBINARY), TRUE, ARRAY[1,2], 'label', CAST(NULL AS INTEGER)";
		try (var db = new JdbcTestDatabase();
				var wrapper = RawRDBMSSelectWrapper.directExecutionViaConnection(db.connection, sql, false)) {
			// the date and the timestamp are read in this zone
			wrapper.databaseZoneId = ZoneOffset.UTC;
			Object[] row = wrapper.next().getValues();
			assertEquals(42, row[0]);
			assertEquals(5000000000L, row[1]);
			assertEquals(1.25d, row[2]);
			assertEquals("2026-01-02", assertInstanceOf(SemossDate.class, row[3]).toString());
			assertEquals("2026-01-02 03:04:05", assertInstanceOf(SemossDate.class, row[4]).toString());
			assertEquals("text", row[5]);
			assertEquals("hello", row[6]);
			assertEquals("abc", row[7]);
			assertEquals("def", row[8]);
			assertEquals(true, row[9]);
			assertArrayEquals(new Object[] { 1, 2 }, (Object[]) row[10]);
			assertEquals("label", row[11]);
			assertNull(row[12]);
			assertFalse(wrapper.hasNext());
		}
	}

	/**
	 * The connection of the engine stays open when the wrapper closes, unless the
	 * wrapper was told to close it after execution.
	 *
	 * @param closeConnection whether the wrapper closes the connection after
	 *                        execution
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void engineExecutionKeepsTheLegacyConnectionPolicy(boolean closeConnection) throws Exception {
		try (var db = new JdbcTestDatabase(); var wrapper = new RawRDBMSSelectWrapper()) {
			when(db.engine.execQuery("SELECT 7 AS VALUE_COLUMN")).thenAnswer(call -> {
				Statement statement = db.connection.createStatement();
				// this map is what an engine without a pool returns for a query
				return Map.of(IRDBMSEngine.STATEMENT_OBJECT, statement, IRDBMSEngine.ENGINE_CONNECTION_OBJECT,
						db.connection, IRDBMSEngine.RESULTSET_OBJECT,
						statement.executeQuery("SELECT 7 AS VALUE_COLUMN"));
			});
			wrapper.setEngine(db.engine);
			wrapper.setQuery("SELECT 7 AS VALUE_COLUMN");
			wrapper.setCloseConenctionAfterExecution(closeConnection);
			wrapper.execute();
			assertEquals(7, wrapper.next().getValues()[0]);
			verify(db.engine).execQuery("SELECT 7 AS VALUE_COLUMN");
			wrapper.close();
			assertEquals(closeConnection, db.connection.isClosed());
		}
	}

	/**
	 * The query and the engine of a wrapper can be replaced as long as it did not
	 * run.
	 */
	@Test
	void ordinaryWrappersStillAllowChangingTheQueryAndEngine() throws Exception {
		try (var wrapper = new RawRDBMSSelectWrapper()) {
			var first = mock(IRDBMSEngine.class);
			var second = mock(IRDBMSEngine.class);
			wrapper.setQuery("SELECT 1");
			wrapper.setEngine(first);
			wrapper.setQuery("SELECT 2");
			wrapper.setEngine(second);
			assertEquals("SELECT 2", wrapper.getQuery());
			assertSame(second, wrapper.getEngine());
		}
	}

	/**
	 * A query that fails on a given connection closes its statement, and closes the
	 * connection only when the caller asked for that.
	 *
	 * @param closeIfFail whether a failure closes the connection
	 * @throws Exception if a mock cannot be set up
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void directExecutionFailureRespectsCloseIfFail(boolean closeIfFail) throws Exception {
		Connection connection = mock(Connection.class);
		Statement statement = mock(Statement.class);
		SQLException failure = new SQLException("query failed");
		when(connection.createStatement()).thenReturn(statement);
		when(statement.executeQuery("SELECT 1")).thenThrow(failure);
		assertSame(failure, assertThrows(SQLException.class,
				() -> RawRDBMSSelectWrapper.directExecutionViaConnection(connection, "SELECT 1", closeIfFail)));
		verify(statement).close();
		verify(connection, times(closeIfFail ? 1 : 0)).close();
	}

	/**
	 * A result whose columns cannot be described gives a wrapper without headers
	 * and rows, and throws nothing.
	 */
	@Test
	void metadataFailuresKeepLegacyLogAndContinueBehavior() throws Exception {
		ResultSet result = mock(ResultSet.class);
		when(result.getMetaData()).thenThrow(new SQLException("metadata unavailable"));
		try (var wrapper = assertDoesNotThrow(() -> RawRDBMSSelectWrapper.flushRsToWrapper(result))) {
			assertNull(wrapper.getHeaders());
			assertFalse(wrapper.hasNext());
		}
		verify(result).close();
	}

	/**
	 * A failure to close the result after the last row is not thrown to the caller.
	 */
	@Test
	void exhaustionKeepsLegacyLogAndContinueBehaviorForCloseFailures() throws Exception {
		try (var db = new JdbcTestDatabase();
				var wrapper = RawRDBMSSelectWrapper.directExecutionViaConnection(db.connection, "SELECT 1 WHERE 1=0",
						false)) {
			// the spy keeps the real result, and only its close fails
			wrapper.rs = spy(wrapper.rs);
			doThrow(new SQLException("close failed")).when(wrapper.rs).close();
			assertFalse(assertDoesNotThrow(wrapper::hasNext));
		}
	}

	/**
	 * A database error while a row is read is thrown with the text of its cause,
	 * and the connection stays open.
	 */
	@Test
	void cursorFailuresKeepLegacyErrorMessage() throws Exception {
		try (var db = new JdbcTestDatabase();
				var wrapper = RawRDBMSSelectWrapper.directExecutionViaConnection(db.connection, "SELECT 1", false)) {
			wrapper.rs = spy(wrapper.rs);
			when(wrapper.rs.next()).thenThrow(new SQLException("cursor failed"));
			assertTrue(assertThrows(IllegalArgumentException.class, wrapper::hasNext).getMessage()
					.contains("cursor failed"));
			verify(db.connection, never()).close();
		}
	}

	/**
	 * A reset runs the query of the engine again and reads the row a second time.
	 */
	@Test
	void resetRunsTheQueryAgain() throws Exception {
		try (var db = new JdbcTestDatabase(); var wrapper = new RawRDBMSSelectWrapper()) {
			when(db.engine.execQuery("SELECT 7 AS VALUE_COLUMN")).thenAnswer(call -> {
				Statement statement = db.connection.createStatement();
				return Map.of(IRDBMSEngine.STATEMENT_OBJECT, statement, IRDBMSEngine.ENGINE_CONNECTION_OBJECT,
						db.connection, IRDBMSEngine.RESULTSET_OBJECT,
						statement.executeQuery("SELECT 7 AS VALUE_COLUMN"));
			});
			wrapper.setEngine(db.engine);
			wrapper.setQuery("SELECT 7 AS VALUE_COLUMN");
			wrapper.execute();
			assertEquals(7, wrapper.next().getValues()[0]);
			wrapper.reset();
			assertEquals(7, wrapper.next().getValues()[0]);
		}
	}

	/**
	 * A reset starts at the first row again, both before the first row is taken and
	 * after the last row, and every statement is closed in the end.
	 */
	@Test
	void resetDropsTheRowReadAheadAndRunsAgainAfterTheLastRow() throws Exception {
		String sql = "SELECT ID FROM ITEMS ORDER BY ID";
		try (var db = new JdbcTestDatabase(); var wrapper = new RawRDBMSSelectWrapper()) {
			db.execute("CREATE TABLE ITEMS (ID INT)", "INSERT INTO ITEMS VALUES (1),(2)");
			List<Statement> statements = runOnEngineConnection(db, sql);
			wrapper.setEngine(db.engine);
			wrapper.setQuery(sql);
			wrapper.execute();
			// hasNext reads the first row ahead
			assertTrue(wrapper.hasNext());
			wrapper.reset();
			assertEquals(List.of(1, 2), values(wrapper));
			wrapper.reset();
			assertEquals(List.of(1, 2), values(wrapper));
			wrapper.reset();
			assertEquals(1, wrapper.next().getValues()[0]);
			wrapper.close();
			wrapper.close();

			assertFalse(wrapper.hasNext());
			// the first run and three resets
			verify(db.engine, times(4)).execQuery(sql);
			assertEquals(4, statements.size());
			for (Statement statement : statements) {
				assertTrue(statement.isClosed());
			}
			// the engine's shared connection stays open for the engine
			verify(db.connection, never()).close();
		}
	}

	/**
	 * A connection that is closed after execution stays open over a reset, and is
	 * closed once with the wrapper.
	 */
	@Test
	void resetKeepsAConnectionToCloseAfterExecutionOpenUntilClose() throws Exception {
		String sql = "SELECT 7 AS VALUE_COLUMN";
		try (var db = new JdbcTestDatabase(); var wrapper = new RawRDBMSSelectWrapper()) {
			runOnEngineConnection(db, sql);
			wrapper.setEngine(db.engine);
			wrapper.setQuery(sql);
			wrapper.setCloseConenctionAfterExecution(true);
			wrapper.execute();
			assertTrue(wrapper.hasNext());
			wrapper.reset();
			verify(db.connection, never()).close();
			assertEquals(7, wrapper.next().getValues()[0]);
			wrapper.close();
			wrapper.close();
			verify(db.connection, times(1)).close();
		}
	}

	/**
	 * With a pool, every run takes one connection, and each one is given back
	 * exactly once.
	 */
	@Test
	void pooledResetGivesEachConnectionBackOnce() throws Exception {
		String sql = "SELECT ID FROM ITEMS";
		try (var pool = new HikariDataSource()) {
			pool.setJdbcUrl("jdbc:h2:mem:raw_pool_" + UUID.randomUUID());
			pool.setMaximumPoolSize(2);
			try (var connection = pool.getConnection(); var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS(ID INT)");
				statement.execute("INSERT INTO ITEMS VALUES (1)");
			}
			IRDBMSEngine engine = mock(IRDBMSEngine.class);
			List<Connection> leases = new ArrayList<>();
			// a pooled engine hands back its lease as the engine connection, with its pool
			when(engine.execQuery(sql)).thenAnswer(call -> {
				Connection lease = spy(pool.getConnection());
				leases.add(lease);
				return engineResult(lease, sql, new ArrayList<>(), pool);
			});
			try (var wrapper = new RawRDBMSSelectWrapper()) {
				wrapper.setEngine(engine);
				wrapper.setQuery(sql);
				wrapper.execute();
				assertTrue(wrapper.hasNext());
				wrapper.reset();
				// the reset gave the first connection back before it took another one
				assertEquals(1, pool.getHikariPoolMXBean().getActiveConnections());
				// reading past the last row gives the connection back
				assertEquals(List.of(1), values(wrapper));
				assertEquals(0, pool.getHikariPoolMXBean().getActiveConnections());
				wrapper.reset();
				assertEquals(1, wrapper.next().getValues()[0]);
			}
			// the first run and two resets
			assertEquals(3, leases.size());
			for (Connection lease : leases) {
				verify(lease).close();
			}
			assertEquals(0, pool.getHikariPoolMXBean().getActiveConnections());
		}
	}

	/**
	 * A reset runs the query again on the connection that the caller supplied,
	 * closes the statement of the run before it, and leaves the connection open.
	 */
	@Test
	void resetRunsTheQueryAgainOnTheSuppliedConnection() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ITEMS (ID INT)", "INSERT INTO ITEMS VALUES (1),(2)");
			try (var wrapper = RawRDBMSSelectWrapper.directExecutionViaConnection(db.connection,
					"SELECT ID FROM ITEMS ORDER BY ID", false)) {
				Statement first = wrapper.stmt;
				assertEquals(1, wrapper.next().getValues()[0]);
				assertTrue(wrapper.hasNext());
				wrapper.reset();
				assertTrue(first.isClosed());
				assertEquals(List.of(1, 2), values(wrapper));
				wrapper.reset();
				assertEquals(List.of(1, 2), values(wrapper));
				wrapper.reset();
				wrapper.close();
				wrapper.close();
				assertFalse(wrapper.hasNext());
			}
			verify(db.connection, never()).close();
			assertFalse(db.connection.isClosed());
		}
	}

	/**
	 * A reset that fails closes the wrapper and leaves it without rows, and another
	 * reset can run the query again.
	 */
	@Test
	void aFailedResetLeavesTheWrapperClosedUntilALaterResetRunsAgain() throws Exception {
		String sql = "SELECT 7 AS VALUE_COLUMN";
		SQLException failure = new SQLException("database went away");
		try (var db = new JdbcTestDatabase(); var wrapper = new RawRDBMSSelectWrapper()) {
			List<Statement> statements = new ArrayList<>();
			// the first run works, the first reset fails, and the second reset works
			when(db.engine.execQuery(sql)).thenAnswer(call -> engineResult(db.connection, sql, statements, null))
					.thenThrow(failure).thenAnswer(call -> engineResult(db.connection, sql, statements, null));
			wrapper.setEngine(db.engine);
			wrapper.setQuery(sql);
			wrapper.execute();
			assertTrue(wrapper.hasNext());

			assertSame(failure, assertThrows(SQLException.class, wrapper::reset));
			assertTrue(statements.get(0).isClosed());
			assertFalse(wrapper.hasNext());
			assertThrows(NoSuchElementException.class, wrapper::next);
			wrapper.close();

			wrapper.reset();
			assertEquals(7, wrapper.next().getValues()[0]);
			verify(db.connection, never()).close();
		}
	}

	/**
	 * A failed reset on a supplied connection leaves the connection open, even when
	 * the wrapper was told to close it if the first run fails.
	 */
	@Test
	void aFailedResetOnTheSuppliedConnectionLeavesItOpen() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			try (var wrapper = RawRDBMSSelectWrapper.directExecutionViaConnection(db.connection, "SELECT 1", true)) {
				Statement first = wrapper.stmt;
				SQLException failure = new SQLException("connection lost");
				doThrow(failure).when(db.connection).createStatement();

				assertSame(failure, assertThrows(SQLException.class, wrapper::reset));
				assertTrue(first.isClosed());
				assertFalse(wrapper.hasNext());
			}
			verify(db.connection, never()).close();
		}
	}

	/**
	 * A wrapper on a result set or on a prepared statement of the caller has no
	 * query to run again, so it refuses a reset and can still be read.
	 */
	@Test
	void aWrapperOverAResultSetOrACallersPreparedStatementHasNoQueryToRunAgain() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			PreparedStatement prepared = db.connection.prepareStatement("SELECT CAST(? AS INT)");
			prepared.setInt(1, 5);
			try (var wrapper = RawRDBMSSelectWrapper.directExecutionPreparedStatement(db.engine, db.connection,
					prepared, "SELECT CAST(? AS INT)", false)) {
				assertThrows(UnsupportedOperationException.class, wrapper::reset);
				// the wrapper is left as it was
				assertEquals(5, wrapper.next().getValues()[0]);
			}
			try (Statement statement = db.connection.createStatement();
					var wrapper = RawRDBMSSelectWrapper.wrapResultSet(statement.executeQuery("SELECT 6"),
							ZoneOffset.UTC)) {
				assertThrows(UnsupportedOperationException.class, wrapper::reset);
				assertEquals(6, wrapper.next().getValues()[0]);
			}
		}
	}

	/**
	 * An Impala wrapper runs its query again after a reset.
	 */
	@Test
	void anImpalaWrapperResetsLikeAnyEngineQuery() throws Exception {
		String sql = "SELECT 7 AS VALUE_COLUMN";
		try (var db = new JdbcTestDatabase(); var wrapper = new RawImpalaSelectWrapper()) {
			runOnEngineConnection(db, sql);
			wrapper.setEngine(db.engine);
			wrapper.setQuery(sql);
			wrapper.execute();
			assertEquals(7, wrapper.next().getValues()[0]);
			assertFalse(wrapper.hasNext());
			wrapper.reset();
			assertEquals(7, wrapper.next().getValues()[0]);
		}
	}

	/**
	 * The name of a function in a header has the case that the query uses, although
	 * Impala returns it in lower case.
	 */
	@Test
	void anImpalaFunctionKeepsTheCaseOfTheQuery() throws Exception {
		// this alias stands for the lower case name that Impala gives the column
		String sql = "SELECT 7 AS \"count(id)\"";
		QueryFunctionSelector count = new QueryFunctionSelector();
		count.setFunction("Count");
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(count);
		try (var db = new JdbcTestDatabase(); var wrapper = new RawImpalaSelectWrapper(qs)) {
			runOnEngineConnection(db, sql);
			wrapper.setEngine(db.engine);
			wrapper.setQuery(sql);
			wrapper.execute();
			assertArrayEquals(new String[] { "Count(id)" }, wrapper.getHeaders());
			assertArrayEquals(new SemossDataType[] { SemossDataType.INT }, wrapper.getTypes());
		}
	}

	/**
	 * Answers the execQuery of the engine as an engine without a pool does: with a
	 * new statement on its shared connection each time.
	 *
	 * @param db  the database with the engine and its connection
	 * @param sql the query to answer
	 * @return the statements made, in order, so a test can check that they were
	 *         closed
	 * @throws Exception if the engine mock cannot be set up
	 */
	private static List<Statement> runOnEngineConnection(JdbcTestDatabase db, String sql) throws Exception {
		List<Statement> statements = new ArrayList<>();
		when(db.engine.execQuery(sql)).thenAnswer(call -> engineResult(db.connection, sql, statements, null));
		return statements;
	}

	/**
	 * Runs the SQL on a new statement and returns it the way the execQuery of an
	 * RDBMS engine does.
	 *
	 * @param connection the connection to run on
	 * @param sql        the query
	 * @param statements the list that the new statement is added to
	 * @param pool       the pool that the connection came from, or null when there
	 *                   is none
	 * @return the statement, connection and result set under the keys of an engine,
	 *         with the pool when there is one
	 * @throws SQLException if the query fails
	 */
	private static Map<String, Object> engineResult(Connection connection, String sql, List<Statement> statements,
			HikariDataSource pool) throws SQLException {
		Statement statement = connection.createStatement();
		statements.add(statement);
		Map<String, Object> result = new HashMap<>();
		result.put(IRDBMSEngine.STATEMENT_OBJECT, statement);
		result.put(IRDBMSEngine.ENGINE_CONNECTION_OBJECT, connection);
		result.put(IRDBMSEngine.RESULTSET_OBJECT, statement.executeQuery(sql));
		if (pool != null) {
			result.put(IRDBMSEngine.DATASOURCE_POOLING_OBJECT, pool);
		}
		return result;
	}

	/**
	 * Reads the first column of every row that is left.
	 *
	 * @param wrapper the wrapper to read
	 * @return the values, in order
	 */
	private static List<Object> values(RawRDBMSSelectWrapper wrapper) {
		List<Object> values = new ArrayList<>();
		while (wrapper.hasNext()) {
			values.add(wrapper.next().getValues()[0]);
		}
		return values;
	}
}
