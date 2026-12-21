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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import prerna.engine.api.IRDBMSEngine;

class QueryExecutionJdbcUnitTests {

	private IRDBMSEngine engine(Connection connection, boolean pooling) throws Exception {
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.isConnectionPooling()).thenReturn(pooling);
		return engine;
	}

	@ParameterizedTest
	@CsvSource({ "true,true,true", "true,false,true", "false,true,true", "false,false,true", "true,true,false",
			"true,false,false", "false,true,false", "false,false,false" })
	void ownsSuccessfulTransaction(boolean pooling, boolean autoCommit, boolean write) throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(autoCommit);
		IRDBMSEngine engine = engine(connection, pooling);
		QueryExecutionUtility.JdbcWork<String> work = c -> {
			assertSame(connection, c);
			return "result";
		};
		assertEquals("result",
				write ? QueryExecutionUtility.write(engine, work) : QueryExecutionUtility.read(engine, work));
		verify(engine).getConnection();
		verify(connection, times(write ? 1 : 0)).commit();
		verify(connection, times(!write && !autoCommit ? 1 : 0)).rollback();
		verify(connection, times(write && autoCommit ? 1 : 0)).setAutoCommit(false);
		verify(connection, times(write && autoCommit ? 1 : 0)).setAutoCommit(true);
		verify(connection, times(pooling ? 1 : 0)).close();
	}

	@ParameterizedTest
	@CsvSource({ "true,true", "true,false", "false,true", "false,false" })
	void rollsBackExceptionsAndErrors(boolean pooling, boolean autoCommit) throws Exception {
		for (Throwable original : List.of(new SQLException("work"), new AssertionError("work"))) {
			Connection connection = mock(Connection.class);
			when(connection.getAutoCommit()).thenReturn(autoCommit);
			IRDBMSEngine engine = engine(connection, pooling);
			Throwable actual = assertThrows(original.getClass(), () -> QueryExecutionUtility.write(engine, c -> {
				if (original instanceof Error) {
					throw (Error) original;
				}
				throw (Exception) original;
			}));
			assertSame(original, actual);
			verify(connection).rollback();
			verify(connection, never()).commit();
			verify(connection, times(autoCommit ? 1 : 0)).setAutoCommit(true);
			verify(connection, times(pooling ? 1 : 0)).close();
		}
	}

	@Test
	void neverRestoresAutoCommitAfterRollbackFailureAndKeepsOriginalError() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException rollback = new SQLException("rollback");
		SQLException close = new SQLException("close");
		doThrow(rollback).when(connection).rollback();
		doThrow(close).when(connection).close();
		AssertionError original = new AssertionError("work");
		IRDBMSEngine engine = engine(connection, true);
		assertSame(original, assertThrows(AssertionError.class, () -> QueryExecutionUtility.write(engine, c -> {
			throw original;
		})));
		assertArrayEquals(new Throwable[] { rollback, close }, original.getSuppressed());
		verify(connection, never()).setAutoCommit(true);
		verify(connection).close();
	}

	@Test
	void commitFailureRollsBackBeforeRestoration() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException commit = new SQLException("commit");
		doThrow(commit).when(connection).commit();
		assertSame(commit,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, true), c -> 1)));
		var order = inOrder(connection);
		order.verify(connection).setAutoCommit(false);
		order.verify(connection).commit();
		order.verify(connection).rollback();
		order.verify(connection).setAutoCommit(true);
		order.verify(connection).close();
	}

	@Test
	void unknownInitialStateIsNeverGuessed() throws Exception {
		Connection connection = mock(Connection.class);
		SQLException original = new SQLException("getAutoCommit");
		when(connection.getAutoCommit()).thenThrow(original);
		assertSame(original,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, true), c -> {
					fail("must not run");
					return null;
				})));
		verify(connection, never()).setAutoCommit(anyBoolean());
		verify(connection, never()).rollback();
		verify(connection).close();
	}

	@Test
	void failedDisableAttemptsRollbackAndPreservesFailure() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException original = new SQLException("disable");
		doThrow(original).when(connection).setAutoCommit(false);
		assertSame(original,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, true), c -> {
					fail("must not run");
					return null;
				})));
		var order = inOrder(connection);
		order.verify(connection).rollback();
		order.verify(connection).setAutoCommit(true);
		order.verify(connection).close();
	}

	@Test
	void restorationFailureDoesNotUndoSuccessfulCommit() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException restore = new SQLException("restore");
		doThrow(restore).when(connection).setAutoCommit(true);
		assertSame(restore,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, true), c -> 1)));
		verify(connection).commit();
		verify(connection, never()).rollback();
		verify(connection).close();
	}

	@Test
	void restorationFailureIsSuppressedOnWorkFailure() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException restore = new SQLException("restore");
		doThrow(restore).when(connection).setAutoCommit(true);
		SQLException original = new SQLException("work");
		assertSame(original,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, false), c -> {
					throw original;
				})));
		assertArrayEquals(new Throwable[] { restore }, original.getSuppressed());
		verify(connection, never()).close();
	}

	@Test
	void releaseFailureAfterSuccessIsReported() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException close = new SQLException("close");
		doThrow(close).when(connection).close();
		assertSame(close,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, true), c -> 1)));
		verify(connection).commit();
		verify(connection, never()).rollback();
	}

	@ParameterizedTest
	@CsvSource({ "true", "false" })
	void readFailureOnlyRollsBackManualTransactions(boolean autoCommit) throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(autoCommit);
		assertThrows(SQLException.class, () -> QueryExecutionUtility.read(engine(connection, true), c -> {
			throw new SQLException("read");
		}));
		verify(connection, times(autoCommit ? 0 : 1)).rollback();
		verify(connection, never()).setAutoCommit(anyBoolean());
		verify(connection).close();
	}

	@ParameterizedTest
	@CsvSource({ "true", "false" })
	void h2WritesAreAtomicAndReusable(boolean autoCommit) throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:atomic_" + UUID.randomUUID())) {
			try (var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY)");
			}
			connection.setAutoCommit(autoCommit);
			IRDBMSEngine engine = engine(connection, false);
			QueryExecutionUtility.write(engine, c -> {
				insert(c, 1);
				return null;
			});
			assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine, c -> {
				insert(c, 2);
				insert(c, 1);
				return null;
			}));
			QueryExecutionUtility.write(engine, c -> {
				insert(c, 3);
				insert(c, 4);
				return null;
			});
			List<Integer> ids = QueryExecutionUtility.read(engine, c -> {
				List<Integer> values = new ArrayList<>();
				try (var statement = c.prepareStatement("SELECT ID FROM ITEMS ORDER BY ID");
						var rs = statement.executeQuery()) {
					while (rs.next()) {
						values.add(rs.getInt(1));
					}
				}
				return values;
			});
			assertEquals(List.of(1, 3, 4), ids);
			assertEquals(autoCommit, connection.getAutoCommit());
			assertFalse(connection.isClosed());
		}
	}

	private void insert(Connection connection, int id) throws SQLException {
		try (var statement = connection.prepareStatement("INSERT INTO ITEMS VALUES (?)")) {
			statement.setInt(1, id);
			statement.executeUpdate();
		}
	}

	private boolean exists(Connection connection, int id) throws SQLException {
		try (var statement = connection.prepareStatement("SELECT 1 FROM ITEMS WHERE ID = ?")) {
			statement.setInt(1, id);
			try (var rs = statement.executeQuery()) {
				return rs.next();
			}
		}
	}

	/**
	 * A stage whose description is made from its name, such as "Running the first
	 * stage".
	 */
	private static QueryExecutionUtility.JdbcStage stage(String name, QueryExecutionUtility.JdbcStage.Work work) {
		return new QueryExecutionUtility.JdbcStage(name, "Running the " + name + " stage", work);
	}

	@Test
	void aStageNeedsANameADescriptionAndWork() {
		QueryExecutionUtility.JdbcStage.Work work = c -> assertNotNull(c);
		assertThrows(IllegalArgumentException.class, () -> new QueryExecutionUtility.JdbcStage(" ", "Running", work));
		assertThrows(IllegalArgumentException.class, () -> new QueryExecutionUtility.JdbcStage("first", null, work));
		assertThrows(NullPointerException.class, () -> new QueryExecutionUtility.JdbcStage("first", "Running", null));
		QueryExecutionUtility.JdbcStage stage = new QueryExecutionUtility.JdbcStage(" first ",
				" Running the first stage ", work);
		assertEquals("first", stage.name());
		assertEquals("Running the first stage", stage.description());
	}

	@ParameterizedTest
	@CsvSource({ "true,true", "true,false", "false,true", "false,false" })
	void writeInStagesCommitsEachStageBeforeTheNextAndReleasesTheConnection(boolean pooling, boolean autoCommit)
			throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(autoCommit);
		IRDBMSEngine engine = engine(connection, pooling);
		List<String> ran = new ArrayList<>();
		QueryExecutionUtility.JdbcStage first = stage("first", c -> {
			assertSame(connection, c);
			verify(connection, never()).commit();
			ran.add("first");
		});
		QueryExecutionUtility.JdbcStage second = stage("second", c -> {
			assertSame(connection, c);
			// the first stage is saved before the second runs
			verify(connection).commit();
			ran.add("second");
		});
		QueryExecutionUtility.writeInStages(engine, first, second);
		assertEquals(List.of("first", "second"), ran);
		verify(engine).getConnection();
		verify(connection, times(2)).commit();
		verify(connection, never()).rollback();
		// a connection that auto commits has it off for the stages and back on after
		verify(connection, times(autoCommit ? 1 : 0)).setAutoCommit(false);
		verify(connection, times(autoCommit ? 1 : 0)).setAutoCommit(true);
		verify(connection, times(pooling ? 1 : 0)).close();
	}

	@Test
	void writeInStagesLogsEachStageAsItStarts() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(false);
		IRDBMSEngine engine = engine(connection, true);
		when(engine.getEngineId()).thenReturn("testdb");
		org.apache.logging.log4j.core.Logger logger = (org.apache.logging.log4j.core.Logger) LogManager
				.getLogger(QueryExecutionUtility.class);
		Level levelBefore = logger.getLevel();
		List<String> logged = new ArrayList<>();
		AbstractAppender capture = new AbstractAppender("stage-starts", null, null, true, Property.EMPTY_ARRAY) {
			@Override
			public void append(LogEvent event) {
				String message = event.getMessage().getFormattedMessage();
				if (message.startsWith("Starting stage ")) {
					logged.add(message);
				}
			}
		};
		capture.start();
		logger.addAppender(capture);
		logger.setLevel(Level.INFO);
		SQLException failure = new SQLException("stage");
		try {
			// a stage's start is logged before its work runs
			QueryExecutionUtility.JdbcStage first = stage("first", c -> assertEquals(1, logged.size()));
			QueryExecutionUtility.JdbcStage failing = stage("failing", c -> {
				throw failure;
			});
			QueryExecutionUtility.JdbcStage after = stage("after", c -> fail("no stage runs after a failed one"));
			assertSame(failure, assertThrows(SQLException.class,
					() -> QueryExecutionUtility.writeInStages(engine, first, failing, after)));
		} finally {
			logger.removeAppender(capture);
			logger.setLevel(levelBefore);
		}
		assertEquals(List.of("Starting stage 1 of 3 (first) on testdb: Running the first stage",
				"Starting stage 2 of 3 (failing) on testdb: Running the failing stage"), logged);
	}

	@ParameterizedTest
	@CsvSource({ "true,true", "true,false", "false,true", "false,false" })
	void writeInStagesRollsBackAFailedStageAndRunsNoStageAfterIt(boolean pooling, boolean autoCommit) throws Exception {
		for (Throwable original : List.of(new SQLException("stage"), new AssertionError("stage"))) {
			Connection connection = mock(Connection.class);
			when(connection.getAutoCommit()).thenReturn(autoCommit);
			IRDBMSEngine engine = engine(connection, pooling);
			AtomicInteger stagesAfter = new AtomicInteger();
			QueryExecutionUtility.JdbcStage first = stage("first", c -> assertSame(connection, c));
			QueryExecutionUtility.JdbcStage failing = stage("failing", c -> {
				if (original instanceof Error) {
					throw (Error) original;
				}
				throw (Exception) original;
			});
			QueryExecutionUtility.JdbcStage after = stage("after", c -> stagesAfter.incrementAndGet());
			Throwable actual = assertThrows(original.getClass(),
					() -> QueryExecutionUtility.writeInStages(engine, first, failing, after));
			assertSame(original, actual);
			assertEquals(0, stagesAfter.get());
			// the first stage is committed, then the failed one rolled back, then auto
			// commit turned back on
			var order = inOrder(connection);
			order.verify(connection).commit();
			order.verify(connection).rollback();
			order.verify(connection, times(autoCommit ? 1 : 0)).setAutoCommit(true);
			verify(connection).commit();
			verify(connection).rollback();
			verify(connection, times(autoCommit ? 1 : 0)).setAutoCommit(false);
			verify(connection, times(pooling ? 1 : 0)).close();
		}
	}

	@Test
	void writeInStagesRollsBackAFailedCommitAndKeepsTheCommitFailure() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(false);
		SQLException commit = new SQLException("commit");
		SQLException rollback = new SQLException("rollback");
		SQLException close = new SQLException("close");
		doThrow(commit).when(connection).commit();
		doThrow(rollback).when(connection).rollback();
		doThrow(close).when(connection).close();
		IRDBMSEngine engine = engine(connection, true);
		AtomicInteger stagesAfter = new AtomicInteger();
		QueryExecutionUtility.JdbcStage first = stage("first", c -> assertSame(connection, c));
		QueryExecutionUtility.JdbcStage after = stage("after", c -> stagesAfter.incrementAndGet());
		assertSame(commit,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.writeInStages(engine, first, after)));
		assertEquals(0, stagesAfter.get());
		assertArrayEquals(new Throwable[] { rollback, close }, commit.getSuppressed());
		verify(connection).rollback();
		verify(connection).close();
	}

	@Test
	void writeInStagesLeavesAutoCommitOffWhenTheFailedStageCannotBeRolledBack() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException failure = new SQLException("stage");
		SQLException rollback = new SQLException("rollback");
		doThrow(rollback).when(connection).rollback();
		IRDBMSEngine engine = engine(connection, true);
		QueryExecutionUtility.JdbcStage failing = stage("failing", c -> {
			throw failure;
		});
		assertSame(failure,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.writeInStages(engine, failing)));
		assertArrayEquals(new Throwable[] { rollback }, failure.getSuppressed());
		verify(connection).setAutoCommit(false);
		verify(connection, never()).setAutoCommit(true);
		verify(connection).close();
	}

	@Test
	void writeInStagesRunsNoStageWhenTheAutoCommitModeCannotBeRead() throws Exception {
		Connection connection = mock(Connection.class);
		SQLException failure = new SQLException("getAutoCommit");
		when(connection.getAutoCommit()).thenThrow(failure);
		IRDBMSEngine engine = engine(connection, true);
		QueryExecutionUtility.JdbcStage first = stage("first", c -> fail("no stage runs"));
		assertSame(failure, assertThrows(SQLException.class, () -> QueryExecutionUtility.writeInStages(engine, first)));
		verify(connection, never()).rollback();
		verify(connection, never()).setAutoCommit(anyBoolean());
		verify(connection).close();
	}

	@Test
	void aStatementUndoneOnFailureLeavesTheStageToGoOn() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:undo_" + UUID.randomUUID())) {
			try (var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY)");
			}
			IRDBMSEngine engine = engine(connection, false);
			SQLException failure = new SQLException("statement");
			QueryExecutionUtility.JdbcStage stage = stage("stage", c -> {
				insert(c, 1);
				assertSame(failure,
						assertThrows(SQLException.class, () -> QueryExecutionUtility.runUndoingOnFailure(c, w -> {
							insert(w, 2);
							throw failure;
						})));
				insert(c, 3);
			});
			QueryExecutionUtility.writeInStages(engine, stage);
			// the failed work's insert is undone, and the stage's own are saved
			assertTrue(exists(connection, 1));
			assertFalse(exists(connection, 2));
			assertTrue(exists(connection, 3));
			assertTrue(connection.getAutoCommit());
		}
	}

	@Test
	void workUndoneOnFailureRunsAsItIsOnAConnectionThatAutoCommits() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException failure = new SQLException("statement");
		assertSame(failure,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.runUndoingOnFailure(connection, c -> {
					throw failure;
				})));
		verify(connection, never()).setSavepoint();
		verify(connection, never()).rollback(any(Savepoint.class));
	}

	@Test
	void writeInStagesRefusesANullStageBeforeTakingAConnection() throws Exception {
		Connection connection = mock(Connection.class);
		IRDBMSEngine engine = engine(connection, true);
		QueryExecutionUtility.JdbcStage first = stage("first", c -> assertSame(connection, c));
		assertThrows(NullPointerException.class, () -> QueryExecutionUtility.writeInStages(engine, first, null));
		verify(engine, never()).getConnection();
	}

	@ParameterizedTest
	@CsvSource({ "true", "false" })
	void writeInStagesKeepsTheCommittedStagesAndRollsBackTheFailedOne(boolean autoCommit) throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:stages_" + UUID.randomUUID())) {
			try (var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY)");
			}
			connection.setAutoCommit(autoCommit);
			IRDBMSEngine engine = engine(connection, false);
			SQLException failure = new SQLException("stage");
			QueryExecutionUtility.JdbcStage first = stage("first", c -> insert(c, 1));
			// a write of the stage's own, on the same non-pooled connection
			QueryExecutionUtility.JdbcStage second = stage("second", c -> QueryExecutionUtility.write(engine, w -> {
				insert(w, 2);
				return null;
			}));
			QueryExecutionUtility.JdbcStage failing = stage("failing", c -> {
				insert(c, 3);
				throw failure;
			});
			QueryExecutionUtility.JdbcStage after = stage("after", c -> insert(c, 4));
			assertSame(failure, assertThrows(SQLException.class,
					() -> QueryExecutionUtility.writeInStages(engine, first, second, failing, after)));
			List<Integer> ids = QueryExecutionUtility.read(engine, c -> {
				List<Integer> values = new ArrayList<>();
				try (var statement = c.prepareStatement("SELECT ID FROM ITEMS ORDER BY ID");
						var rs = statement.executeQuery()) {
					while (rs.next()) {
						values.add(rs.getInt(1));
					}
				}
				return values;
			});
			assertEquals(List.of(1, 2), ids);
			assertEquals(autoCommit, connection.getAutoCommit());
			assertFalse(connection.isClosed());
		}
	}

	@Test
	void serializesDifferentEngineProxiesSharingOneConnection() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		IRDBMSEngine first = engine(connection, false);
		IRDBMSEngine second = engine(connection, false);
		AtomicInteger active = new AtomicInteger();
		CountDownLatch started = new CountDownLatch(1);
		CountDownLatch release = new CountDownLatch(1);
		CountDownLatch secondAcquired = new CountDownLatch(1);
		when(second.getConnection()).thenAnswer(i -> {
			secondAcquired.countDown();
			return connection;
		});
		try (var executor = Executors.newFixedThreadPool(2)) {
			var a = executor.submit(() -> QueryExecutionUtility.write(first, c -> {
				assertEquals(1, active.incrementAndGet());
				started.countDown();
				assertTrue(release.await(5, TimeUnit.SECONDS));
				active.decrementAndGet();
				return 1;
			}));
			assertTrue(started.await(5, TimeUnit.SECONDS));
			var b = executor.submit(() -> QueryExecutionUtility.read(second, c -> {
				assertEquals(1, active.incrementAndGet());
				active.decrementAndGet();
				return 2;
			}));
			try {
				assertTrue(secondAcquired.await(5, TimeUnit.SECONDS));
				assertFalse(b.isDone());
			} finally {
				release.countDown();
			}
			assertEquals(1, a.get(5, TimeUnit.SECONDS));
			assertEquals(2, b.get(5, TimeUnit.SECONDS));
		}
	}

	@Test
	void readRollbackFailureIsReportedWithoutRetryOrRestoration() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(false);
		SQLException rollback = new SQLException("rollback");
		doThrow(rollback).when(connection).rollback();
		assertSame(rollback,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.read(engine(connection, true), c -> 1)));
		verify(connection).rollback();
		verify(connection, never()).setAutoCommit(anyBoolean());
		verify(connection).close();
	}

	@Test
	void commitAndRollbackFailureNeverEnablesAutoCommit() throws Exception {
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		SQLException commit = new SQLException("commit");
		SQLException rollback = new SQLException("rollback");
		doThrow(commit).when(connection).commit();
		doThrow(rollback).when(connection).rollback();
		assertSame(commit,
				assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine(connection, true), c -> 1)));
		assertArrayEquals(new Throwable[] { rollback }, commit.getSuppressed());
		verify(connection, never()).setAutoCommit(true);
		verify(connection).close();
	}

	@Test
	void connectionBasedQueryParticipatesInCallersTransaction() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:borrowed_" + UUID.randomUUID())) {
			try (var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY)");
			}
			connection.setAutoCommit(false);
			insert(connection, 1);
			var rows = QueryExecutionUtility.flushRsToMap(connection,
					new QueryExecutionUtility.ParameterizedQuery("SELECT ID FROM ITEMS WHERE ID=?", List.of(1), 1), 3);
			assertEquals(1, rows.size());
			assertEquals(1, ((Number) rows.get(0).get("ID")).intValue());
			assertFalse(connection.isClosed());
			assertFalse(connection.getAutoCommit());
			connection.rollback();
			assertTrue(QueryExecutionUtility
					.flushRsToMap(connection,
							new QueryExecutionUtility.ParameterizedQuery("SELECT ID FROM ITEMS", List.of(), 0), 0)
					.isEmpty());
		}
	}

	@Test
	void returnsRealHikariConnectionsAfterSuccessAndFailure() throws Exception {
		try (var pool = new com.zaxxer.hikari.HikariDataSource()) {
			pool.setJdbcUrl("jdbc:h2:mem:pool_" + UUID.randomUUID());
			pool.setMaximumPoolSize(1);
			try (Connection connection = pool.getConnection(); var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY)");
			}
			IRDBMSEngine engine = mock(IRDBMSEngine.class);
			when(engine.isConnectionPooling()).thenReturn(true);
			when(engine.getConnection()).thenAnswer(i -> pool.getConnection());
			QueryExecutionUtility.write(engine, c -> {
				insert(c, 1);
				return null;
			});
			assertEquals(0, pool.getHikariPoolMXBean().getActiveConnections());
			assertThrows(SQLException.class, () -> QueryExecutionUtility.write(engine, c -> {
				insert(c, 2);
				insert(c, 1);
				return null;
			}));
			assertEquals(0, pool.getHikariPoolMXBean().getActiveConnections());
			int count = QueryExecutionUtility.read(engine, c -> {
				try (var statement = c.prepareStatement("SELECT COUNT(*) FROM ITEMS");
						var rs = statement.executeQuery()) {
					rs.next();
					return rs.getInt(1);
				}
			});
			assertEquals(1, count);
			assertEquals(0, pool.getHikariPoolMXBean().getActiveConnections());
			assertFalse(pool.isClosed());
		}
	}

	@ParameterizedTest
	@CsvSource({ "23505,0,true", "23000,2601,true", "23000,2627,true", "23000,1062,true", "23000,1,true",
			"23000,0,false", "23000,547,false", "23502,0,false", "42S02,1062,false" })
	void aDuplicateKeyIsTheUniqueViolationStateOrAVendorDuplicateKeyCode(String state, int code, boolean duplicate) {
		assertEquals(duplicate, QueryExecutionUtility.isDuplicateKey(new SQLException("refused", state, code)));
	}

	@Test
	void aDuplicateKeyIsFoundInTheCausesAndTheNextExceptionsOfAFailure() {
		SQLException duplicate = new SQLException("duplicate", "23505");
		assertTrue(QueryExecutionUtility.isDuplicateKey(new RuntimeException(new Exception(duplicate))));
		// a failed batch reports the refused row as its next exception
		SQLException batch = new SQLException("batch failed", "HY000");
		batch.setNextException(duplicate);
		assertTrue(QueryExecutionUtility.isDuplicateKey(new Exception(batch)));
		assertFalse(QueryExecutionUtility.isDuplicateKey(new RuntimeException(new SQLException("null", "23502"))));
		assertFalse(QueryExecutionUtility.isDuplicateKey(null));
		// causes that point back at each other end the walk
		SQLException first = new SQLException("first", "HY000");
		SQLException second = new SQLException("second", "HY000");
		first.initCause(second);
		second.initCause(first);
		assertFalse(QueryExecutionUtility.isDuplicateKey(first));
	}

	@Test
	void anH2UniqueKeyRefusalIsADuplicateKeyAndANullRefusalIsNot() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:duplicate_" + UUID.randomUUID());
				var statement = connection.createStatement()) {
			statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY, NAME VARCHAR NOT NULL)");
			statement.execute("INSERT INTO ITEMS VALUES (1, 'one')");
			assertTrue(QueryExecutionUtility.isDuplicateKey(assertThrows(SQLException.class,
					() -> statement.execute("INSERT INTO ITEMS VALUES (1, 'again')"))));
			assertFalse(QueryExecutionUtility.isDuplicateKey(
					assertThrows(SQLException.class, () -> statement.execute("INSERT INTO ITEMS VALUES (2, NULL)"))));
		}
	}

	@Test
	void aWriteAUniqueKeyRefusesRunsOnceMoreAndFindsTheRowAnotherWriterSaved() throws Exception {
		String url = "jdbc:h2:mem:retry_" + UUID.randomUUID();
		try (Connection connection = DriverManager.getConnection(url);
				Connection other = DriverManager.getConnection(url)) {
			try (var statement = connection.createStatement()) {
				statement.execute("CREATE TABLE ITEMS (ID INT PRIMARY KEY)");
			}
			IRDBMSEngine engine = engine(connection, false);
			AtomicInteger runs = new AtomicInteger();
			boolean inserted = QueryExecutionUtility.writeRetryingOnDuplicateKey(engine, c -> {
				runs.incrementAndGet();
				if (exists(c, 1)) {
					return false;
				}
				// the other writer saves the row between this run's read and its insert
				if (runs.get() == 1) {
					insert(other, 1);
				}
				insert(c, 1);
				return true;
			});
			assertFalse(inserted);
			assertEquals(2, runs.get());
			int count = QueryExecutionUtility.read(engine, c -> {
				try (var statement = c.prepareStatement("SELECT COUNT(*) FROM ITEMS");
						var rs = statement.executeQuery()) {
					rs.next();
					return rs.getInt(1);
				}
			});
			assertEquals(1, count);
			assertTrue(connection.getAutoCommit());
		}
	}

	@Test
	void aWriteRefusedForAnotherReasonOrRefusedTwiceIsThrown() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:refused_" + UUID.randomUUID())) {
			IRDBMSEngine engine = engine(connection, false);
			AtomicInteger runs = new AtomicInteger();
			SQLException notNull = new SQLException("null", "23502");
			assertSame(notNull, assertThrows(SQLException.class,
					() -> QueryExecutionUtility.writeRetryingOnDuplicateKey(engine, c -> {
						runs.incrementAndGet();
						throw notNull;
					})));
			assertEquals(1, runs.get());

			runs.set(0);
			List<SQLException> refusals = new ArrayList<>();
			SQLException thrown = assertThrows(SQLException.class,
					() -> QueryExecutionUtility.writeRetryingOnDuplicateKey(engine, c -> {
						runs.incrementAndGet();
						SQLException refusal = new SQLException("duplicate", "23505");
						refusals.add(refusal);
						throw refusal;
					}));
			assertEquals(2, runs.get());
			assertSame(refusals.get(1), thrown);
		}
	}

}
