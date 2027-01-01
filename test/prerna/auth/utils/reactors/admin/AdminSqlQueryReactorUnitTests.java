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
package prerna.auth.utils.reactors.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.SqlTransactionException;
import prerna.engine.api.SqlTransactionResult;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.util.Utility;

/**
 * An admin runs SQL on any database, one statement or a script of several.
 */
class AdminSqlQueryReactorUnitTests {

	private AdminSqlQueryReactor reactor;
	private Insight insight;
	private User user;
	private NounStore ns;

	@BeforeEach
	void setup() {
		reactor = new AdminSqlQueryReactor();
		insight = mock(Insight.class);
		user = mock(User.class);
		ns = mock(NounStore.class);
		reactor.setInsight(insight);
		reactor.setNounStore(ns);
		when(insight.getUser()).thenReturn(user);
	}

	@Test
	void itTakesAQueryADatabaseATransactionFlagAndATimeout() {
		assertEquals(6, reactor.keysToGet.length);
		assertEquals(ReactorKeysEnum.QUERY_KEY.getKey(), reactor.keysToGet[0]);
		assertEquals(ReactorKeysEnum.DATABASE.getKey(), reactor.keysToGet[1]);
		assertEquals(ReactorKeysEnum.TRANSACTION.getKey(), reactor.keysToGet[4]);
		assertEquals(ReactorKeysEnum.TIMEOUT.getKey(), reactor.keysToGet[5]);
	}

	@Test
	void aPersonWhoIsNotAnAdminIsRefused() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(null);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("User must be an admin to perform this function", e.getMessage());
		}
	}

	@Test
	void anEmptyQueryIsRefused() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("")).thenReturn("");

			assertThrows(SemossPixelException.class, reactor::execute);
		}
	}

	@Test
	void aMissingDatabaseIdIsRefused() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT 1");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT 1")).thenReturn("SELECT 1");

			assertThrows(IllegalArgumentException.class, reactor::execute);
		}
	}

	@Test
	void aSelectReturnsADataSet() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT * FROM users")).thenReturn("SELECT * FROM users");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
		}
	}

	@Test
	void showTablesReturnsADataSet() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SHOW TABLES");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SHOW TABLES")).thenReturn("SHOW TABLES");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
		}
	}

	@Test
	void aDatabaseThatDoesNotExistIsRefused() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT 1");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "bad_db");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT 1")).thenReturn("SELECT 1");
			util.when(() -> Utility.getDatabase("bad_db")).thenReturn(null);

			assertThrows(SemossPixelException.class, reactor::execute);
		}
	}

	@Test
	void theReactorHasADescription() {
		assertNotNull(reactor.getReactorDefinition().getDescription());
	}

	@Test
	void anInsertReturnsABoolean() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "INSERT INTO users VALUES(1, 'test')");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");

		when(user.getLogins()).thenReturn(Arrays.asList(AuthProvider.NATIVE));
		AccessToken token = mock(AccessToken.class);
		when(user.getAccessToken(AuthProvider.NATIVE)).thenReturn(token);
		when(token.getId()).thenReturn("test-user-id");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("INSERT INTO users VALUES(1, 'test')"))
					.thenReturn("INSERT INTO users VALUES(1, 'test')");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);
			when(engine.getDatabaseType()).thenReturn(IDatabaseEngine.DATABASE_TYPE.RDBMS);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.BOOLEAN, result.getNounType());
		}
	}

	@Test
	void theLimitSetsHowManyRowsAreCollected() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.LIMIT.getKey(), "100");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT * FROM users")).thenReturn("SELECT * FROM users");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
			assertEquals(100, ((BasicIteratorTask) result.getValue()).getNumCollect());
		}
	}

	@Test
	void aLimitThatIsNotANumberFallsBackToFiveHundredRows() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.LIMIT.getKey(), "not_a_number");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT * FROM users")).thenReturn("SELECT * FROM users");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
			assertEquals(500, ((BasicIteratorTask) result.getValue()).getNumCollect());
		}
	}

	@Test
	void aLimitBelowMinusOneFallsBackToFiveHundredRows() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.LIMIT.getKey(), "-5");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT * FROM users")).thenReturn("SELECT * FROM users");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
			assertEquals(500, ((BasicIteratorTask) result.getValue()).getNumCollect());
		}
	}

	@Test
	void aLimitOfMinusOneCollectsEveryRow() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.LIMIT.getKey(), "-1");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT * FROM users")).thenReturn("SELECT * FROM users");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
			assertEquals(-1, ((BasicIteratorTask) result.getValue()).getNumCollect());
		}
	}

	@Test
	void aLimitOverOneMillionIsLoweredToOneMillion() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.LIMIT.getKey(), "2000000");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);
			util.when(() -> Utility.decodeURIComponent("SELECT * FROM users")).thenReturn("SELECT * FROM users");

			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
			assertEquals(1_000_000, ((BasicIteratorTask) result.getValue()).getNumCollect());
		}
	}

	@Test
	void oneStatementEndingInASemicolonReturnsADataSet() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			util.when(() -> Utility.getDatabase("db123")).thenReturn(mock(IDatabaseEngine.class));

			NounMetadata result = reactor.execute();

			assertEquals(PixelDataType.FORMATTED_DATA_SET, result.getNounType());
		}
	}

	@Test
	void aScriptOfReadsReturnsTheRowsOfEachStatement() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT * FROM users;\nSELECT * FROM groups;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		Map<String, Object> rows = Map.of("headers", List.of("ID"), "values", List.of(List.of(1)));

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class);
				MockedConstruction<BasicIteratorTask> tasks = mockConstruction(BasicIteratorTask.class,
						(task, context) -> when(task.collect(false)).thenReturn(Map.of("data", rows)))) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			util.when(() -> Utility.getDatabase("db123")).thenReturn(mock(IDatabaseEngine.class));

			List<Map<?, ?>> entries = entries(reactor.execute());

			assertEquals(2, entries.size());
			assertEntry(entries.get(0), 1, "SELECT * FROM users;", "READ", "SUCCESS", "TABLE");
			assertEquals(rows, entries.get(0).get("output"));
			assertEntry(entries.get(1), 2, "SELECT * FROM groups;", "READ", "SUCCESS", "TABLE");
			assertEquals(rows, entries.get(1).get("output"));
			assertEquals(2, tasks.constructed().size());
			for (BasicIteratorTask task : tasks.constructed()) {
				verify(task).close();
			}
		}
	}

	@Test
	void aScriptRunsItsStatementsInOrderAndDropsTheSemicolon() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(),
				"INSERT INTO users VALUES(1, 'a;b');\nSELECT * FROM users;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		signInForAudit();

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class);
				MockedConstruction<BasicIteratorTask> tasks = mockConstruction(BasicIteratorTask.class,
						(task, context) -> when(task.collect(false)).thenReturn(Map.of("data", Map.of())))) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			when(engine.getDatabaseType()).thenReturn(IDatabaseEngine.DATABASE_TYPE.RDBMS);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			List<Map<?, ?>> entries = entries(reactor.execute());

			assertEquals(2, entries.size());
			assertEntry(entries.get(0), 1, "INSERT INTO users VALUES(1, 'a;b');", "WRITE", "SUCCESS", "MESSAGE");
			assertEntry(entries.get(1), 2, "SELECT * FROM users;", "READ", "SUCCESS", "TABLE");
			BasicIteratorTask read = tasks.constructed().get(0);
			InOrder order = inOrder(engine, read);
			order.verify(engine).insertData("INSERT INTO users VALUES(1, 'a;b')");
			order.verify(read).collect(false);
		}
	}

	@Test
	void aFailedStatementStopsTheScriptAndSkipsTheRest() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(),
				"DELETE FROM users; SELECT * FROM users; SELECT * FROM groups;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		signInForAudit();

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class);
				MockedConstruction<BasicIteratorTask> tasks = mockConstruction(BasicIteratorTask.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			when(engine.getDatabaseType()).thenReturn(IDatabaseEngine.DATABASE_TYPE.RDBMS);
			doThrow(new IllegalStateException("relation users does not exist")).when(engine)
					.insertData("DELETE FROM users");
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			List<Map<?, ?>> entries = entries(reactor.execute());

			assertEquals(3, entries.size());
			assertEntry(entries.get(0), 1, "DELETE FROM users;", "WRITE", "ERROR", "ERROR");
			assertTrue(String.valueOf(entries.get(0).get("message")).contains("relation users does not exist"));
			assertEntry(entries.get(1), 2, "SELECT * FROM users;", "READ", "SKIPPED", "SKIPPED");
			assertEntry(entries.get(2), 3, "SELECT * FROM groups;", "READ", "SKIPPED", "SKIPPED");
			assertTrue(tasks.constructed().isEmpty());
		}
	}

	@Test
	void aScriptOnADatabaseThatDoesNotExistRunsNoStatement() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT 1; SELECT 2;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "bad_db");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class);
				MockedConstruction<BasicIteratorTask> tasks = mockConstruction(BasicIteratorTask.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			util.when(() -> Utility.getDatabase("bad_db")).thenReturn(null);

			assertThrows(SemossPixelException.class, reactor::execute);
			assertTrue(tasks.constructed().isEmpty());
		}
	}

	@Test
	void textTheSplitterCannotSplitRunsAsOneStatement() throws Exception {
		String function = "CREATE FUNCTION one() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1; END";
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), function);
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		signInForAudit();

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			IDatabaseEngine engine = mock(IDatabaseEngine.class);
			when(engine.getDatabaseType()).thenReturn(IDatabaseEngine.DATABASE_TYPE.RDBMS);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertEquals(PixelDataType.BOOLEAN, result.getNounType());
			verify(engine).insertData(function);
		}
	}

	@Test
	void aTimeoutWithoutATransactionIsRefused() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT 1");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TIMEOUT.getKey(), "30");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));

			SemossPixelException e = assertThrows(SemossPixelException.class, reactor::execute);
			assertEquals("The timeout is only used with transaction=true", e.getMessage());
		}
	}

	@Test
	void aScriptInOneTransactionReportsTheCommitAndEachStatement() throws Exception {
		List<String> statements = List.of("INSERT INTO users VALUES(1, 'a');", "SELECT * FROM users;");
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), String.join("\n", statements));
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TRANSACTION.getKey(), "true");
		reactor.keyValue.put(ReactorKeysEnum.TIMEOUT.getKey(), "30");
		signInForAudit();
		List<Object[]> rows = new ArrayList<>();
		rows.add(new Object[] { 1 });
		SqlTransactionResult outcome = new SqlTransactionResult(2);
		outcome.succeeded(0, false, 1, 4);
		outcome.succeeded(1, true, null, 2);
		outcome.keptRows(1, List.of("ID"), rows, false);
		outcome.committed();

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			IRDBMSEngine engine = mock(IRDBMSEngine.class);
			when(engine.executeInTransaction(statements, 30, 500)).thenReturn(outcome);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			assertEquals(PixelDataType.MAP, result.getNounType());
			Map<?, ?> output = (Map<?, ?>) result.getValue();
			assertEquals("COMMITTED", output.get("outcome"));
			List<Map<?, ?>> entries = maps(output.get("statements"));
			assertEquals(2, entries.size());
			assertEntry(entries.get(0), 1, "INSERT INTO users VALUES(1, 'a');", "WRITE", "SUCCESS", "MESSAGE");
			assertEquals(1, entries.get(0).get("updateCount"));
			assertEntry(entries.get(1), 2, "SELECT * FROM users;", "READ", "SUCCESS", "TABLE");
			assertEquals(false, entries.get(1).get("hasMoreRows"));
			verify(engine).executeInTransaction(statements, 30, 500);
		}
	}

	@Test
	void aTransactionThatRolledBackReportsTheRollbackAndEachStatement() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "UPDATE users SET name = 'a'; DELETE FROM missing;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TRANSACTION.getKey(), "true");
		signInForAudit();
		SqlTransactionResult outcome = new SqlTransactionResult(2);
		outcome.succeeded(0, false, 3, 2);
		outcome.failed(1, "42P01", "relation missing does not exist", 1);
		outcome.rolledBack(null);

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			IRDBMSEngine engine = mock(IRDBMSEngine.class);
			when(engine.executeInTransaction(anyList(), eq(0), eq(500)))
					.thenThrow(new SqlTransactionException(outcome, null));
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			NounMetadata result = reactor.execute();

			Map<?, ?> output = (Map<?, ?>) result.getValue();
			assertEquals("ROLLED_BACK", output.get("outcome"));
			assertTrue(String.valueOf(output.get("message")).contains("rolled back"));
			List<Map<?, ?>> entries = maps(output.get("statements"));
			assertEntry(entries.get(0), 1, "UPDATE users SET name = 'a';", "WRITE", "ROLLED_BACK", "MESSAGE");
			assertEquals(3, entries.get(0).get("updateCount"));
			assertEntry(entries.get(1), 2, "DELETE FROM missing;", "WRITE", "ERROR", "ERROR");
			assertEquals("42P01", entries.get(1).get("sqlState"));
		}
	}

	@Test
	void aTransactionRefusesAStatementThatControlsTheTransaction() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "BEGIN; DELETE FROM users; COMMIT;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TRANSACTION.getKey(), "true");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			IRDBMSEngine engine = mock(IRDBMSEngine.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(engine);

			SemossPixelException e = assertThrows(SemossPixelException.class, reactor::execute);
			assertTrue(e.getMessage().startsWith("Statement 1 cannot run in one transaction"), e.getMessage());
			verify(engine, never()).executeInTransaction(anyList(), anyInt(), anyInt());
		}
	}

	@Test
	void aTransactionOnADatabaseWithoutSqlIsRefused() {
		reactor.keyValue.put(ReactorKeysEnum.QUERY_KEY.getKey(), "SELECT 1; SELECT 2;");
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TRANSACTION.getKey(), "true");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			util.when(() -> Utility.getDatabase("db123")).thenReturn(mock(IDatabaseEngine.class));

			SemossPixelException e = assertThrows(SemossPixelException.class, reactor::execute);
			assertEquals("The database is not a RDBMS engine that accepts SQL", e.getMessage());
		}
	}

	/**
	 * Gives the user the login the admin write audit records.
	 */
	private void signInForAudit() {
		when(user.getLogins()).thenReturn(Arrays.asList(AuthProvider.NATIVE));
		AccessToken token = mock(AccessToken.class);
		when(user.getAccessToken(AuthProvider.NATIVE)).thenReturn(token);
		when(token.getId()).thenReturn("test-user-id");
	}

	/**
	 * Reads a script's result: a vector holding one entry per statement.
	 */
	private static List<Map<?, ?>> entries(NounMetadata result) {
		assertEquals(PixelDataType.VECTOR, result.getNounType());
		return maps(result.getValue());
	}

	/**
	 * Reads a list of statement entries.
	 */
	private static List<Map<?, ?>> maps(Object list) {
		List<Map<?, ?>> entries = new ArrayList<>();
		for (Object entry : (List<?>) list) {
			entries.add((Map<?, ?>) entry);
		}
		return entries;
	}

	/**
	 * Checks the fields a statement's entry holds in every status.
	 */
	private static void assertEntry(Map<?, ?> entry, int statement, String query, String route, String status,
			String type) {
		assertEquals(statement, entry.get("statement"));
		assertEquals(query, entry.get("query"));
		assertEquals(route, entry.get("route"));
		assertEquals(status, entry.get("status"));
		assertEquals(type, entry.get("type"));
	}
}
