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
package prerna.reactor.export;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.SqlTransactionException;
import prerna.engine.api.SqlTransactionResult.Outcome;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.task.ITask;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class ToDatabaseReactorUnitTests {

	@Test
	void anInsertFailureNeverPublishesOrDropsTheDestination() throws Exception {
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		AbstractSqlQueryUtil sql = mock(AbstractSqlQueryUtil.class);
		when(engine.getQueryUtil()).thenReturn(sql);
		when(sql.getDbType()).thenReturn(RdbmsTypeEnum.POSTGRES);
		when(sql.getTypeConversionMap()).thenReturn(Map.of("INT", "INTEGER"));
		when(sql.createTable(anyString(), any(String[].class), any(String[].class)))
				.thenAnswer(call -> "CREATE " + call.getArgument(0));
		when(sql.dropTable(anyString())).thenAnswer(call -> "DROP " + call.getArgument(0));

		Connection connection = mock(Connection.class);
		when(engine.getConnection()).thenReturn(connection);
		PreparedStatement lookup = mock(PreparedStatement.class);
		ResultSet schema = mock(ResultSet.class);
		when(connection.prepareStatement(contains("pg_catalog.to_regclass"))).thenReturn(lookup);
		when(lookup.executeQuery()).thenReturn(schema);
		when(schema.next()).thenReturn(true);
		when(schema.getString(1)).thenReturn("public");
		PreparedStatement inserts = mock(PreparedStatement.class);
		when(sql.createInsertPreparedStatementString(anyString(), any(String[].class))).thenReturn("BATCH INSERT");
		when(connection.prepareStatement("BATCH INSERT")).thenReturn(inserts);
		doThrow(new SQLException("batch failed")).when(inserts).executeBatch();

		assertThrows(IllegalArgumentException.class, () -> export(engine, task("INT")));

		verify(inserts).executeBatch();
		verify(connection, atLeastOnce()).rollback();
		verify(engine, never()).executeInTransaction(anyList(), anyInt(), anyInt());
		verify(engine, never()).insertData("DROP \"public\".DESTINATION");
		verify(engine).insertData(argThat(statement -> statement.startsWith("DROP \"public\".SMSSLOAD")));
	}

	@Test
	void h2RefusesOverwriteBeforeTouchingTheExistingRows() throws Exception {
		String url = "jdbc:h2:mem:export_overwrite_" + UUID.randomUUID();
		try (Connection connection = DriverManager.getConnection(url);
				var statement = connection.createStatement()) {
			statement.execute("CREATE TABLE DESTINATION (ID INT)");
			statement.execute("INSERT INTO DESTINATION VALUES (7)");
			RDBMSNativeEngine engine = new RDBMSNativeEngine();
			engine.setEngineId("database");
			engine.setQueryUtil(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB));
			engine.setConnection(connection);

			assertThrows(IllegalArgumentException.class, () -> export(engine, task("INT")));
			try (var rows = statement.executeQuery("SELECT ID FROM DESTINATION")) {
				assertTrue(rows.next());
				assertEquals(7, rows.getInt(1));
			}
		}
	}

	@Test
	void postgresKeepsTheOriginalTableIfPublicationFails() throws Exception {
		assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Disposable PostgreSQL requires Docker");
		try (var postgres = new GenericContainer<>("postgres:16-alpine").withEnv("POSTGRES_PASSWORD", "test-only")
				.withExposedPorts(5432).waitingFor(Wait.forListeningPort())) {
			postgres.start();
			String url = "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432)
					+ "/postgres?currentSchema=public,imports";
			try (Connection connection = DriverManager.getConnection(url, "postgres", "test-only");
					var statement = connection.createStatement();
					var leases = mockStatic(AbstractSqlQueryUtil.class)) {
				statement.execute("CREATE SCHEMA IMPORTS");
				statement.execute("CREATE TABLE IMPORTS.DESTINATION (ID INT, LABEL TEXT)");
				statement.execute("INSERT INTO IMPORTS.DESTINATION VALUES (7, 'original')");
				var sql = spy(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.POSTGRES));
				RDBMSNativeEngine engine = new RDBMSNativeEngine();
				engine.setEngineId("database");
				engine.setQueryUtil(sql);
				engine.setConnection(connection);
				leases.when(() -> AbstractSqlQueryUtil.cleanTableName(anyString())).thenCallRealMethod();
				leases.when(() -> AbstractSqlQueryUtil.makeConnection(nullable(AbstractSqlQueryUtil.class),
						nullable(String.class), nullable(CaseInsensitiveProperties.class)))
						.thenAnswer(call -> DriverManager.getConnection(url, "postgres", "test-only"));

				doReturn("ALTER TABLE MISSING_STAGE RENAME TO DESTINATION").when(sql)
						.alterTableName(anyString(), anyString());
				var error = assertThrows(IllegalArgumentException.class, () -> export(engine, task("INT")));
				var result = assertInstanceOf(SqlTransactionException.class, error.getCause()).getResult();
				assertEquals(2, result.getFailedStatement());
				assertEquals(Outcome.ROLLED_BACK, result.getOutcome());
				try (var rows = statement.executeQuery("SELECT ID, LABEL FROM IMPORTS.DESTINATION")) {
					assertTrue(rows.next());
					assertEquals(7, rows.getInt(1));
					assertEquals("original", rows.getString(2));
				}

				doCallRealMethod().when(sql).alterTableName(anyString(), anyString());
				export(engine, task("INT"));
				try (var rows = statement.executeQuery("SELECT * FROM IMPORTS.DESTINATION")) {
					assertTrue(rows.next());
					assertEquals(12, rows.getInt(1));
					assertEquals(1, rows.getMetaData().getColumnCount());
				}
			}
		}
	}

	@Test
	void appendKeepsAutoCommitAndUsesTheEnginePreparedStatement() throws Exception {
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getQueryUtil()).thenReturn(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB));
		Connection connection = mock(Connection.class);
		when(connection.getAutoCommit()).thenReturn(true);
		doThrow(new SQLException("manual transactions not supported")).when(connection).setAutoCommit(false);
		PreparedStatement inserts = mock(PreparedStatement.class);
		when(engine.bulkInsertPreparedStatement(any(Object[].class))).thenReturn(inserts);
		when(inserts.getConnection()).thenReturn(connection);

		export(engine, task("INT"), false);

		verify(inserts).executeBatch();
		verify(connection, never()).setAutoCommit(false);
		verify(connection, never()).commit();
	}

	private static ITask task(String type) {
		ITask exportTask = mock(ITask.class);
		when(exportTask.getHeaderInfo()).thenReturn(List.of(Map.of("alias", "ID", "dataType", type)));
		IHeadersDataRow row = mock(IHeadersDataRow.class);
		when(row.getValues()).thenReturn(new Object[] { 12 });
		when(exportTask.hasNext()).thenReturn(true, false);
		when(exportTask.next()).thenReturn(row);
		return exportTask;
	}

	private static void export(IRDBMSEngine engine, ITask exportTask) {
		export(engine, exportTask, true);
	}

	private static void export(IRDBMSEngine engine, ITask exportTask, boolean overwrite) {
		ToDatabaseReactor reactor = new ToDatabaseReactor() {
			@Override
			protected ITask getTask() {
				return exportTask;
			}
		};
		Insight insight = new Insight();
		reactor.setInsight(insight);
		NounStore inputs = new NounStore("ToDatabase");
		inputs.makeNoun("targetDatabase").addLiteral("database");
		inputs.makeNoun("targetTable").addLiteral("DESTINATION");
		inputs.makeNoun("override").addLiteral(Boolean.toString(overwrite));
		inputs.makeNoun("ignoreOWL").addLiteral("true");
		reactor.setNounStore(inputs);

		try (var security = mockStatic(AbstractSecurityUtils.class);
				var engineSecurity = mockStatic(SecurityEngineUtils.class);
				var catalog = mockStatic(MasterDatabaseUtility.class);
				var utility = mockStatic(Utility.class);
				var cluster = mockStatic(ClusterUtil.class)) {
			security.when(AbstractSecurityUtils::adminSetExporter).thenReturn(false);
			engineSecurity.when(() -> SecurityEngineUtils.userCanEditEngine(insight.getUser(), "database"))
					.thenReturn(true);
			catalog.when(() -> MasterDatabaseUtility.getConceptsWithinDatabaseRDBMS("database"))
					.thenReturn(Set.of("DESTINATION"));
			catalog.when(() -> MasterDatabaseUtility.getSpecificConceptProperties("DESTINATION", "database"))
					.thenReturn(List.of("ID"));
			utility.when(() -> Utility.makeAlphaNumeric(anyString())).thenCallRealMethod();
			utility.when(() -> Utility.isIntegerType(anyString())).thenCallRealMethod();
			utility.when(() -> Utility.getDatabase("database")).thenReturn(engine);

			reactor.execute();
		}
	}
}
