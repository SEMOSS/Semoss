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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.InsightAdministrator;
import prerna.project.api.IProject;
import prerna.project.api.IProject.PROJECT_TYPE;
import prerna.util.AssetUtility;
import prerna.util.ConnectionUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * A security database that is empty when each test starts. The tests of a class
 * share the database {@link AbstractSecurityUtilsUnitTestsSetup} makes for it,
 * and its tables are emptied after every test.
 *
 * <p>
 * A test class adds what its tests start from in its own {@code @BeforeEach}
 * method, which runs after the database is ready. Its own {@code @AfterEach}
 * methods run before the tables are emptied. A class whose tests share data
 * they do not change extends {@link AbstractSecurityUtilsUnitTestsSetup}
 * instead, and adds it once.
 * </p>
 */
public abstract class AbstractClearedSecurityDbUnitTestsSetup extends AbstractSecurityUtilsUnitTestsSetup {

	/** The security database of the test, for reading and writing its tables */
	protected IRDBMSEngine securityDb;

	@BeforeEach
	protected final void useSecurityDb() {
		this.securityDb = SystemEngineRegistry.getSecurityDb();
		// checked before a test writes anything, so no test can change a real database
		assertTrue(this.securityDb.getOwlFilePath().contains("junit"), "This is not a test database");
	}

	@AfterEach
	protected final void emptySecurityDb() throws Exception {
		UnitTestSecurityAuthUtils.clearSecurityDB(this.securityDb);
	}

	/**
	 * Reads one value from the security database.
	 *
	 * @param sql    the query, with a {@code ?} for each parameter
	 * @param params the values of the parameters, in order
	 * @return the first column of the first row, or null when there are no rows
	 * @throws Exception when the query fails
	 */
	protected final Object queryValue(String sql, Object... params) throws Exception {
		return QueryExecutionUtility.queryOne(this.securityDb, sql, ps -> bind(ps, params), rs -> rs.getObject(1));
	}

	/**
	 * Reads a number from the security database, such as a {@code COUNT(*)}.
	 *
	 * @param sql    the query, with a {@code ?} for each parameter
	 * @param params the values of the parameters, in order
	 * @return the first column of the first row
	 * @throws Exception when the query fails
	 */
	protected final long count(String sql, Object... params) throws Exception {
		return ((Number) queryValue(sql, params)).longValue();
	}

	/**
	 * Changes the security database directly, for rows or tables the code under
	 * test does not make itself. What was cached about who can use what is read
	 * again after it, as after a save.
	 *
	 * @param sql    the statement, with a {@code ?} for each parameter
	 * @param params the values of the parameters, in order
	 * @throws Exception when the statement fails
	 */
	protected final void execute(String sql, Object... params) throws Exception {
		QueryExecutionUtility.executeUpdate(this.securityDb, sql, ps -> bind(ps, params));
		AccessChangeVersion.markChanged();
	}

	/**
	 * Adds one row for an insight to each of
	 * {@link SecurityUserInsightUtils#INSIGHT_TABLES}, with only its ids.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @throws Exception when a row cannot be written
	 */
	protected final void addRowInEveryInsightTable(String projectId, String insightId) throws Exception {
		for (String table : SecurityUserInsightUtils.INSIGHT_TABLES) {
			execute("INSERT INTO " + table + " (PROJECTID, INSIGHTID) VALUES (?, ?)", projectId, insightId);
		}
	}

	/**
	 * Counts the rows a table has for an insight.
	 *
	 * @param table     one of {@link SecurityUserInsightUtils#INSIGHT_TABLES}
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return the number of rows
	 * @throws Exception when the query fails
	 */
	protected final long insightRows(String table, String projectId, String insightId) throws Exception {
		return count("SELECT COUNT(*) FROM " + table + " WHERE PROJECTID=? AND INSIGHTID=?", projectId, insightId);
	}

	/**
	 * Runs a step that deletes insights of a project, whose version folder is the
	 * test's own, and checks that the folder is then pushed to cloud storage. The
	 * project, its insights database and the cloud storage are mocks.
	 *
	 * @param projectId     the project
	 * @param versionFolder the project's version folder
	 * @param step          the step
	 * @return the insights database the step used
	 * @throws Exception when the step fails
	 */
	protected final InsightAdministrator withProjectFolder(String projectId, Path versionFolder, Executable step)
			throws Exception {
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(projectId);
		when(project.getProjectName()).thenReturn(projectId);
		when(project.getProjectType()).thenReturn(PROJECT_TYPE.INSIGHTS);
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class);
				MockedStatic<ClusterUtil> cloud = mockStatic(ClusterUtil.class);
				MockedConstruction<InsightAdministrator> databases = mockConstruction(InsightAdministrator.class)) {
			utility.when(() -> Utility.getProject(projectId)).thenReturn(project);
			assets.when(() -> AssetUtility.getProjectVersionFolder(projectId, projectId))
					.thenReturn(versionFolder.toString());
			step.execute();
			cloud.verify(() -> ClusterUtil.pushProjectFolder(project, versionFolder.toString()));
			return databases.constructed().getFirst();
		} catch (Exception | Error e) {
			throw e;
		} catch (Throwable e) {
			throw new IllegalStateException(e);
		}
	}

	/**
	 * Makes writes to a table fail when they break a condition, so a test can see
	 * what is left after a failure part way through. The tables outlive the test,
	 * so the test removes the check with {@link #dropCheck}.
	 *
	 * @param name      the name of the check
	 * @param table     the table to check
	 * @param condition the condition every row has to meet
	 * @throws Exception when the check cannot be added
	 */
	protected final void addCheck(String name, String table, String condition) throws Exception {
		execute("ALTER TABLE " + table + " ADD CONSTRAINT " + name + " CHECK (" + condition + ")");
	}

	/**
	 * Removes a check made by {@link #addCheck}.
	 *
	 * @param name  the name of the check
	 * @param table the table it is on
	 * @throws Exception when the check cannot be removed
	 */
	protected final void dropCheck(String name, String table) throws Exception {
		execute("ALTER TABLE " + table + " DROP CONSTRAINT " + name);
	}

	/**
	 * Tells whether the current thread is inside a transaction of the security
	 * database. A transaction holds the lock of the one connection the database
	 * shares.
	 *
	 * @return true inside a transaction
	 * @throws SQLException when the connection cannot be read
	 */
	protected final boolean insideSecurityTransaction() throws SQLException {
		Connection connection = this.securityDb.getConnection();
		try {
			return Thread.holdsLock(connection);
		} finally {
			ConnectionUtils.closeConnectionIfPooling(this.securityDb, connection);
		}
	}

	private static void bind(PreparedStatement statement, Object... params) throws SQLException {
		for (int i = 0; i < params.length; i++) {
			statement.setObject(i + 1, params[i]);
		}
	}
}
