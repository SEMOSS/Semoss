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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.ConnectionUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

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
	 * test does not make itself.
	 *
	 * @param sql    the statement, with a {@code ?} for each parameter
	 * @param params the values of the parameters, in order
	 * @throws Exception when the statement fails
	 */
	protected final void execute(String sql, Object... params) throws Exception {
		QueryExecutionUtility.executeUpdate(this.securityDb, sql, ps -> bind(ps, params));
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
