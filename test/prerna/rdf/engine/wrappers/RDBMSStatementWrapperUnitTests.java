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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.zaxxer.hikari.HikariDataSource;

import prerna.engine.api.IConstructStatement;
import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.ISelectStatement;
import prerna.engine.api.ISelectWrapper;
import prerna.util.Constants;
import prerna.util.JdbcTestDatabase;

/**
 * Tests the wrappers that read the rows of a SQL query as statements:
 * {@link RDBMSSelectWrapper} and {@link RDBMSSelectCheater}. The queries run on
 * a real database in memory.
 */
class RDBMSStatementWrapperUnitTests {

	private static final String TITLES = "SELECT T.TITLE AS Title, T.RATING AS Rating FROM TITLES T ORDER BY T.ID";

	private JdbcTestDatabase db;
	private ResultSet result;

	/**
	 * Creates a table with three titles. One has no rating and one has no title.
	 *
	 * @throws Exception if the table cannot be created
	 */
	@BeforeEach
	void createTable() throws Exception {
		db = new JdbcTestDatabase();
		db.execute("CREATE TABLE TITLES (ID INT, TITLE VARCHAR, RATING DOUBLE)",
				"INSERT INTO TITLES VALUES (1, 'Up', 8.3), (2, 'Heat', NULL), (3, NULL, 7.0)");
	}

	/**
	 * Closes the database.
	 *
	 * @throws Exception if the connection cannot be closed
	 */
	@AfterEach
	void closeDatabase() throws Exception {
		db.close();
	}

	/**
	 * Runs a query the way an engine does, and returns its connection under the
	 * given key. The key decides who closes the connection.
	 *
	 * @param connectionKey the key for the connection in the result:
	 *                      {@code ENGINE_CONNECTION_OBJECT} for a connection that
	 *                      belongs to the engine, or {@code CONNECTION_OBJECT} for
	 *                      one that belongs to the query
	 * @param pool          the pool that the connection comes from, or null when
	 *                      there is none
	 * @throws Exception if the engine mock cannot be set up
	 */
	private void answerQueries(String connectionKey, HikariDataSource pool) throws Exception {
		doAnswer(call -> {
			Statement statement = db.connection.createStatement();
			// the spy lets a test make a read fail
			result = spy(statement.executeQuery(call.getArgument(0)));
			Map<String, Object> map = new HashMap<>();
			map.put(IRDBMSEngine.STATEMENT_OBJECT, statement);
			map.put(IRDBMSEngine.RESULTSET_OBJECT, result);
			map.put(connectionKey, db.connection);
			map.put(IRDBMSEngine.DATASOURCE_POOLING_OBJECT, pool);
			return map;
		}).when(db.engine).execQuery(anyString());
	}

	/**
	 * Runs a query and reads its rows as statements, on a connection that the
	 * engine keeps.
	 *
	 * @param query the SQL
	 * @return the wrapper on the first row
	 * @throws Exception if the query fails
	 */
	private ISelectWrapper select(String query) throws Exception {
		answerQueries(IRDBMSEngine.ENGINE_CONNECTION_OBJECT, null);
		return WrapperManager.getInstance().getSWrapper(asDatabase(new RDBMSSelectWrapper()), query);
	}

	/**
	 * Runs a query and reads its rows as subjects, predicates and objects, on a
	 * connection that the engine keeps.
	 *
	 * @param query the SQL
	 * @return the wrapper on the first statement
	 * @throws Exception if the query fails
	 */
	private IConstructWrapper construct(String query) throws Exception {
		answerQueries(IRDBMSEngine.ENGINE_CONNECTION_OBJECT, null);
		return WrapperManager.getInstance().getChWrapper(asDatabase(new RDBMSSelectCheater()), query);
	}

	/**
	 * Makes the mocked engine supply the given wrapper for its kind of read.
	 *
	 * @param wrapper the wrapper that the engine creates
	 * @return the engine
	 */
	private IRDBMSEngine asDatabase(Object wrapper) {
		if (wrapper instanceof ISelectWrapper select) {
			when(db.engine.createSelectWrapper()).thenReturn(select);
		} else {
			when(db.engine.createSelectAsConstructWrapper()).thenReturn((IConstructWrapper) wrapper);
		}
		return db.engine;
	}

	/**
	 * Asking for the next row twice skips no row, a missing value is empty text,
	 * and a read past the last row fails.
	 */
	@Test
	void everyRowIsReadHoweverOftenItIsLookedFor() throws Exception {
		ISelectWrapper wrapper = select(TITLES);
		assertArrayEquals(new String[] { "Title", "Rating" }, wrapper.getDisplayVariables());
		assertArrayEquals(new String[] { "TITLE", "RATING" }, wrapper.getPhysicalVariables());

		List<Object> titles = new ArrayList<>();
		while (wrapper.hasNext() && wrapper.hasNext()) {
			titles.add(wrapper.next().getVar("Title"));
		}
		// a missing value is empty text
		assertEquals(List.of("Up", "Heat", ""), titles);
		assertFalse(wrapper.hasNext());
		assertThrows(NoSuchElementException.class, wrapper::next);
	}

	/**
	 * The raw value of a text is a URI made from the column and the text, and the
	 * raw value of a number is the number.
	 */
	@Test
	void textHasTheUriOfItsColumn() throws Exception {
		ISelectStatement row = select(TITLES).next();
		assertEquals(Constants.CONCEPT_URI + "Title/Up", row.getRawVar("Title"));
		assertEquals(8.3, row.getRawVar("Rating"));

		// an alias with two underscores names a table and one of its columns
		row = select("SELECT T.TITLE AS Movie__Title FROM TITLES T ORDER BY T.ID").next();
		assertEquals(Constants.CONCEPT_URI + "Title/Movie/Up", row.getRawVar("Movie__Title"));
	}

	/**
	 * Each row gives two statements: the row itself, and one that makes its
	 * predicate a kind of its parent relationship.
	 */
	@Test
	void aRowIsAStatementAndTheRelationshipOfItsPredicate() throws Exception {
		IConstructWrapper wrapper = construct(
				"SELECT 'Up' AS SUBJECT, 'http://semoss.org/ontologies/Relation/Has/x' AS PRED," + " 5 AS OBJECT");
		IConstructStatement statement = wrapper.next();
		assertEquals(Constants.CONCEPT_URI + "SUBJECT/Up", statement.getSubject());
		assertEquals("http://semoss.org/ontologies/Relation/Has/x", statement.getPredicate());
		assertEquals(Constants.CONCEPT_URI + "OBJECT/5", statement.getObject());

		assertTrue(wrapper.hasNext());
		statement = wrapper.next();
		assertEquals("http://semoss.org/ontologies/Relation/Has/x", statement.getSubject());
		assertEquals("http://www.w3.org/2000/01/rdf-schema#subPropertyOf", statement.getPredicate());
		assertEquals("http://semoss.org/ontologies/Relation/Has", statement.getObject());
		assertFalse(wrapper.hasNext());
	}

	/**
	 * A query with fewer than three columns is refused, because a statement needs a
	 * subject, a predicate and an object.
	 */
	@Test
	void aRowNeedsASubjectPredicateAndObject() {
		assertThrows(IllegalArgumentException.class, () -> construct(TITLES));
	}

	/**
	 * A connection from a pool is given back after the last row is read or when the
	 * wrapper is closed.
	 *
	 * @param readToTheEnd true to read all rows, or false to close the wrapper
	 *                     before any row is read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	void aConnectionGoesBackToItsPool(boolean readToTheEnd) throws Exception {
		answerQueries(IRDBMSEngine.ENGINE_CONNECTION_OBJECT, mock(HikariDataSource.class));
		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(asDatabase(new RDBMSSelectWrapper()), TITLES);
		if (readToTheEnd) {
			wrapper.forEachRemaining(row -> {
			});
		} else {
			wrapper.close();
		}
		verify(db.connection).close();
	}

	/**
	 * Closing the wrapper closes the result, but leaves the connection that the
	 * engine keeps open.
	 */
	@Test
	void theConnectionThatTheEngineKeepsStaysOpen() throws Exception {
		ISelectWrapper wrapper = select(TITLES);
		wrapper.next();
		wrapper.close();
		assertTrue(result.isClosed());
		verify(db.connection, never()).close();
	}

	/**
	 * Closing the wrapper closes a connection that belongs to the query itself.
	 */
	@Test
	void aConnectionOfTheQueryItselfIsClosed() throws Exception {
		answerQueries(IRDBMSEngine.CONNECTION_OBJECT, null);
		WrapperManager.getInstance().getSWrapper(asDatabase(new RDBMSSelectWrapper()), TITLES).close();
		verify(db.connection).close();
	}

	/**
	 * A database error while a row is read is thrown with its cause and closes the
	 * result, so it cannot be taken for the end of the rows.
	 */
	@Test
	void aReadThatFailsIsNotTheEndOfTheRows() throws Exception {
		ISelectWrapper wrapper = select(TITLES);
		SQLException failure = new SQLException("connection lost");
		doThrow(failure).when(result).getObject(anyInt());
		assertSame(failure, assertThrows(IllegalArgumentException.class, wrapper::hasNext).getCause());
		verify(result).close();
	}

	/**
	 * A database error while the query starts is thrown with its cause.
	 */
	@Test
	void aQueryThatFailsIsThrownWithItsCause() throws Exception {
		SQLException failure = new SQLException("no such table");
		when(db.engine.execQuery("SELECT 1")).thenThrow(failure);
		assertSame(failure, assertThrows(IllegalArgumentException.class,
				() -> WrapperManager.getInstance().getSWrapper(asDatabase(new RDBMSSelectWrapper()), "SELECT 1"))
				.getCause());
	}

}
