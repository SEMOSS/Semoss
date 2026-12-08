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
package prerna.engine.impl.owl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.UUID;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class AbstractOwlCreatorUnitTests {

	private Connection connection;
	private AbstractSqlQueryUtil queryUtil;
	private IRDBMSEngine engine;

	@BeforeEach
	void setUp() throws SQLException {
		connection = DriverManager.getConnection("jdbc:h2:mem:owl-creator-" + UUID.randomUUID());
		queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		engine = mock(IRDBMSEngine.class);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
	}

	@AfterEach
	void tearDown() throws SQLException {
		connection.close();
	}

	@Test
	void aNewTableGetsItsColumnConstraintsAndDefaults() throws SQLException {
		new ItemOwlCreator(queryUtil).syncSchema(engine, connection);

		execute("INSERT INTO ITEM (ID) VALUES ('a')");

		assertEquals(Boolean.TRUE, value("SELECT ACTIVE FROM ITEM WHERE ID = 'a'"));
		assertEquals("none", value("SELECT LABEL FROM ITEM WHERE ID = 'a'"));
		// ID is the primary key, and LABEL is not null
		assertThrows(SQLException.class, () -> execute("INSERT INTO ITEM (ID) VALUES ('a')"));
		assertThrows(SQLException.class, () -> execute("INSERT INTO ITEM (ID, LABEL) VALUES ('b', NULL)"));
	}

	@Test
	void aColumnAddedToATableThatExistsGetsNoConstraint() throws SQLException {
		execute("CREATE TABLE ITEM (ID VARCHAR(255))");

		new ItemOwlCreator(queryUtil).syncSchema(engine, connection);

		execute("INSERT INTO ITEM (ID) VALUES ('a')");
		assertNull(value("SELECT ACTIVE FROM ITEM WHERE ID = 'a'"));
		assertNull(value("SELECT LABEL FROM ITEM WHERE ID = 'a'"));
	}

	@Test
	void theDeclaredIndexesAreMadeOnceAndAUniqueOneRefusesTheSameValues() throws SQLException {
		ItemOwlCreator creator = new ItemOwlCreator(queryUtil);
		creator.syncSchema(engine, connection);

		creator.syncIndexes(engine, connection);
		// a second sync finds the indexes there
		creator.syncIndexes(engine, connection);

		assertEquals(1L,
				value("SELECT COUNT(*) FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_NAME = 'ITEM_ACTIVE_INDEX'"));
		execute("INSERT INTO ITEM (ID, LABEL) VALUES ('a', 'same')");
		assertThrows(SQLException.class, () -> execute("INSERT INTO ITEM (ID, LABEL) VALUES ('b', 'same')"));
	}

	private void execute(String sql) throws SQLException {
		try (PreparedStatement ps = connection.prepareStatement(sql)) {
			ps.execute();
		}
	}

	/**
	 * Reads the first column of the first row of a query.
	 *
	 * @return the value, or null when there is no row
	 */
	private Object value(String sql) throws SQLException {
		try (PreparedStatement ps = connection.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
			return rs.next() ? rs.getObject(1) : null;
		}
	}

	/**
	 * A creator with one table, ITEM: ID is its primary key, ACTIVE is true by
	 * default, and LABEL is "none" by default and never null. ACTIVE has a plain
	 * index and LABEL a unique one.
	 */
	private static class ItemOwlCreator extends AbstractOwlCreator {

		ItemOwlCreator(AbstractSqlQueryUtil queryUtil) {
			super(queryUtil);
		}

		@Override
		public void createColumnsAndTypes(AbstractSqlQueryUtil queryUtil) {
			addTable("ITEM", Arrays.asList(Pair.with("ID", "VARCHAR(255)"),
					Pair.with("ACTIVE", queryUtil.getBooleanDataTypeName()), Pair.with("LABEL", "VARCHAR(255)")));
			addColumnConstraint("ITEM", "ID", "PRIMARY KEY");
			addColumnDefault("ITEM", "ACTIVE", true);
			addColumnDefault("ITEM", "LABEL", "none");
			addColumnConstraint("ITEM", "LABEL", "NOT NULL");
			addIndex(OwlIndex.of("ITEM_ACTIVE_INDEX", "ITEM", "ACTIVE"));
			addIndex(OwlIndex.unique("ITEM_LABEL_UNIQUE", "ITEM", "LABEL"));
		}
	}
}
