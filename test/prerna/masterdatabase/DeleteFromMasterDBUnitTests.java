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
package prerna.masterdatabase;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The removal of the CONCEPT and RELATION rows an engine leaves behind, on the
 * local master tables in an in-memory database.
 */
class DeleteFromMasterDBUnitTests {

	private Connection conn;

	@BeforeEach
	void setup() throws SQLException {
		conn = DriverManager.getConnection("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
		try (Statement stmt = conn.createStatement()) {
			stmt.execute("CREATE TABLE concept (localconceptid VARCHAR(255), conceptualname VARCHAR(255),"
					+ " logicalname VARCHAR(255), domainname VARCHAR(255), globalid VARCHAR(255))");
			stmt.execute("CREATE TABLE engineconcept (engine VARCHAR(255), parentlocalconceptid VARCHAR(255),"
					+ " localconceptid VARCHAR(255), physicalnameid VARCHAR(255))");
			stmt.execute("CREATE TABLE relation (id VARCHAR(255), sourceid VARCHAR(255), targetid VARCHAR(255),"
					+ " globalid VARCHAR(255))");
			stmt.execute("CREATE TABLE enginerelation (relationid VARCHAR(255), engine VARCHAR(255),"
					+ " sourceconceptid VARCHAR(255), targetconceptid VARCHAR(255))");
		}
	}

	@AfterEach
	void teardown() throws SQLException {
		conn.close();
	}

	private void sql(String sql) throws SQLException {
		try (Statement stmt = conn.createStatement()) {
			stmt.execute(sql);
		}
	}

	private int count(String table) throws SQLException {
		try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery("SELECT count(*) FROM " + table)) {
			rs.next();
			return rs.getInt(1);
		}
	}

	/** A concept and one property of it, as a sync writes them for an engine. */
	private void addTable(String engine, String conceptId, String propertyId, String name) throws SQLException {
		sql("INSERT INTO concept VALUES ('" + conceptId + "', '" + name + "', '" + name + "', 'NewDomain', '')");
		sql("INSERT INTO concept VALUES ('" + propertyId + "', 'COL_" + name + "', 'col_" + name
				+ "', 'NewDomain', '')");
		sql("INSERT INTO engineconcept VALUES ('" + engine + "', NULL, '" + conceptId + "', 'p" + conceptId + "')");
		sql("INSERT INTO engineconcept VALUES ('" + engine + "', '" + conceptId + "', '" + propertyId + "', 'p"
				+ propertyId + "')");
	}

	/** What DeleteFromMasterDB does for an engine, on these tables. */
	private void removeEngine(String engine) throws SQLException {
		Set<String> conceptIds = new LinkedHashSet<>();
		Set<String> relationIds = new LinkedHashSet<>();
		DeleteFromMasterDB.readEngineIds(conn, engine, conceptIds, relationIds);
		sql("DELETE FROM enginerelation WHERE engine = '" + engine + "'");
		sql("DELETE FROM engineconcept WHERE engine = '" + engine + "'");
		DeleteFromMasterDB.removeUnreferencedRows(conn, engine, conceptIds, relationIds);
	}

	@Test
	void removingAnEngineRemovesTheRowsOnlyItHeld() throws SQLException {
		addTable("A", "a-table", "a-col", "ORDERS");
		addTable("B", "b-table", "b-col", "CUSTOMERS");

		removeEngine("A");

		assertEquals(2, count("concept"));
		assertEquals(0, count("concept WHERE localconceptid IN ('a-table', 'a-col')"));
		assertEquals(2, count("engineconcept"));
	}

	@Test
	void aRowAnotherEngineStillReferencesStays() throws SQLException {
		// both engines hold the same concept, as engines with a table of the same name do
		addTable("A", "shared-table", "shared-col", "ORDERS");
		sql("INSERT INTO engineconcept VALUES ('B', NULL, 'shared-table', 'pb1')");
		sql("INSERT INTO engineconcept VALUES ('B', 'shared-table', 'shared-col', 'pb2')");

		removeEngine("A");

		assertEquals(2, count("concept"));
		assertEquals(2, count("engineconcept"));
	}

	@Test
	void aSyncOfTheSameEngineLeavesTheConceptTableTheSize() throws SQLException {
		addTable("A", "t-1", "c-1", "ORDERS");
		addTable("A", "t-2", "c-2", "CUSTOMERS");
		int before = count("concept");

		// each sync removes the engine, and then adds its names under new ids
		for (int sync = 0; sync < 5; sync++) {
			removeEngine("A");
			addTable("A", "t-1-" + sync, "c-1-" + sync, "ORDERS");
			addTable("A", "t-2-" + sync, "c-2-" + sync, "CUSTOMERS");
		}

		assertEquals(before, count("concept"));
		assertEquals(4, count("engineconcept"));
	}

	@Test
	void aRelationOnlyTheEngineHeldIsRemovedWithItsConcepts() throws SQLException {
		addTable("A", "a-table", "a-col", "ORDERS");
		addTable("A", "a-other", "a-ocol", "CUSTOMERS");
		sql("INSERT INTO relation VALUES ('rel-1', 'a-table', 'a-other', '')");
		sql("INSERT INTO enginerelation VALUES ('rel-1', 'A', 'a-table', 'a-other')");

		removeEngine("A");

		assertEquals(0, count("relation"));
		assertEquals(0, count("concept"));
	}

	@Test
	void aRelationAnotherEngineHoldsStaysWithTheConceptsItJoins() throws SQLException {
		addTable("A", "t-1", "c-1", "ORDERS");
		addTable("A", "t-2", "c-2", "CUSTOMERS");
		sql("INSERT INTO relation VALUES ('rel-1', 't-1', 't-2', '')");
		sql("INSERT INTO enginerelation VALUES ('rel-1', 'A', 't-1', 't-2')");
		sql("INSERT INTO enginerelation VALUES ('rel-1', 'B', 't-1', 't-2')");

		removeEngine("A");

		assertEquals(1, count("relation"));
		// the relation still refers to both concepts, so they stay; the properties go
		assertEquals(2, count("concept"));
		assertEquals(2, count("concept WHERE localconceptid IN ('t-1', 't-2')"));
	}

	@Test
	void anEngineWithNothingInTheLocalMasterRemovesNothing() throws SQLException {
		addTable("B", "b-table", "b-col", "CUSTOMERS");

		removeEngine("A");

		assertEquals(2, count("concept"));
	}

	@Test
	void manyConceptsAreRemovedInBatches() throws SQLException {
		int tables = 1_300;
		for (int i = 0; i < tables; i++) {
			addTable("A", "t-" + i, "c-" + i, "T" + i);
		}
		addTable("B", "b-table", "b-col", "KEEP");

		removeEngine("A");

		assertEquals(2, count("concept"));
	}

}
