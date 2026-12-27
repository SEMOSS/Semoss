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
package prerna.reactor.masterdatabase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

class GenerateMetamodelLayoutUnitTests {

	/** The size the layout gives a table with short names: 320 wide, 50 and 54 a column tall */
	private static double[] size(int columnCount) {
		return new double[] { 320, 50 + 54 * columnCount };
	}

	/**
	 * Ten tables in two joined groups, and four tables without a join, of 1 to 6
	 * columns each
	 */
	private static List<Map<String, Object>> sampleTables() {
		List<Map<String, Object>> tables = new ArrayList<>();
		for (int i = 0; i < 14; i++) {
			tables.add(table("t" + i, 1 + i % 6));
		}
		return tables;
	}

	private static List<Map<String, String>> sampleJoins() {
		return List.of(join("t1", "t0"), join("t2", "t0"), join("t3", "t1"), join("t4", "t1"), join("t5", "t2"),
				join("t7", "t6"), join("t8", "t7"), join("t9", "t7"));
	}

	@Test
	void externalTablesDoNotOverlapAndTablesWithoutAJoinComeBelow() {
		List<Map<String, Object>> tables = sampleTables();
		Map<String, Map<String, Double>> positions = GenerateMetamodelLayout.generateMetamodelLayoutForExternal(tables,
				sampleJoins());

		assertEquals(14, positions.size());
		for (int i = 0; i < 14; i++) {
			for (int j = i + 1; j < 14; j++) {
				assertFalse(overlaps(positions.get("t" + i), size(1 + i % 6), positions.get("t" + j), size(1 + j % 6)),
						"t" + i + " overlaps t" + j);
			}
		}
		double lowestJoined = 0;
		for (int i = 0; i < 10; i++) {
			lowestJoined = Math.max(lowestJoined, positions.get("t" + i).get("top") + size(1 + i % 6)[1]);
		}
		for (int i = 10; i < 14; i++) {
			assertTrue(positions.get("t" + i).get("top") >= lowestJoined, "t" + i + " is not below the joined tables");
		}
	}

	@Test
	void theSameSchemaIsLaidOutTheSameWayEveryTime() {
		assertEquals(GenerateMetamodelLayout.generateMetamodelLayoutForExternal(sampleTables(), sampleJoins()),
				GenerateMetamodelLayout.generateMetamodelLayoutForExternal(sampleTables(), sampleJoins()));
	}

	@Test
	void aLongNameWidensItsTable() {
		assertEquals(320, GenerateMetamodelLayout.tableBox("orders", List.of("id", "total")).width());
		assertEquals(160 + 8 * 40, GenerateMetamodelLayout.tableBox("orders", List.of("x".repeat(40))).width());
		assertEquals(100 + 8 * 50, GenerateMetamodelLayout.tableBox("y".repeat(50), List.of("id")).width());
		assertEquals(50 + 54 * 2, GenerateMetamodelLayout.tableBox("orders", List.of("id", "total")).height());
	}

	@Test
	void aPredictedTableWithoutAJoinIsPlacedToo() {
		Map<String, List<String>> properties = new HashMap<>();
		properties.put("Movie", List.of("Revenue", "Budget"));
		properties.put("Studio", List.of("Founded"));
		Map<String, Object> relation = new HashMap<>();
		relation.put("fromTable", "Movie");
		relation.put("toTable", "Genre");
		relation.put("relName", "Movie_Genre");

		Map<String, Map<String, Double>> positions = GenerateMetamodelLayout
				.generateMetamodelPredictionLayout(properties, List.of(relation));

		assertEquals(3, positions.size());
		assertTrue(positions.containsKey("Studio"));
		assertTrue(positions.containsKey("Genre"));
	}

	@Test
	void aGraphDatabaseIsLaidOutByItsNodesAndEdges() {
		Map<String, Object> nodes = new HashMap<>();
		nodes.put("Person", Map.of("name", "STRING", "age", "NUMBER"));
		nodes.put("Company", Map.of("name", "STRING"));
		nodes.put("City", Map.of());
		Map<String, Object> edges = new HashMap<>();
		edges.put("WORKS_AT", List.of("Person", "Company"));
		edges.put("LOCATED_IN", List.of("Company", "Nowhere"));
		Map<String, Object> graph = new HashMap<>();
		graph.put("nodes", nodes);
		graph.put("edges", edges);

		Map<String, Map<String, Double>> positions = GenerateMetamodelLayout.generateMetamodelLayoutForGraphDBs(graph);

		// an edge to a node that is not listed is left out, and places nothing
		assertEquals(Set.of("Person", "Company", "City"), positions.keySet());
	}

	@Test
	void tablesWithASavedPositionKeepItAndNewTablesGoBelow() {
		List<Map<String, Object>> tables = List.of(table("orders", 3), table("customers", 2), table("invoices", 4),
				table("refunds", 1));
		Map<String, Object> saved = new HashMap<>();
		saved.put("orders", position(100, 40));
		// saved positions can come back as other kinds of numbers, or as text
		saved.put("customers", Map.of("top", "400", "left", 500.0f));

		Map<String, Map<String, Double>> positions = GenerateMetamodelLayout.generateMetamodelLayoutForExternal(tables,
				List.of(), saved);

		assertEquals(100.0, positions.get("orders").get("top"));
		assertEquals(40.0, positions.get("orders").get("left"));
		assertEquals(400.0, positions.get("customers").get("top"));
		assertEquals(500.0, positions.get("customers").get("left"));
		// customers is the lowest saved table: 400 + a header and two rows
		double savedBottom = 400 + 50 + 2 * 54;
		for (String newTable : List.of("invoices", "refunds")) {
			assertTrue(positions.get(newTable).get("top") > savedBottom, newTable + " is below the saved tables");
			assertTrue(positions.get(newTable).get("left") >= 40, newTable + " starts at the saved tables' left edge");
		}
		// the two new tables sit side by side in one row
		assertEquals(positions.get("invoices").get("top"), positions.get("refunds").get("top"));
		assertTrue(positions.get("refunds").get("left") > positions.get("invoices").get("left") + 320);
	}

	private static Map<String, Object> table(String name, int columnCount) {
		Map<String, Object> table = new HashMap<>();
		table.put("table", name);
		table.put("columns", Collections.nCopies(columnCount, "col"));
		return table;
	}

	private static Map<String, String> join(String fromTable, String toTable) {
		Map<String, String> join = new HashMap<>();
		join.put("fromTable", fromTable);
		join.put("fromCol", "id");
		join.put("toTable", toTable);
		join.put("toCol", toTable + "_id");
		return join;
	}

	private static boolean overlaps(Map<String, Double> a, double[] sizeA, Map<String, Double> b, double[] sizeB) {
		return a.get("left") < b.get("left") + sizeB[0] && b.get("left") < a.get("left") + sizeA[0]
				&& a.get("top") < b.get("top") + sizeB[1] && b.get("top") < a.get("top") + sizeA[1];
	}

	private static Map<String, Object> position(double top, double left) {
		Map<String, Object> position = new HashMap<>();
		position.put("top", top);
		position.put("left", left);
		return position;
	}
}
