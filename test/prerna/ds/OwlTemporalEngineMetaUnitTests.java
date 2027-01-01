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
package prerna.ds;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.query.querystruct.selectors.IQuerySelector;

/**
 * Checks the order and the level order of the columns in the frame metadata.
 */
class OwlTemporalEngineMetaUnitTests {

	private static final String TABLE = "MOVIE";

	private OwlTemporalEngineMeta meta;

	/**
	 * Creates the metadata of a frame that has one table with three columns. The
	 * order the columns are added in is not the alphabetical order of their names,
	 * so the tests can tell the two apart.
	 */
	@BeforeEach
	void addColumns() {
		meta = new OwlTemporalEngineMeta();
		meta.addVertex(TABLE);
		// the table is marked as the primary key, which keeps the table itself out of
		// the lists of columns
		meta.setPrimKeyToVertex(TABLE, true);
		addColumn("Zeta", "STRING");
		addColumn("alpha", "INT");
		addColumn("Mid", "DATE");
	}

	/**
	 * Columns without an alias keep the order they were added in.
	 */
	@Test
	void columnsWithoutAliasKeepTheAddedOrder() {
		List<String> added = List.of("MOVIE__Zeta", "MOVIE__alpha", "MOVIE__Mid");

		assertEquals(added, meta.getFrameSelectors());
		assertEquals(added, meta.getOrderedAliasOrUniqueNames());
		assertEquals(added, getTableHeaderNames());
		assertEquals(List.of("Zeta", "alpha", "Mid"),
				meta.getFlatTableQs(true).getSelectors().stream().map(IQuerySelector::getAlias).toList());
		assertEquals(List.of("Zeta", "alpha", "Mid"),
				meta.getAllTablesAndColumns().stream().map(row -> row[1]).toList());
	}

	/**
	 * Columns with an alias are sorted by it without looking at the case, and
	 * columns without one come first.
	 */
	@Test
	void columnsAreSortedByAlias() {
		meta.setAliasToProperty("MOVIE__Zeta", "Budget");
		meta.setAliasToProperty("MOVIE__Mid", "aired");

		assertEquals(List.of("MOVIE__alpha", "MOVIE__Mid", "MOVIE__Zeta"), meta.getFrameSelectors());
		assertEquals(List.of("MOVIE__alpha", "aired", "Budget"), meta.getOrderedAliasOrUniqueNames());
	}

	/**
	 * Columns with the same alias keep the order they were added in.
	 */
	@Test
	void columnsWithTheSameAliasKeepTheAddedOrder() {
		for (String column : List.of("Zeta", "alpha", "Mid")) {
			meta.setAliasToProperty(TABLE + "__" + column, "same");
		}

		assertEquals(List.of("MOVIE__Zeta", "MOVIE__alpha", "MOVIE__Mid"), meta.getFrameSelectors());
	}

	/**
	 * Only the column that has a level order returns one.
	 */
	@Test
	void levelOrderBelongsToItsColumn() {
		meta.setOrderingToProperty("MOVIE__Zeta", "low+++medium+++high");

		assertEquals("low+++medium+++high", meta.getOrderingAsString("MOVIE__Zeta"));
		assertNull(meta.getOrderingAsString("MOVIE__alpha"));
	}

	/**
	 * Adds a column to the table of the frame.
	 *
	 * @param name the name of the column, without its table
	 * @param type the data type of the column
	 */
	private void addColumn(String name, String type) {
		// a frame names a column TABLE__COLUMN
		String uniqueName = TABLE + "__" + name;
		meta.addProperty(TABLE, uniqueName);
		meta.setDataTypeToProperty(uniqueName, type);
		meta.setQueryStructNameToProperty(uniqueName, "engine", uniqueName);
	}

	/**
	 * Reads the names of the columns from the header objects of the frame, which
	 * are one map for each column.
	 *
	 * @return the unique names of the columns, in the order of the header objects
	 */
	private List<Object> getTableHeaderNames() {
		List<?> headers = (List<?>) meta.getTableHeaderObjects().get("headers");
		return headers.stream().<Object>map(header -> ((Map<?, ?>) header).get("header")).toList();
	}

}
