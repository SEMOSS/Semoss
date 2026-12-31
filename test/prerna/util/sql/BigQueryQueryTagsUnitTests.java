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
package prerna.util.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class BigQueryQueryTagsUnitTests {

	private static final String ID = "123e4567-e89b-42d3-a456-426614174000";
	private static final String TAG = "/* semoss:" + ID + " */ ";

	@Test
	void aTrackingIdBecomesALeadingComment() {
		assertEquals(TAG, BigQueryQueryTags.comment(ID));
	}

	@Test
	void onlyAUuidCanBecomeATagSoNothingCanCloseTheComment() {
		assertNull(BigQueryQueryTags.comment(null));
		assertNull(BigQueryQueryTags.comment("x */ DROP TABLE t; /*"));
		assertNull(BigQueryQueryTags.comment(ID + "*/"));
		assertNull(BigQueryQueryTags.comment(""));
	}

	@Test
	void aBigQueryQueryIsTaggedInFront() {
		assertEquals(TAG + "SELECT 1", BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, ID, "SELECT 1", true));
		assertEquals(TAG + "  with a as (select 1) select * from a",
				BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, ID, "  with a as (select 1) select * from a", true));
	}

	@Test
	void nothingIsTaggedUnlessEnabledBigQueryAQueryAndTheIdIsValid() {
		assertEquals("SELECT 1", BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, ID, "SELECT 1", false));
		assertEquals("SELECT 1", BigQueryQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, ID, "SELECT 1", true));
		assertEquals("SELECT 1", BigQueryQueryTags.tag(RdbmsTypeEnum.ATHENA, ID, "SELECT 1", true));
		assertEquals("SELECT 1", BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, null, "SELECT 1", true));
		assertEquals("SELECT 1", BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, "not-a-uuid", "SELECT 1", true));
		assertNull(BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, ID, null, true));
	}

	@Test
	void statementsThatAreNotQueriesAreLeftAlone() {
		for (String sql : new String[] { "SHOW TABLES", "DESCRIBE t", "CREATE TABLE t (a int)", "INSERT INTO t SELECT 1",
				"/* already a comment */ SELECT 1", "-- line comment\nSELECT 1", "SELECTED_THING", "" }) {
			assertEquals(sql, BigQueryQueryTags.tag(RdbmsTypeEnum.BIG_QUERY, ID, sql, true));
		}
	}

}
