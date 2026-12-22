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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

class SnowflakeQueryTagsUnitTests {

	private static final String ID = "123e4567-e89b-42d3-a456-426614174000";

	/** A connection that records the statements run on it, and can be made to fail. */
	private static Connection connection(List<String> ran, boolean failing) {
		Statement statement = (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(),
				new Class<?>[] { Statement.class }, (proxy, method, args) -> {
					if (method.getName().equals("execute")) {
						if (failing) {
							throw new SQLException("boom");
						}
						ran.add((String) args[0]);
						return true;
					}
					return method.getName().equals("close") ? null : null;
				});
		return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
				new Class<?>[] { Connection.class }, (proxy, method, args) -> {
					if (method.getName().equals("createStatement")) {
						return statement;
					}
					return null;
				});
	}

	@Test
	void aTrackingIdBecomesASessionTagStatement() {
		assertEquals("ALTER SESSION SET QUERY_TAG = 'semoss:" + ID + "'", SnowflakeQueryTags.setStatement(ID));
		assertEquals("ALTER SESSION UNSET QUERY_TAG", SnowflakeQueryTags.unsetStatement());
	}

	@Test
	void onlyAUuidCanBecomeATagSoNothingCanBeInjected() {
		assertNull(SnowflakeQueryTags.setStatement(null));
		assertNull(SnowflakeQueryTags.setStatement("x'; DROP TABLE t; --"));
		assertNull(SnowflakeQueryTags.setStatement(ID + "'"));
		assertNull(SnowflakeQueryTags.setStatement(""));
	}

	@Test
	void aPooledSnowflakeConnectionIsTaggedAndUntagged() {
		List<String> ran = new ArrayList<>();
		Connection conn = connection(ran, false);
		assertTrue(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, true, conn, ID, true));
		SnowflakeQueryTags.untag(conn);
		assertEquals(List.of("ALTER SESSION SET QUERY_TAG = 'semoss:" + ID + "'", "ALTER SESSION UNSET QUERY_TAG"), ran);
	}

	@Test
	void nothingIsTaggedUnlessEnabledSnowflakePooledAndIdIsValid() {
		List<String> ran = new ArrayList<>();
		Connection conn = connection(ran, false);
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, true, conn, ID, false));
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.DATABRICKS, true, conn, ID, true));
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, false, conn, ID, true));
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, true, null, ID, true));
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, true, conn, null, true));
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, true, conn, "not-a-uuid", true));
		assertTrue(ran.isEmpty());
	}

	@Test
	void aFailingTagNeverFailsTheQuery() {
		List<String> ran = new ArrayList<>();
		Connection conn = connection(ran, true);
		assertFalse(SnowflakeQueryTags.tag(RdbmsTypeEnum.SNOWFLAKE, true, conn, ID, true));
		SnowflakeQueryTags.untag(conn);
		SnowflakeQueryTags.untag(null);
		assertTrue(ran.isEmpty());
	}

}
