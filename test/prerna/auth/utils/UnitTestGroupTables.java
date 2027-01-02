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

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.IntStream;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;

/**
 * Reads and seeds the custom group tables (GROUPMANAGERS, CUSTOMGROUPASSIGNMENT
 * and SMSS_USER) with plain JDBC, so a test can set up rows without going
 * through the code it checks. What was cached about who can use what is read
 * again after each write, as after a save.
 */
final class UnitTestGroupTables {

	private static final String INSERT_MANAGER = "INSERT INTO GROUPMANAGERS (GROUPID, USERID, TYPE, DATEADDED, "
			+ "PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE) VALUES (?,?,?,?,?,?)";
	private static final String INSERT_MEMBER = "INSERT INTO CUSTOMGROUPASSIGNMENT (GROUPID, USERID, TYPE, DATEADDED) "
			+ "VALUES (?,?,?,?)";
	private static final String INSERT_USER = "INSERT INTO SMSS_USER (ID, NAME, USERNAME, EMAIL, TYPE) VALUES (?,?,?,?,?)";
	private static final String SELECT_MANAGERS = "SELECT USERID, TYPE FROM GROUPMANAGERS WHERE GROUPID=? ORDER BY USERID, TYPE";
	private static final String SELECT_MEMBERS = "SELECT USERID, TYPE FROM CUSTOMGROUPASSIGNMENT WHERE GROUPID=? "
			+ "ORDER BY USERID, TYPE";

	private UnitTestGroupTables() {

	}

	static void insertManager(IRDBMSEngine securityDb, String groupId, String userId, String type, Timestamp dateAdded)
			throws Exception {
		update(securityDb, INSERT_MANAGER, groupId, userId, type, dateAdded, "seed", "NATIVE");
	}

	static void insertManager(IRDBMSEngine securityDb, String groupId, String userId, String type) throws Exception {
		insertManager(securityDb, groupId, userId, type, Timestamp.valueOf(LocalDateTime.now()));
	}

	static void insertMember(IRDBMSEngine securityDb, String groupId, String userId, String type) throws Exception {
		update(securityDb, INSERT_MEMBER, groupId, userId, type, Timestamp.valueOf(LocalDateTime.now()));
	}

	/**
	 * Adds a user row directly, which allows the same id under more than one login
	 * type.
	 */
	static void insertUser(IRDBMSEngine securityDb, String id, String type) throws Exception {
		update(securityDb, INSERT_USER, id, id + "name", id, id + "@test.com", type);
	}

	/**
	 * Adds many users in one batch, each also made a member of the group when the
	 * group id is not null.
	 */
	static void insertUsers(IRDBMSEngine securityDb, String idPrefix, int count, String type, String memberOfGroupId)
			throws Exception {
		Timestamp now = Timestamp.valueOf(LocalDateTime.now());
		List<String> ids = IntStream.range(0, count).mapToObj(i -> String.format("%s%03d", idPrefix, i)).toList();
		QueryExecutionUtility.executeBatch(securityDb, INSERT_USER, ids,
				(ps, id) -> bind(ps, id, id + "name", id, id + "@test.com", type));
		if (memberOfGroupId != null) {
			QueryExecutionUtility.executeBatch(securityDb, INSERT_MEMBER, ids,
					(ps, id) -> bind(ps, memberOfGroupId, id, type, now));
		}
		AccessChangeVersion.markChanged();
	}

	/**
	 * @return the group's managers as {@code userid:type}, sorted
	 */
	static List<String> managers(IRDBMSEngine securityDb, String groupId) throws Exception {
		return idAndTypes(securityDb, SELECT_MANAGERS, groupId);
	}

	/**
	 * @return the group's members as {@code userid:type}, sorted
	 */
	static List<String> members(IRDBMSEngine securityDb, String groupId) throws Exception {
		return idAndTypes(securityDb, SELECT_MEMBERS, groupId);
	}

	private static List<String> idAndTypes(IRDBMSEngine securityDb, String sql, String groupId) throws Exception {
		return QueryExecutionUtility.queryList(securityDb, sql, ps -> bind(ps, groupId),
				rs -> rs.getString(1) + ":" + rs.getString(2));
	}

	private static void update(IRDBMSEngine securityDb, String sql, Object... params) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb, sql, ps -> bind(ps, params));
		AccessChangeVersion.markChanged();
	}

	private static void bind(PreparedStatement statement, Object... params) throws SQLException {
		for (int i = 0; i < params.length; i++) {
			statement.setObject(i + 1, params[i]);
		}
	}
}
