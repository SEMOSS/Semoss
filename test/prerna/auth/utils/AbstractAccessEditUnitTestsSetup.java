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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.function.Executable;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.PermissionSubject;
import prerna.engine.api.IEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;

/**
 * Every way there is to give and edit access, for the tests of what an edit and
 * an end date do: for a person, a team, an app and an engine, on a project, an
 * engine and an insight, one at a time or in a list, by an owner and by an
 * admin.
 *
 * <p>
 * Every way is checked against the same cases, so a new way to edit access
 * belongs in {@link #editsOfPeopleAndTeams()} or
 * {@link #editsOfAppsAndEngines()}, and a new way to give it in
 * {@link #adds()}.
 * </p>
 */
abstract class AbstractAccessEditUnitTestsSetup extends AbstractClearedSecurityDbUnitTestsSetup {

	static final String PROJECT_ID = "editedproject";
	static final String ENGINE_ID = "editedengine";
	static final String INSIGHT_ID = "editedinsight";
	static final String PERSON_ID = "strangerid";
	static final String TEAM_ID = "editedteam";
	static final String APP_ID = "grantedapp";
	static final String VECTOR_ID = "grantedvectors";

	static final String NATIVE = AuthProvider.NATIVE.getLabel();
	static final String CUSTOM = SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE;
	static final String APP = PermissionSubject.PROJECT_TYPE;
	static final String VECTOR = IEngine.CATALOG_TYPE.VECTOR.name();

	static final int OWNER = AccessPermissionEnum.OWNER.getId();
	static final int EDIT = AccessPermissionEnum.EDIT.getId();
	static final int READ_ONLY = AccessPermissionEnum.READ_ONLY.getId();

	/** An end date far off, and the same moment as the tables store it, in UTC */
	static final String END_DATE = "2099-01-01T05:00:00+05:00";
	static final Timestamp STORED_END_DATE = Timestamp.valueOf("2099-01-01 00:00:00");
	/** The end date access has before an edit */
	static final Timestamp CURRENT_END_DATE = Timestamp.valueOf("2098-06-30 12:00:00");
	/** The end date of access that has ended and is not removed yet */
	static final Timestamp ENDED = Timestamp.valueOf("2021-01-01 00:00:00");
	/** When the access was given, long before any edit */
	static final Timestamp GIVEN = Timestamp.valueOf("2020-01-01 00:00:00");

	static final AccessRow PERSON_ON_PROJECT = new AccessRow("PROJECTPERMISSION", "USERID", PERSON_ID, "PROJECTID",
			PROJECT_ID);
	static final AccessRow PERSON_ON_ENGINE = new AccessRow("ENGINEPERMISSION", "USERID", PERSON_ID, "ENGINEID",
			ENGINE_ID);
	static final AccessRow PERSON_ON_INSIGHT = new AccessRow("USERINSIGHTPERMISSION", "USERID", PERSON_ID, "INSIGHTID",
			INSIGHT_ID);
	static final AccessRow TEAM_ON_PROJECT = new AccessRow("GROUPPROJECTPERMISSION", "ID", TEAM_ID, "PROJECTID",
			PROJECT_ID);
	static final AccessRow TEAM_ON_ENGINE = new AccessRow("GROUPENGINEPERMISSION", "ID", TEAM_ID, "ENGINEID",
			ENGINE_ID);
	static final AccessRow TEAM_ON_INSIGHT = new AccessRow("GROUPINSIGHTPERMISSION", "ID", TEAM_ID, "INSIGHTID",
			INSIGHT_ID);
	static final AccessRow APP_ON_PROJECT = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", APP_ID,
			"ENGINEID", PROJECT_ID);
	static final AccessRow APP_ON_ENGINE = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", APP_ID,
			"ENGINEID", ENGINE_ID);
	static final AccessRow VECTORS_ON_ENGINE = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", VECTOR_ID,
			"ENGINEID", ENGINE_ID);

	/** What each edit sends, and what it leaves of Read-Only access */
	static final List<EditCase> EDITS = List.of(
			new EditCase("an end date alone", null, END_DATE, CURRENT_END_DATE, new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("an end date beside a blank level", " ", END_DATE, CURRENT_END_DATE,
					new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("the first end date, alone", null, END_DATE, null, new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("a blank end date alone", null, "", CURRENT_END_DATE, new Access(READ_ONLY, null)),
			new EditCase("a level alone", "EDIT", null, CURRENT_END_DATE, new Access(EDIT, CURRENT_END_DATE)),
			new EditCase("a level alone, on access that never ends", "EDIT", null, null, new Access(EDIT, null)),
			new EditCase("a level and an end date", "EDIT", END_DATE, CURRENT_END_DATE,
					new Access(EDIT, STORED_END_DATE)),
			new EditCase("a level and a blank end date", "EDIT", "", CURRENT_END_DATE, new Access(EDIT, null)),
			new EditCase("the level there is and an end date", "READ_ONLY", END_DATE, CURRENT_END_DATE,
					new Access(READ_ONLY, STORED_END_DATE)));

	/** The edits that give access that has ended again, and what they leave */
	static final List<EditCase> EDITS_THAT_RENEW = List.of(
			new EditCase("an end date alone", null, END_DATE, ENDED, new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("a blank end date alone", null, "", ENDED, new Access(READ_ONLY, null)),
			new EditCase("a level and an end date", "EDIT", END_DATE, ENDED, new Access(EDIT, STORED_END_DATE)),
			new EditCase("a level and a blank end date", "EDIT", "", ENDED, new Access(EDIT, null)));

	User admin;
	User owner;

	/**
	 * The row that holds the access of one person, team, app or engine to one
	 * project, engine or insight.
	 */
	record AccessRow(String table, String subjectColumn, String subjectId, String targetColumn, String targetId) {
		String where() {
			return " WHERE " + subjectColumn + "=? AND " + targetColumn + "=?";
		}

		int bind(PreparedStatement ps, int index) throws SQLException {
			ps.setString(index, subjectId);
			ps.setString(index + 1, targetId);
			return index + 2;
		}
	}

	/** The level and the end date a row holds, null for access that never ends */
	record Access(int level, Timestamp endDate) {
	}

	/**
	 * What an edit sends, and what the access is after it.
	 *
	 * @param name    what the edit sends, for the message of a failure
	 * @param level   the level it sends, or null for none
	 * @param endDate the end date it sends, blank for never, or null for none
	 * @param current the end date the Read-Only access has before it
	 * @param after   the access it leaves
	 */
	record EditCase(String name, String level, String endDate, Timestamp current, Access after) {
	}

	/** Gives, edits or removes the access one row holds. */
	@FunctionalInterface
	interface AccessCall {
		void make(User user, String level, String endDate) throws Exception;
	}

	/**
	 * One way to give, edit or remove access.
	 *
	 * @param row       the row it writes
	 * @param isByAdmin whether an admin makes the call, rather than the owner
	 * @param call      the call
	 */
	record AccessWay(AccessRow row, boolean isByAdmin, AccessCall call) {
	}

	@BeforeEach
	void giveReadOnlyAccess() throws Exception {
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createUser("stranger", false);
		UnitTestSecurityAuthUtils.createGroup(admin, TEAM_ID, CUSTOM);
		UnitTestSecurityAuthUtils.createProject(APP_ID, "granted app", owner);
		UnitTestSecurityAuthUtils.createEngine(VECTOR_ID, "granted vectors", IEngine.CATALOG_TYPE.VECTOR, owner);
		createTargets(PROJECT_ID, ENGINE_ID, INSIGHT_ID);
		giveReadOnly(PERSON_ID, TEAM_ID, APP_ID, PROJECT_ID, ENGINE_ID, INSIGHT_ID);
		SecurityEngineUtils.setEngineDelegatedPermission(owner, VECTOR_ID, VECTOR, ENGINE_ID, "READ_ONLY", null);
	}

	///
	/// the ways to edit and give access
	///

	/** The ways to edit the access of a person or a team, who must have it. */
	static Stream<Named<AccessWay>> editsOfPeopleAndTeams() {
		return Stream.of(
				byOwner("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.editProjectUserPermission(user, PERSON_ID,
								NATIVE, PROJECT_ID, level, endDate)),
				byOwner("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.editEngineUserPermission(user, PERSON_ID, NATIVE,
								ENGINE_ID, level, endDate)),
				byOwner("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.editInsightUserPermission(user, PERSON_ID,
								NATIVE, PROJECT_ID, INSIGHT_ID, level, endDate)),
				byOwner("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.editProjectUserPermissions(user, PROJECT_ID,
								personRows(level), endDate)),
				byOwner("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.editEngineUserPermissions(user, ENGINE_ID,
								personEngineRows(level, endDate))),
				byOwner("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.editInsightUserPermissions(user, PROJECT_ID,
								INSIGHT_ID, personRows(level), endDate)),
				byAdmin("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editProjectUserPermission(PERSON_ID, NATIVE, PROJECT_ID, level, user, endDate)),
				byAdmin("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editEngineUserPermission(PERSON_ID, NATIVE, ENGINE_ID, level, user, endDate)),
				byAdmin("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).editInsightUserPermission(
								PERSON_ID, NATIVE, PROJECT_ID, INSIGHT_ID, level, user, endDate)),
				byAdmin("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editProjectUserPermissions(PROJECT_ID, personRows(level), user, endDate)),
				byAdmin("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editEngineUserPermissions(ENGINE_ID, personEngineRows(level, endDate), user)),
				byAdmin("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editInsightUserPermissions(PROJECT_ID, INSIGHT_ID, personRows(level), user, endDate)),
				byOwner("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> SecurityGroupProjectUtils.editProjectGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, level, endDate)),
				byOwner("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> SecurityGroupEngineUtils.editDatabaseGroupPermission(user, TEAM_ID,
								CUSTOM, ENGINE_ID, level, endDate)),
				byOwner("a team on an insight", TEAM_ON_INSIGHT,
						(user, level, endDate) -> SecurityGroupInsightsUtils.editInsightGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, INSIGHT_ID, level, endDate)),
				byAdmin("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).editGroupProjectPermission(
								user, TEAM_ID, CUSTOM, PROJECT_ID, levelIdOrNull(level), endDate)),
				byAdmin("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).editGroupEnginePermission(
								user, TEAM_ID, CUSTOM, ENGINE_ID, levelIdOrNull(level), endDate)));
	}

	/**
	 * The ways to set the access an app or an engine is given, which edit the
	 * access it has and give it access it does not have.
	 */
	static Stream<Named<AccessWay>> editsOfAppsAndEngines() {
		return Stream.of(
				byOwner("an app on a project", APP_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.setProjectDelegatedPermission(user, APP_ID, APP,
								PROJECT_ID, level, endDate)),
				byOwner("an app on an engine", APP_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.setEngineDelegatedPermission(user, APP_ID, APP,
								ENGINE_ID, level, endDate)),
				byOwner("an engine on an engine", VECTORS_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.setEngineDelegatedPermission(user, VECTOR_ID,
								VECTOR, ENGINE_ID, level, endDate)),
				byAdmin("an app on a project", APP_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.setProjectDelegatedPermission(APP_ID, APP, PROJECT_ID, level, user, endDate)),
				byAdmin("an app on an engine", APP_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.setEngineDelegatedPermission(APP_ID, APP, ENGINE_ID, level, user, endDate)),
				byAdmin("an engine on an engine", VECTORS_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.setEngineDelegatedPermission(VECTOR_ID, VECTOR, ENGINE_ID, level, user, endDate)));
	}

	static Stream<Named<AccessWay>> edits() {
		return Stream.concat(editsOfPeopleAndTeams(), editsOfAppsAndEngines());
	}

	/** The ways to give a person or a team access they do not have. */
	static Stream<Named<AccessWay>> adds() {
		return Stream.of(
				byOwner("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.addProjectUser(user, PERSON_ID, NATIVE,
								PROJECT_ID, level, endDate)),
				byOwner("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.addEngineUser(user, PERSON_ID, NATIVE, ENGINE_ID,
								level, endDate, null)),
				byOwner("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.addInsightUser(user, PERSON_ID, NATIVE,
								PROJECT_ID, INSIGHT_ID, level, endDate)),
				byOwner("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.addProjectUserPermissions(user, PROJECT_ID,
								personRows(level), endDate)),
				byOwner("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.addEngineUserPermissions(user, ENGINE_ID,
								personEngineRows(level, endDate))),
				byOwner("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.addInsightUserPermissions(user, PROJECT_ID,
								INSIGHT_ID, personRows(level), endDate)),
				byAdmin("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).addProjectUser(PERSON_ID, NATIVE,
								PROJECT_ID, level, user, endDate)),
				byAdmin("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).addEngineUser(PERSON_ID, NATIVE,
								ENGINE_ID, level, user, endDate, null)),
				byAdmin("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).addInsightUser(PERSON_ID, NATIVE,
								PROJECT_ID, INSIGHT_ID, level, user, endDate)),
				byAdmin("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.addProjectUserPermissions(PROJECT_ID, personRows(level), user, endDate)),
				byAdmin("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.addEngineUserPermissions(ENGINE_ID, personEngineRows(level, endDate), user)),
				byAdmin("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.addInsightUserPermissions(PROJECT_ID, INSIGHT_ID, personRows(level), user, endDate)),
				byOwner("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> SecurityGroupProjectUtils.addProjectGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, level, endDate)),
				byOwner("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> SecurityGroupEngineUtils.addEngineGroupPermission(user, TEAM_ID,
								CUSTOM, ENGINE_ID, level, endDate)),
				byOwner("a team on an insight", TEAM_ON_INSIGHT,
						(user, level, endDate) -> SecurityGroupInsightsUtils.addInsightGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, INSIGHT_ID, level, endDate)),
				byAdmin("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).addGroupProjectPermission(
								user, TEAM_ID, CUSTOM, PROJECT_ID, levelIdOrNull(level), endDate)),
				byAdmin("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).addGroupEnginePermission(
								user, TEAM_ID, CUSTOM, ENGINE_ID, levelIdOrNull(level), endDate)));
	}

	///
	/// helpers
	///

	static Named<AccessWay> byOwner(String what, AccessRow row, AccessCall call) {
		return Named.of(what + ", by an owner", new AccessWay(row, false, call));
	}

	static Named<AccessWay> byAdmin(String what, AccessRow row, AccessCall call) {
		return Named.of(what + ", by an admin", new AccessWay(row, true, call));
	}

	void make(AccessWay way, String level, String endDate) throws Exception {
		way.call().make(way.isByAdmin() ? admin : owner, level, endDate);
	}

	/**
	 * Checks that a call is refused. Which exception and message depends on the
	 * call, and the tests of each call check them.
	 */
	void assertRefused(AccessWay way, String level, String endDate) {
		Exception refusal = assertThrows(Exception.class, () -> make(way, level, endDate));

		assertTrue(refusal instanceof IllegalArgumentException || refusal instanceof IllegalAccessException,
				String.valueOf(refusal));
	}

	/**
	 * Saves a change while something else happens between the save's check of the
	 * access and its write.
	 *
	 * @param save      the save
	 * @param meanwhile what happens during it, once
	 */
	static void makeWhile(Executable save, Executable meanwhile) {
		List<Executable> toHappen = new ArrayList<>(List.of(meanwhile));
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			// a save first asks for the time after its check and before its write; what
			// happens meanwhile may ask for it too
			utility.when(Utility::getCurrentSqlTimestampUTC).thenAnswer(call -> {
				if (!toHappen.isEmpty()) {
					toHappen.remove(0).execute();
				}
				return call.callRealMethod();
			});
			assertDoesNotThrow(save);
		}
		assertTrue(toHappen.isEmpty(), "Nothing happened during the save");
	}

	/** Makes a project, an engine and an insight in the project, owned by owner. */
	void createTargets(String projectId, String engineId, String insightId) {
		UnitTestSecurityAuthUtils.createProject(projectId, projectId, owner);
		UnitTestSecurityAuthUtils.createEngine(engineId, engineId, owner);
		UnitTestSecurityAuthUtils.createInsight(projectId, insightId, insightId, "grid");
		SecurityInsightUtils.addUserInsightCreator(owner, projectId, insightId);
	}

	/**
	 * Gives a person, a team and an app Read-Only access that never ends to a
	 * project and an engine, and the person and the team to an insight.
	 */
	void giveReadOnly(String userId, String groupId, String appId, String projectId, String engineId, String insightId)
			throws Exception {
		SecurityProjectUtils.addProjectUser(owner, userId, NATIVE, projectId, "READ_ONLY", null);
		SecurityEngineUtils.addEngineUser(owner, userId, NATIVE, engineId, "READ_ONLY", null, null);
		SecurityInsightUtils.addInsightUser(owner, userId, NATIVE, projectId, insightId, "READ_ONLY", null);
		SecurityGroupProjectUtils.addProjectGroupPermission(owner, groupId, CUSTOM, projectId, "READ_ONLY", null);
		SecurityGroupEngineUtils.addEngineGroupPermission(owner, groupId, CUSTOM, engineId, "READ_ONLY", null);
		SecurityGroupInsightsUtils.addInsightGroupPermission(owner, groupId, CUSTOM, projectId, insightId, "READ_ONLY",
				null);
		SecurityProjectUtils.setProjectDelegatedPermission(owner, appId, APP, projectId, "READ_ONLY", null);
		SecurityEngineUtils.setEngineDelegatedPermission(owner, appId, APP, engineId, "READ_ONLY", null);
	}

	/**
	 * Gives another person, team and app the same access, and the same person, team
	 * and app access to another project, engine and insight, so a call that writes
	 * too many rows is seen.
	 */
	void giveNeighborsAccess() throws Exception {
		UnitTestSecurityAuthUtils.createUser("neighbor", false);
		UnitTestSecurityAuthUtils.createGroup(admin, "otherteam", CUSTOM);
		UnitTestSecurityAuthUtils.createProject("otherapp", "other app", owner);
		createTargets("otherproject", "otherengine", "otherinsight");
		giveReadOnly("neighborid", "otherteam", "otherapp", PROJECT_ID, ENGINE_ID, INSIGHT_ID);
		giveReadOnly(PERSON_ID, TEAM_ID, APP_ID, "otherproject", "otherengine", "otherinsight");
	}

	/**
	 * Writes what a row holds, given long ago, without going through a save. What
	 * was cached about who can use what is read again after it.
	 */
	void setAccess(AccessRow row, Integer level, Timestamp endDate) throws Exception {
		int written = QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE " + row.table() + " SET PERMISSION=?, ENDDATE=?, DATEADDED=?" + row.where(), ps -> {
					ps.setObject(1, level, Types.INTEGER);
					ps.setTimestamp(2, endDate);
					ps.setTimestamp(3, GIVEN);
					row.bind(ps, 4);
				});
		assertEquals(1, written, row.toString());
		AccessChangeVersion.markChanged();
	}

	void deleteAccess(AccessRow row) throws Exception {
		assertEquals(1, QueryExecutionUtility.executeUpdate(securityDb, "DELETE FROM " + row.table() + row.where(),
				ps -> row.bind(ps, 1)), row.toString());
		AccessChangeVersion.markChanged();
	}

	/** Adds the row again when it is not there, for {@link #setAccess} to write. */
	void restoreAccess(AccessRow row) throws Exception {
		if (!read(row).isEmpty()) {
			return;
		}
		// each table names its subject's type and, for an insight, its project too
		Map<String, String> more = switch (row.table()) {
		case "GROUPPROJECTPERMISSION", "GROUPENGINEPERMISSION" -> Map.of("TYPE", CUSTOM);
		case "GROUPINSIGHTPERMISSION" -> Map.of("TYPE", CUSTOM, "PROJECTID", PROJECT_ID);
		case "USERINSIGHTPERMISSION" -> Map.of("TYPE", NATIVE, "PROJECTID", PROJECT_ID);
		case "ENGINE2ENGINEPERMISSION" ->
			Map.of("GRANTEEENGINETYPE", row.subjectId().equals(APP_ID) ? APP : VECTOR, "ENGINETYPE",
					row.targetId().equals(PROJECT_ID) ? APP : SecurityEngineUtils.getEngineType(ENGINE_ID).toString());
		default -> Map.of("TYPE", NATIVE);
		};
		List<String> columns = new ArrayList<>(more.keySet());
		QueryExecutionUtility
				.executeUpdate(securityDb,
						"INSERT INTO " + row.table() + " (" + row.subjectColumn() + ", " + row.targetColumn() + ", "
								+ String.join(", ", columns) + ") VALUES (?, ?" + ", ?".repeat(columns.size()) + ")",
						ps -> {
							int index = row.bind(ps, 1);
							for (String column : columns) {
								ps.setString(index++, more.get(column));
							}
						});
		AccessChangeVersion.markChanged();
	}

	/** Reads what each of the subject's rows holds; one row is expected. */
	List<Access> read(AccessRow row) throws Exception {
		return QueryExecutionUtility.queryList(securityDb,
				"SELECT PERMISSION, ENDDATE FROM " + row.table() + row.where(), ps -> row.bind(ps, 1),
				rs -> new Access(rs.getInt(1), rs.getTimestamp(2)));
	}

	/** Reads every column of the table's other rows, in a fixed order. */
	List<String> readOtherRows(AccessRow row) throws Exception {
		return QueryExecutionUtility.queryList(securityDb, "SELECT * FROM " + row.table() + " WHERE NOT ("
				+ row.subjectColumn() + "=? AND " + row.targetColumn() + "=?)", ps -> row.bind(ps, 1), rs -> {
					List<String> values = new ArrayList<>();
					for (int column = 1; column <= rs.getMetaData().getColumnCount(); column++) {
						values.add(rs.getString(column));
					}
					return values.toString();
				}).stream().sorted().toList();
	}

	/** Whether one of the rows has the id in one of its columns */
	static boolean names(List<Map<String, Object>> rows, String id) {
		return rows.stream().anyMatch(row -> row.containsValue(id));
	}

	/**
	 * Makes a list with the person's row, which has a level only when one is sent.
	 */
	static List<Map<String, String>> personRows(String level) {
		Map<String, String> row = new HashMap<>(Map.of("userid", PERSON_ID));
		if (level != null) {
			row.put("permission", level);
		}
		return List.of(row);
	}

	/**
	 * Makes a list with the person's row for an engine, which has a level and an
	 * end date only when they are sent.
	 */
	static List<Map<String, Object>> personEngineRows(String level, String endDate) {
		Map<String, Object> row = new HashMap<>(personRows(level).get(0));
		if (endDate != null) {
			row.put("endDate", endDate);
		}
		return List.of(row);
	}

	/**
	 * The id of a level, as the admin methods for teams take it, or null for none
	 */
	static Integer levelIdOrNull(String level) {
		return level == null || level.isBlank() ? null : AccessPermissionEnum.getLevelIdByNameOrReadOnly(level);
	}
}
