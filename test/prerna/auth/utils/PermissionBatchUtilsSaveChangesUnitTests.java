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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.io.connector.ms.MicrosoftGraphUserLookup;
import prerna.notifications.NotificationDbUtils;
import prerna.util.EmailUtility;
import prerna.util.NotificationConstants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * Checks the single and bulk permission methods that save their changes as
 * permission batches: the options that keep each method's behavior, and the
 * rules every method follows.
 */
class PermissionBatchUtilsSaveChangesUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String PROJECT_ID = "savedproject";
	private static final String ENGINE_ID = "savedengine";
	private static final String INSIGHT_ID = "savedinsight";
	/** An end date far off, and the same moment as the tables store it, in UTC */
	private static final String END_DATE = "2099-01-01T05:00:00+05:00";
	private static final Timestamp STORED_END_DATE = Timestamp.valueOf("2099-01-01 00:00:00");
	/** Another end date, for changing the first one */
	private static final String OTHER_END_DATE = "2098-06-30T12:00:00Z";
	private static final Timestamp STORED_OTHER_END_DATE = Timestamp.valueOf("2098-06-30 12:00:00");

	private static final GrantTable PROJECT_GRANTS = new GrantTable("PROJECTPERMISSION", "PROJECTID", PROJECT_ID);
	private static final GrantTable ENGINE_GRANTS = new GrantTable("ENGINEPERMISSION", "ENGINEID", ENGINE_ID);
	private static final GrantTable INSIGHT_GRANTS = new GrantTable("USERINSIGHTPERMISSION", "INSIGHTID", INSIGHT_ID);
	private static final List<GrantTable> EVERY_GRANT_TABLE = List.of(PROJECT_GRANTS, ENGINE_GRANTS, INSIGHT_GRANTS);

	private static final String TEAM_ID = "savedteam";
	private static final String CUSTOM = SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE;
	private static final List<GrantTable> EVERY_TEAM_GRANT_TABLE = List.of(
			new GrantTable("GROUPPROJECTPERMISSION", "PROJECTID", PROJECT_ID),
			new GrantTable("GROUPENGINEPERMISSION", "ENGINEID", ENGINE_ID),
			new GrantTable("GROUPINSIGHTPERMISSION", "INSIGHTID", INSIGHT_ID));

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private MockedStatic<MicrosoftGraphUserLookup> directory;

	private User admin;
	private User owner;
	private User reader;

	/**
	 * A person or team permission table and the project, engine or insight whose
	 * rows a test reads there.
	 */
	private record GrantTable(String table, String idColumn, String id) {
	}

	@BeforeEach
	void setup() throws Exception {
		directory = mockStatic(MicrosoftGraphUserLookup.class);
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));

		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createUser("editor", false);
		reader = UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createUser("stranger", false);

		UnitTestSecurityAuthUtils.createProject(PROJECT_ID, "saved project", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, PROJECT_ID, "ownerid", "OWNER");
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, PROJECT_ID, "editorid", "EDIT");
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, PROJECT_ID, "readerid", "READ_ONLY");
	}

	@AfterEach
	void cleanup() throws Exception {
		directory.close();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	///
	/// rules every method follows
	///

	@Test
	void unknownPeopleAreNotGivenAccess() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.addProjectUser(owner, "nobody", null, PROJECT_ID, "READ_ONLY", null));

		assertEquals("User nobody does not exist", e.getMessage());
	}

	@Test
	void aPersonListedTwiceIsRefused() {
		List<Map<String, String>> permissions = List.of(Map.of("userid", "strangerid", "permission", "READ_ONLY"),
				Map.of("userid", "strangerid", "permission", "EDIT"));

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.addProjectUserPermissions(owner, PROJECT_ID, permissions, null));

		assertEquals("The following users are listed more than once: strangerid", e.getMessage());
	}

	@Test
	void anAdminIsAnOrdinaryUserOutsideAdminMode() {
		User otherAdmin = UnitTestSecurityAuthUtils.createUser("otheradmin", true);

		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityProjectUtils
				.addProjectUser(otherAdmin, "strangerid", null, PROJECT_ID, "READ_ONLY", null));

		assertEquals("Insufficient privileges to modify this project's permissions.", e.getMessage());
	}

	@Test
	void aBlockedBulkChangeSavesNothing() throws Exception {
		List<Map<String, String>> requests = List.of(Map.of("userid", "readerid", "permission", "EDIT"),
				Map.of("userid", "strangerid", "permission", "EDIT"));

		assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.editProjectUserPermissions(owner, PROJECT_ID, requests, null));

		assertEquals(3, SecurityProjectUtils.getUserProjectPermission("readerid", null, PROJECT_ID));
	}

	///
	/// rows with no level
	///

	@Test
	void givingAccessReplacesARowWithNoLevelRatherThanAddingASecondRow() throws Exception {
		insertRowWithNoLevel("PROJECTPERMISSION", "PROJECTID", PROJECT_ID, "strangerid");

		SecurityProjectUtils.addProjectUser(owner, "strangerid", null, PROJECT_ID, "EDIT", null);

		assertEquals(1L,
				((Number) UnitTestGroupTables.queryValue(securityDb,
						"SELECT COUNT(*) FROM PROJECTPERMISSION WHERE USERID=? AND PROJECTID=?", "strangerid",
						PROJECT_ID)).longValue());
		assertEquals(2, SecurityProjectUtils.getUserProjectPermission("strangerid", null, PROJECT_ID));
	}

	///
	/// grants that have ended and are not removed yet
	///

	@Test
	void givingAccessOverAnEndedGrantReplacesItsRowRatherThanAddingASecondRow() throws Exception {
		UnitTestSecurityAuthUtils.endGrantYesterday("PROJECTPERMISSION", "PROJECTID", PROJECT_ID, "readerid");

		SecurityProjectUtils.addProjectUser(owner, "readerid", null, PROJECT_ID, "EDIT", null);

		assertEquals(1L, rowCount("PROJECTPERMISSION", "PROJECTID", PROJECT_ID, "readerid"));
		assertEquals(2, SecurityProjectUtils.getUserProjectPermission("readerid", null, PROJECT_ID));
		// the row has the new grant's end date, none here
		assertNull(UnitTestGroupTables.queryValue(securityDb,
				"SELECT ENDDATE FROM PROJECTPERMISSION WHERE USERID=? AND PROJECTID=?", "readerid", PROJECT_ID));
	}

	@Test
	void aGrantInEffectIsStillAccessBesideOneThatHasEnded() throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO PROJECTPERMISSION (USERID, TYPE, PROJECTID, PERMISSION, ENDDATE) VALUES (?,?,?,?,?)",
				ps -> {
					ps.setString(1, "readerid");
					ps.setString(2, AuthProvider.NATIVE.getLabel());
					ps.setString(3, PROJECT_ID);
					ps.setInt(4, 2);
					ps.setTimestamp(5, Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC).minusDays(1)));
				});

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.addProjectUser(owner, "readerid", null, PROJECT_ID, "EDIT", null));

		assertEquals("This user already has access to this project. Please edit the existing permission level.",
				e.getMessage());
		assertEquals(3, SecurityProjectUtils.getUserProjectPermission("readerid", null, PROJECT_ID));
	}

	@Test
	void grantingEveryEngineIncludesTheOnesWhoseGrantHasEnded() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "strangerid", ENGINE_ID, "EDIT");
		UnitTestSecurityAuthUtils.endGrantYesterday("ENGINEPERMISSION", "ENGINEID", ENGINE_ID, "strangerid");

		SecurityAdminUtils.getInstance(admin).grantAllEngines("strangerid", null, "READ_ONLY", true, null, admin, null);

		assertEquals(1L, rowCount("ENGINEPERMISSION", "ENGINEID", ENGINE_ID, "strangerid"));
		assertEquals(3, SecurityEngineUtils.getUserEnginePermission("strangerid", null, ENGINE_ID));
	}

	@Test
	void onlyAnOwnerGivesAccessOverAnEndedGrantWhoseLimitIsStillDefined() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", IEngine.CATALOG_TYPE.MODEL, admin);
		User editor = UnitTestSecurityAuthUtils.createUser("modeleditor", false);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "modeleditorid", ENGINE_ID, "EDIT");
		SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null, tokensADay(500));
		UnitTestSecurityAuthUtils.endGrantYesterday("ENGINEPERMISSION", "ENGINEID", ENGINE_ID, "strangerid");

		IllegalAccessException refused = assertThrows(IllegalAccessException.class, () -> SecurityEngineUtils
				.addEngineUser(editor, "strangerid", null, ENGINE_ID, "READ_ONLY", null, null));
		assertEquals("Only owners can set usage limits", refused.getMessage());
		assertEquals(500L, usageLimit("strangerid").getRules().get(0).getAmount());

		// the owner's add gives no limit, so the ended grant's limit goes
		SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null, null);
		assertEquals(3, SecurityEngineUtils.getUserEnginePermission("strangerid", null, ENGINE_ID));
		assertNull(usageLimit("strangerid"));
	}

	@Test
	void approvingARequestOverAnEndedGrantChangesItsRowAndKeepsItsLimit() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", IEngine.CATALOG_TYPE.MODEL, admin);
		SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null, tokensADay(500));
		UnitTestSecurityAuthUtils.endGrantYesterday("ENGINEPERMISSION", "ENGINEID", ENGINE_ID, "strangerid");

		SecurityEngineUtils.approveEngineUserAccessRequests(admin, ENGINE_ID,
				List.of(Map.of("requestid", "request", "userid", "strangerid", "type", "NATIVE", "permission", "EDIT")),
				null);

		assertEquals(1L, rowCount("ENGINEPERMISSION", "ENGINEID", ENGINE_ID, "strangerid"));
		assertEquals(2, SecurityEngineUtils.getUserEnginePermission("strangerid", null, ENGINE_ID));
		assertEquals(500L, usageLimit("strangerid").getRules().get(0).getAmount());
		// the date it ended goes, or the approval would give no access
		assertNull(endDateOf(ENGINE_GRANTS, "strangerid"));
	}

	@Test
	void givingAccessOverAnEndedGrantRemovedDuringTheSaveAddsItsRow() throws Exception {
		giveStrangerReadOnlyEverywhere(null);

		assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(PROJECT_GRANTS,
				() -> SecurityProjectUtils.addProjectUser(admin, "strangerid", null, PROJECT_ID, "EDIT", null));
		assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(ENGINE_GRANTS,
				() -> SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "EDIT", null, null));
		assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(INSIGHT_GRANTS, () -> SecurityInsightUtils
				.addInsightUser(admin, "strangerid", null, PROJECT_ID, INSIGHT_ID, "EDIT", null));
	}

	@Test
	void approvingARequestOverAnEndedGrantRemovedDuringTheSaveAddsItsRow() throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		List<Map<String, String>> requests = List.of(editorRequest("strangerid"));

		assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(PROJECT_GRANTS,
				() -> SecurityProjectUtils.approveProjectUserAccessRequests(admin, PROJECT_ID, requests, null));
		assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(ENGINE_GRANTS,
				() -> SecurityEngineUtils.approveEngineUserAccessRequests(admin, ENGINE_ID, requests, null));
		assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(INSIGHT_GRANTS, () -> SecurityInsightUtils
				.approveInsightUserAccessRequests(admin, PROJECT_ID, INSIGHT_ID, requests, null));
	}

	///
	/// leaving a project
	///

	@Test
	void anyoneCanLeaveAProjectAndTheirInsightRightsGoWithIt() throws Exception {
		UnitTestSecurityAuthUtils.createInsight(PROJECT_ID, INSIGHT_ID, "saved insight", "grid");
		SecurityInsightUtils.addInsightUser(owner, "readerid", null, PROJECT_ID, INSIGHT_ID, "READ_ONLY", null);

		SecurityProjectUtils.removeProjectUser(reader, "readerid", null, PROJECT_ID);

		assertNull(SecurityProjectUtils.getUserProjectPermission("readerid", null, PROJECT_ID));
		assertTrue(SecurityInsightUtils
				.getUserInsightPermissions(List.of(Pair.with("readerid", (String) null)), PROJECT_ID, INSIGHT_ID)
				.isEmpty());
	}

	@Test
	void aReaderCannotTakeAwaySomeoneElsesAccess() {
		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.removeProjectUser(reader, "editorid", null, PROJECT_ID));

		assertEquals("Insufficient privileges to modify this project's permissions.", e.getMessage());
	}

	@Test
	void removingManyPeopleKeepsTheirInsightPermissions() throws Exception {
		UnitTestSecurityAuthUtils.createInsight(PROJECT_ID, INSIGHT_ID, "saved insight", "grid");
		SecurityInsightUtils.addInsightUser(owner, "readerid", null, PROJECT_ID, INSIGHT_ID, "READ_ONLY", null);

		SecurityProjectUtils.removeProjectUsers(owner, List.of(Pair.with("readerid", (String) null)), PROJECT_ID);

		assertNull(SecurityProjectUtils.getUserProjectPermission("readerid", null, PROJECT_ID));
		assertEquals(3, SecurityInsightUtils
				.getUserInsightPermissions(List.of(Pair.with("readerid", (String) null)), PROJECT_ID, INSIGHT_ID)
				.get(Pair.with("readerid", (String) null)));
	}

	///
	/// model usage limits
	///

	@Test
	void theEngineMethodsStoreLimitsOfZeroAsNoLimitDefined() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", IEngine.CATALOG_TYPE.MODEL, admin);

		SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null, tokensADay(0));
		SecurityEngineUtils.addEngineUserPermissions(admin, ENGINE_ID,
				List.of(Map.of("userid", "readerid", "permission", "READ_ONLY", "usageLimit",
						"{\"rules\": [{\"metric\": \"TOKENS\", \"amount\": 0, \"window\": \"DAY\", "
								+ "\"counts\": \"EACH_PERSON\"}]}")));

		assertNull(usageLimit("strangerid"));
		assertNull(usageLimit("readerid"));
	}

	@Test
	void changingEveryoneOnAnEngineKeepsTheirLimits() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", IEngine.CATALOG_TYPE.MODEL, admin);
		SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null, tokensADay(500));

		SecurityAdminUtils.getInstance(admin).updateEngineUserPermissions(ENGINE_ID, "EDIT", admin, null);

		assertEquals(2,
				SecurityUserEngineUtils
						.getUserEnginePermissions(List.of(Pair.with("strangerid", (String) null)), ENGINE_ID)
						.get(Pair.with("strangerid", (String) null)));
		assertEquals(500L, usageLimit("strangerid").getRules().get(0).getAmount());
	}

	@Test
	void approvingARequestKeepsTheLimit() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", IEngine.CATALOG_TYPE.MODEL, admin);
		SecurityEngineUtils.addEngineUser(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null, tokensADay(500));

		SecurityEngineUtils.approveEngineUserAccessRequests(admin, ENGINE_ID,
				List.of(Map.of("requestid", "request", "userid", "strangerid", "type", "NATIVE", "permission", "EDIT")),
				null);

		assertEquals(2,
				SecurityUserEngineUtils
						.getUserEnginePermissions(List.of(Pair.with("strangerid", (String) null)), ENGINE_ID)
						.get(Pair.with("strangerid", (String) null)));
		assertEquals(500L, usageLimit("strangerid").getRules().get(0).getAmount());
	}

	@Test
	void anEditorCannotChangeALimit() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", IEngine.CATALOG_TYPE.MODEL, admin);
		User editor = UnitTestSecurityAuthUtils.createUser("modeleditor", false);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "modeleditorid", ENGINE_ID, "EDIT");
		SecurityEngineUtils.addEngineUser(admin, "editorid", null, ENGINE_ID, "EDIT", null, tokensADay(500));
		SecurityEngineUtils.addEngineUser(admin, "readerid", null, ENGINE_ID, "READ_ONLY", null, tokensADay(500));

		IllegalAccessException refused = assertThrows(IllegalAccessException.class, () -> SecurityEngineUtils
				.editEngineUserPermission(editor, "editorid", "NATIVE", ENGINE_ID, "EDIT", null, tokensADay(900)));
		assertEquals("Only owners can set usage limits", refused.getMessage());
		// a Read-Only person's limit too
		assertThrows(IllegalAccessException.class, () -> SecurityEngineUtils.editEngineUserPermission(editor,
				"readerid", "NATIVE", ENGINE_ID, "READ_ONLY", null, tokensADay(900)));
		assertEquals(500L, usageLimit("editorid").getRules().get(0).getAmount());
		assertEquals(500L, usageLimit("readerid").getRules().get(0).getAmount());
		// the limit sent back as it was read, or a change of level only, leaves it as
		// it is
		SecurityEngineUtils.editEngineUserPermission(editor, "editorid", "NATIVE", ENGINE_ID, "READ_ONLY", null,
				tokensADay(500));
		SecurityEngineUtils.editEngineUserPermission(editor, "readerid", "NATIVE", ENGINE_ID, "EDIT", null);

		assertEquals(500L, usageLimit("editorid").getRules().get(0).getAmount());
		assertEquals(500L, usageLimit("readerid").getRules().get(0).getAmount());
	}

	///
	/// the methods that change everyone or everything
	///

	@Test
	void grantingEveryEngineOfATypeGivesOnlyThatType() throws Exception {
		UnitTestSecurityAuthUtils.createEngine("database", "a database", IEngine.CATALOG_TYPE.DATABASE, admin);
		UnitTestSecurityAuthUtils.createEngine("model", "a model", IEngine.CATALOG_TYPE.MODEL, admin);

		SecurityAdminUtils.getInstance(admin).grantAllEngines("strangerid", null, "READ_ONLY", true, List.of("MODEL"),
				admin, null);

		assertEquals(3,
				SecurityUserEngineUtils
						.getUserEnginePermissions(List.of(Pair.with("strangerid", (String) null)), "model")
						.get(Pair.with("strangerid", (String) null)));
		assertTrue(SecurityUserEngineUtils
				.getUserEnginePermissions(List.of(Pair.with("strangerid", (String) null)), "database").isEmpty());
	}

	@Test
	void changingEveryoneWithNoEndDateKeepsTheOneEachPersonHas() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		SecurityEngineUtils.addEngineUser(admin, "readerid", null, ENGINE_ID, "READ_ONLY", null, null);

		changeEveryone("EDIT", null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}
		// someone whose access never ends still has no end date
		assertEquals(2, levelOf(ENGINE_GRANTS, "readerid"));
		assertNull(endDateOf(ENGINE_GRANTS, "readerid"));
	}

	@Test
	void changingEveryoneWithAnEndDateGivesItToEachPerson() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		SecurityEngineUtils.addEngineUser(admin, "readerid", null, ENGINE_ID, "READ_ONLY", null, null);

		changeEveryone("EDIT", OTHER_END_DATE);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_OTHER_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}
		assertEquals(STORED_OTHER_END_DATE, endDateOf(ENGINE_GRANTS, "readerid"));
	}

	@Test
	void changingEveryoneLeavesAGrantThatHasEndedAsItIs() throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		endStrangersGrantsYesterday();
		Timestamp now = Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC));

		// an end date given to everyone must not bring the ended access back
		changeEveryone("EDIT", END_DATE);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(3, levelOf(grants, "strangerid"), grants.table());
			assertTrue(endDateOf(grants, "strangerid").before(now), grants.table());
		}
	}

	@Test
	void changingEveryoneToAnEndDateThatCannotBeReadSavesNothing() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);

		// a date with no time and no zone does not say when the access ends
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecurityAdminUtils
				.getInstance(admin).updateEngineUserPermissions(ENGINE_ID, "EDIT", admin, "2098-06-30"));

		assertEquals("The end date 2098-06-30 is not a valid date", e.getMessage());
		assertEquals(3, levelOf(ENGINE_GRANTS, "strangerid"));
		assertEquals(STORED_END_DATE, endDateOf(ENGINE_GRANTS, "strangerid"));
	}

	@Test
	void addingEveryoneKeepsEndDatesAndGivesTheOthersAccessThatNeverEnds() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		UnitTestSecurityAuthUtils.createUser("newcomer", false);

		addEveryone("EDIT", null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
			assertEquals(2, levelOf(grants, "newcomerid"), grants.table());
			assertNull(endDateOf(grants, "newcomerid"), grants.table());
		}
	}

	@Test
	void addingEveryoneWithAnEndDateGivesItToEachPerson() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		UnitTestSecurityAuthUtils.createUser("newcomer", false);

		addEveryone("EDIT", OTHER_END_DATE);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(STORED_OTHER_END_DATE, endDateOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_OTHER_END_DATE, endDateOf(grants, "newcomerid"), grants.table());
		}
	}

	@Test
	void addingEveryoneIncludesSomeoneWhoseGrantHasEnded() throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		endStrangersGrantsYesterday();

		addEveryone("EDIT", null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(1L, rowCount(grants.table(), grants.idColumn(), grants.id(), "strangerid"), grants.table());
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			// the ended date is gone, so the access is in effect
			assertNull(endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@Test
	void givingAccessToEveryoneWithoutItIncludesSomeoneWhoseGrantHasEnded() throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		endStrangersGrantsYesterday();
		SecurityAdminUtils utils = SecurityAdminUtils.getInstance(admin);

		utils.grantNewUsersProjectAccess(PROJECT_ID, "EDIT", admin, END_DATE);
		utils.grantNewUsersEngineAccess(ENGINE_ID, "EDIT", admin, END_DATE);
		utils.grantNewUsersInsightAccess(PROJECT_ID, INSIGHT_ID, "EDIT", admin, END_DATE);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(1L, rowCount(grants.table(), grants.idColumn(), grants.id(), "strangerid"), grants.table());
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}
		// someone with access already is not part of it
		assertEquals(3, levelOf(PROJECT_GRANTS, "readerid"));
	}

	@Test
	void aPersonWhoseGrantHasEndedIsListedAmongThePeopleWithoutAccess() throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		SecurityAdminUtils utils = SecurityAdminUtils.getInstance(admin);
		assertFalse(ids(utils.getProjectUsersNoCredentials(PROJECT_ID, null, -1, -1)).contains("strangerid"));

		endStrangersGrantsYesterday();

		assertTrue(ids(utils.getProjectUsersNoCredentials(PROJECT_ID, null, -1, -1)).contains("strangerid"));
		assertTrue(ids(utils.getEngineUsersNoCredentials(ENGINE_ID, null, -1, -1)).contains("strangerid"));
		assertTrue(
				ids(utils.getInsightUsersNoCredentials(PROJECT_ID, INSIGHT_ID, null, -1, -1)).contains("strangerid"));
		// and in the list the project's own people see
		List<String> withoutAccess = ids(
				SecurityProjectUtils.getProjectUsersNoCredentials(owner, PROJECT_ID, null, -1, -1));
		assertTrue(withoutAccess.contains("strangerid"));
		assertFalse(withoutAccess.contains("readerid"));
	}

	@Test
	void changingAllOfAPersonsGrantsKeepsTheirEndDatesUnlessOneIsGiven() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);

		changeAllOfStrangersGrants("EDIT", null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}

		changeAllOfStrangersGrants("READ_ONLY", OTHER_END_DATE);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(3, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_OTHER_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}
	}

	///
	/// the methods that edit one person or a list of people
	///

	/**
	 * One way to edit a person's access to the project, the engine and the insight.
	 */
	@FunctionalInterface
	interface AccessEdit {
		/**
		 * Gives stranger the level everywhere.
		 *
		 * @param endDate when the access ends, blank for never, or null to keep the end
		 *                date stranger has
		 */
		void giveStranger(User editor, String level, String endDate) throws Exception;
	}

	static Stream<Named<AccessEdit>> accessEdits() {
		return Stream.of(Named.of("one person, by an admin", (editor, level, endDate) -> {
			SecurityAdminUtils utils = SecurityAdminUtils.getInstance(editor);
			utils.editProjectUserPermission("strangerid", null, PROJECT_ID, level, editor, endDate);
			utils.editEngineUserPermission("strangerid", null, ENGINE_ID, level, editor, endDate);
			utils.editInsightUserPermission("strangerid", null, PROJECT_ID, INSIGHT_ID, level, editor, endDate);
		}), Named.of("a list of people, by an admin", (editor, level, endDate) -> {
			SecurityAdminUtils utils = SecurityAdminUtils.getInstance(editor);
			utils.editProjectUserPermissions(PROJECT_ID, strangerRows(level), editor, endDate);
			utils.editEngineUserPermissions(ENGINE_ID, strangerEngineRows(level, endDate), editor);
			utils.editInsightUserPermissions(PROJECT_ID, INSIGHT_ID, strangerRows(level), editor, endDate);
		}), Named.of("one person, by an owner", (editor, level, endDate) -> {
			SecurityProjectUtils.editProjectUserPermission(editor, "strangerid", null, PROJECT_ID, level, endDate);
			SecurityEngineUtils.editEngineUserPermission(editor, "strangerid", null, ENGINE_ID, level, endDate);
			SecurityInsightUtils.editInsightUserPermission(editor, "strangerid", null, PROJECT_ID, INSIGHT_ID, level,
					endDate);
		}), Named.of("a list of people, by an owner", (editor, level, endDate) -> {
			SecurityProjectUtils.editProjectUserPermissions(editor, PROJECT_ID, strangerRows(level), endDate);
			SecurityEngineUtils.editEngineUserPermissions(editor, ENGINE_ID, strangerEngineRows(level, endDate));
			SecurityInsightUtils.editInsightUserPermissions(editor, PROJECT_ID, INSIGHT_ID, strangerRows(level),
					endDate);
		}));
	}

	@ParameterizedTest
	@MethodSource("accessEdits")
	void anEditWithNoEndDateKeepsTheOneThePersonHas(AccessEdit edit) throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);

		edit.giveStranger(admin, "EDIT", null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@ParameterizedTest
	@MethodSource("accessEdits")
	void anEditWithABlankEndDateRemovesTheOneThePersonHas(AccessEdit edit) throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);

		edit.giveStranger(admin, "READ_ONLY", "");

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(3, levelOf(grants, "strangerid"), grants.table());
			assertNull(endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@ParameterizedTest
	@MethodSource("accessEdits")
	void anEditWithAnEndDateGivesItToThePerson(AccessEdit edit) throws Exception {
		giveStrangerReadOnlyEverywhere(null);

		edit.giveStranger(admin, "READ_ONLY", END_DATE);
		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}

		edit.giveStranger(admin, "READ_ONLY", OTHER_END_DATE);
		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(STORED_OTHER_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@ParameterizedTest
	@MethodSource("accessEdits")
	void anEditOfAccessThatHasEndedNeedsAnEndDateOrABlankOne(AccessEdit edit) throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		endStrangersGrantsYesterday();

		// the type of exception differs by way, and each one says the person has none
		Exception refused = assertThrows(Exception.class, () -> edit.giveStranger(admin, "EDIT", null));
		assertTrue(refused.getMessage().contains("not currently have access to the project"), refused.getMessage());
		assertEquals(3, levelOf(PROJECT_GRANTS, "strangerid"));

		edit.giveStranger(admin, "EDIT", "");
		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertNull(endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@Test
	void aPersonIsToldWhenTheirAccessEndsAndWhenThatChanges() throws Exception {
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);

			// given access for a while
			SecurityProjectUtils.addProjectUserPermissions(admin, PROJECT_ID, strangerRows("READ_ONLY"), END_DATE);
			verifyTold(notifications, NotificationConstants.Type.USER_ADDITION, null, "READ_ONLY", "2099-01-01T00:00Z");

			// a level alone keeps the end date, and the message still says it
			SecurityProjectUtils.editProjectUserPermissions(admin, PROJECT_ID, strangerRows("EDIT"), null);
			verifyTold(notifications, NotificationConstants.Type.PERMISSION_CHANGE, "READ_ONLY", "EDIT",
					"2099-01-01T00:00Z");

			// an end date alone, moved and then removed
			List<Map<String, String>> noLevel = List.of(Map.of("userid", "strangerid"));
			SecurityProjectUtils.editProjectUserPermissions(admin, PROJECT_ID, noLevel, OTHER_END_DATE);
			verifyTold(notifications, NotificationConstants.Type.END_DATE_CHANGE, "EDIT", "EDIT", "2098-06-30T12:00Z");
			SecurityProjectUtils.editProjectUserPermissions(admin, PROJECT_ID, noLevel, "");
			verifyTold(notifications, NotificationConstants.Type.END_DATE_CHANGE, "EDIT", "EDIT", "");

			// becoming an Author removes the end date
			SecurityProjectUtils.editProjectUserPermissions(admin, PROJECT_ID, noLevel, END_DATE);
			notifications.clearInvocations();
			SecurityProjectUtils.editProjectUserPermissions(admin, PROJECT_ID, strangerRows("OWNER"), null);
			verifyTold(notifications, NotificationConstants.Type.PERMISSION_CHANGE, "EDIT", "OWNER", "");
			notifications.verifyNoMoreInteractions();
		}
	}

	@Test
	void aPersonIsNotToldOfAChangeThatLeavesTheirAccessAsItIs() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);

			// the same level, and the same end date written in another zone
			SecurityProjectUtils.editProjectUserPermissions(admin, PROJECT_ID, strangerRows("READ_ONLY"),
					"2099-01-01T00:00:00Z");
			SecurityEngineUtils.editEngineUserPermission(admin, "strangerid", null, ENGINE_ID, "READ_ONLY", null);

			notifications.verifyNoInteractions();
		}
	}

	/** Checks what stranger was last told about the project. */
	private void verifyTold(MockedStatic<NotificationDbUtils> notifications, String type, String previousLevel,
			String level, String endDate) {
		notifications.verify(() -> NotificationDbUtils.createNotification(eq(admin), eq("strangerid"), any(),
				eq(PROJECT_ID), eq(type), any(), any(), eq(previousLevel), eq(level), eq(endDate), any()));
		notifications.clearInvocations();
	}

	@Test
	void anEngineRowWithANullEndDateRemovesTheOneThePersonHas() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		Map<String, Object> row = new HashMap<>(Map.of("userid", "strangerid", "permission", "EDIT"));
		row.put("endDate", null);

		SecurityEngineUtils.editEngineUserPermissions(admin, ENGINE_ID, List.of(row));

		assertEquals(2, levelOf(ENGINE_GRANTS, "strangerid"));
		assertNull(endDateOf(ENGINE_GRANTS, "strangerid"));
	}

	/**
	 * One way to edit a team's access to the project, the engine and the insight.
	 */
	@FunctionalInterface
	interface TeamAccessEdit {
		/**
		 * Gives the team the level everywhere.
		 *
		 * @param endDate when the access ends, blank for never, or null to keep the end
		 *                date the team has
		 */
		void giveTeam(User editor, String level, String endDate) throws Exception;
	}

	static Stream<Named<TeamAccessEdit>> teamAccessEdits() {
		return Stream.of(Named.<TeamAccessEdit>of("by an admin", (editor, level, endDate) -> {
			AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(editor);
			int levelId = AccessPermissionEnum.getLevelIdByNameOrReadOnly(level);
			groups.editGroupProjectPermission(editor, TEAM_ID, CUSTOM, PROJECT_ID, levelId, endDate);
			groups.editGroupEnginePermission(editor, TEAM_ID, CUSTOM, ENGINE_ID, levelId, endDate);
			// admins have no method of their own for a team's access to an insight
			SecurityGroupInsightsUtils.editInsightGroupPermission(editor, TEAM_ID, CUSTOM, PROJECT_ID, INSIGHT_ID,
					level, endDate);
		}), Named.<TeamAccessEdit>of("by an owner", (editor, level, endDate) -> {
			SecurityGroupProjectUtils.editProjectGroupPermission(editor, TEAM_ID, CUSTOM, PROJECT_ID, level, endDate);
			SecurityGroupEngineUtils.editDatabaseGroupPermission(editor, TEAM_ID, CUSTOM, ENGINE_ID, level, endDate);
			SecurityGroupInsightsUtils.editInsightGroupPermission(editor, TEAM_ID, CUSTOM, PROJECT_ID, INSIGHT_ID,
					level, endDate);
		}));
	}

	@ParameterizedTest
	@MethodSource("teamAccessEdits")
	void aTeamEditWithNoEndDateKeepsTheOneTheTeamHas(TeamAccessEdit edit) throws Exception {
		giveTeamReadOnlyEverywhere(END_DATE);

		edit.giveTeam(admin, "EDIT", null);

		for (GrantTable grants : EVERY_TEAM_GRANT_TABLE) {
			assertEquals(2, teamLevelOf(grants), grants.table());
			assertEquals(STORED_END_DATE, teamEndDateOf(grants), grants.table());
		}
	}

	@ParameterizedTest
	@MethodSource("teamAccessEdits")
	void aTeamEditAtTheSameLevelSetsTheEndDateItGivesAndABlankOneRemovesIt(TeamAccessEdit edit) throws Exception {
		giveTeamReadOnlyEverywhere(END_DATE);

		edit.giveTeam(admin, "READ_ONLY", OTHER_END_DATE);
		for (GrantTable grants : EVERY_TEAM_GRANT_TABLE) {
			assertEquals(3, teamLevelOf(grants), grants.table());
			assertEquals(STORED_OTHER_END_DATE, teamEndDateOf(grants), grants.table());
		}

		edit.giveTeam(admin, "READ_ONLY", "");
		for (GrantTable grants : EVERY_TEAM_GRANT_TABLE) {
			assertEquals(3, teamLevelOf(grants), grants.table());
			assertNull(teamEndDateOf(grants), grants.table());
		}
	}

	@Test
	void anAdminGivingATeamTheLevelItHasAndNoEndDateIsRefused() throws Exception {
		giveTeamReadOnlyEverywhere(END_DATE);
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);

		assertThrows(IllegalArgumentException.class,
				() -> groups.editGroupProjectPermission(admin, TEAM_ID, CUSTOM, PROJECT_ID, 3, null));
		assertThrows(IllegalArgumentException.class,
				() -> groups.editGroupEnginePermission(admin, TEAM_ID, CUSTOM, ENGINE_ID, 3, null));

		for (GrantTable grants : EVERY_TEAM_GRANT_TABLE) {
			assertEquals(STORED_END_DATE, teamEndDateOf(grants), grants.table());
		}
	}

	/**
	 * One way to approve a request for access to the project, the engine and the
	 * insight
	 */
	@FunctionalInterface
	interface AccessApproval {
		/**
		 * Approves a request of each person for Editor on the project, the engine and
		 * the insight.
		 *
		 * @param approver the user approving
		 * @param requests the requests
		 * @param endDate  the end date the approval gives, or null for none given
		 */
		void approveEverywhere(User approver, List<Map<String, String>> requests, String endDate) throws Exception;
	}

	static Stream<Named<AccessApproval>> accessApprovals() {
		return Stream.of(Named.<AccessApproval>of("an owner", (approver, requests, endDate) -> {
			SecurityProjectUtils.approveProjectUserAccessRequests(approver, PROJECT_ID, requests, endDate);
			SecurityEngineUtils.approveEngineUserAccessRequests(approver, ENGINE_ID, requests, endDate);
			SecurityInsightUtils.approveInsightUserAccessRequests(approver, PROJECT_ID, INSIGHT_ID, requests, endDate);
		}), Named.<AccessApproval>of("an admin", (approver, requests, endDate) -> {
			SecurityAdminUtils utils = SecurityAdminUtils.getInstance(approver);
			List<Map<String, Object>> rows = requests.stream().<Map<String, Object>>map(HashMap::new).toList();
			utils.approveProjectUserAccessRequests("adminid", "NATIVE", PROJECT_ID, rows, endDate);
			utils.approveEngineUserAccessRequests("adminid", "NATIVE", ENGINE_ID, rows, endDate);
			utils.approveInsightUserAccessRequests("adminid", "NATIVE", PROJECT_ID, INSIGHT_ID, rows, endDate);
		}));
	}

	@ParameterizedTest
	@MethodSource("accessApprovals")
	void anApprovalWithNoEndDateKeepsTheOneThePersonHas(AccessApproval approval) throws Exception {
		UnitTestSecurityAuthUtils.createUser("newcomer", false);
		giveStrangerReadOnlyEverywhere(END_DATE);

		approval.approveEverywhere(admin, List.of(editorRequest("strangerid"), editorRequest("newcomerid")), null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertEquals(STORED_END_DATE, endDateOf(grants, "strangerid"), grants.table());
			// someone with no access yet has no end date to keep
			assertEquals(2, levelOf(grants, "newcomerid"), grants.table());
			assertNull(endDateOf(grants, "newcomerid"), grants.table());
		}
	}

	@ParameterizedTest
	@MethodSource("accessApprovals")
	void anApprovalSetsTheEndDateItGivesAndABlankOneRemovesIt(AccessApproval approval) throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);

		approval.approveEverywhere(admin, List.of(editorRequest("strangerid")), OTHER_END_DATE);
		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(STORED_OTHER_END_DATE, endDateOf(grants, "strangerid"), grants.table());
		}

		approval.approveEverywhere(admin, List.of(editorRequest("strangerid")), "");
		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertNull(endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@ParameterizedTest
	@MethodSource("accessApprovals")
	void anApprovalOverAnEndedGrantGivesAccessThatNeverEnds(AccessApproval approval) throws Exception {
		giveStrangerReadOnlyEverywhere(null);
		endStrangersGrantsYesterday();

		approval.approveEverywhere(admin, List.of(editorRequest("strangerid")), null);

		for (GrantTable grants : EVERY_GRANT_TABLE) {
			assertEquals(2, levelOf(grants, "strangerid"), grants.table());
			assertNull(endDateOf(grants, "strangerid"), grants.table());
		}
	}

	@Test
	void anApprovalTellsThePersonWhenTheirAccessEnds() throws Exception {
		giveStrangerReadOnlyEverywhere(END_DATE);
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var notifications = mockStatic(NotificationDbUtils.class);
				var emails = mockStatic(EmailUtility.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);
			List<Map<String, String>> requests = List.of(editorRequest("strangerid"));

			// the approval gives no end date, so they keep the one they have
			SecurityProjectUtils.approveProjectUserAccessRequests(admin, PROJECT_ID, requests, null);
			SecurityEngineUtils.approveEngineUserAccessRequests(admin, ENGINE_ID, requests, OTHER_END_DATE);

			String kept = "2099-01-01T00:00Z";
			String given = "2098-06-30T12:00Z";
			notifications.verify(() -> NotificationDbUtils.createNotification(eq(admin), eq("strangerid"), any(),
					eq(PROJECT_ID), eq(NotificationConstants.Type.REQUEST_APPROVAL), any(), any(), any(), eq("EDIT"),
					eq(kept), any()));
			notifications.verify(() -> NotificationDbUtils.createNotification(eq(admin), eq("strangerid"), any(),
					eq(ENGINE_ID), eq(NotificationConstants.Type.REQUEST_APPROVAL), any(), any(), any(), eq("EDIT"),
					eq(given), any()));
			emails.verify(() -> EmailUtility.sendAccessRequestApprovalEmailNotification(eq(admin), eq("strangerid"),
					any(), eq(PROJECT_ID), eq("EDIT"), eq(kept), eq(EmailUtility.RESOURCE_TYPE.PROJECT)));
			emails.verify(() -> EmailUtility.sendAccessRequestApprovalEmailNotification(eq(admin), eq("strangerid"),
					any(), eq(ENGINE_ID), eq("EDIT"), eq(given), eq(EmailUtility.RESOURCE_TYPE.ENGINE)));
		}
	}

	@Test
	void anAdminAddingPeopleToAProjectGivesThemTheEndDateSentUnlessTheirsIsNamed() throws Exception {
		UnitTestSecurityAuthUtils.createUser("newcomer", false);

		SecurityAdminUtils.getInstance(admin).addProjectUserPermissions(PROJECT_ID,
				List.of(Map.of("userid", "strangerid", "permission", "READ_ONLY"),
						Map.of("userid", "newcomerid", "permission", "READ_ONLY", "endDate", OTHER_END_DATE)),
				admin, END_DATE);

		assertEquals(STORED_END_DATE, endDateOf(PROJECT_GRANTS, "strangerid"));
		assertEquals(STORED_OTHER_END_DATE, endDateOf(PROJECT_GRANTS, "newcomerid"));
	}

	@Test
	void manyChangesAreSavedInOneSave() throws Exception {
		List<PermissionChange> changes = List.of(
				PermissionChange.add(PermissionSubject.ofUser("strangerid", null),
						new PermissionGrant("READ_ONLY", null)),
				PermissionChange.change(PermissionSubject.ofUser("readerid", null), new PermissionGrant("EDIT", null)));

		PermissionBatchUtils.saveChangesNoCheckedException(admin, PermissionTargetResource.project(PROJECT_ID), changes,
				PermissionBatchOptions.adminMode(), new PermissionErrorRules());

		assertEquals(3, SecurityProjectUtils.getUserProjectPermission("strangerid", null, PROJECT_ID));
		assertEquals(2, SecurityProjectUtils.getUserProjectPermission("readerid", null, PROJECT_ID));
	}

	///
	/// helpers
	///

	private void insertRowWithNoLevel(String table, String idColumn, String id, String userId) throws Exception {
		try (Connection conn = securityDb.getConnection();
				PreparedStatement ps = conn.prepareStatement(
						"INSERT INTO " + table + " (USERID, TYPE, " + idColumn + ", PERMISSION) VALUES (?,?,?,NULL)")) {
			ps.setString(1, userId);
			ps.setString(2, AuthProvider.NATIVE.getLabel());
			ps.setString(3, id);
			ps.execute();
			if (!conn.getAutoCommit()) {
				conn.commit();
			}
		}
	}

	private long rowCount(String table, String idColumn, String id, String userId) throws Exception {
		return ((Number) UnitTestGroupTables.queryValue(securityDb,
				"SELECT COUNT(*) FROM " + table + " WHERE USERID=? AND " + idColumn + "=?", userId, id)).longValue();
	}

	/**
	 * Makes the engine and the insight, which admin owns, and gives stranger
	 * Read-Only access to them and to the project.
	 *
	 * @param endDate when the access ends, or null for never
	 */
	private void giveStrangerReadOnlyEverywhere(String endDate) {
		createEngineAndInsight();
		SecurityAdminUtils utils = SecurityAdminUtils.getInstance(admin);
		utils.addProjectUser("strangerid", null, PROJECT_ID, "READ_ONLY", admin, endDate);
		utils.addEngineUser("strangerid", null, ENGINE_ID, "READ_ONLY", admin, endDate, null);
		utils.addInsightUser("strangerid", null, PROJECT_ID, INSIGHT_ID, "READ_ONLY", admin, endDate);
	}

	/**
	 * Makes the engine and the insight, which admin owns, and a team with Read-Only
	 * access to them and to the project.
	 *
	 * @param endDate when the access ends, or null for never
	 */
	private void giveTeamReadOnlyEverywhere(String endDate) throws Exception {
		createEngineAndInsight();
		AdminSecurityGroupUtils.getInstance(admin).addGroup(admin, TEAM_ID, CUSTOM, "saved team");
		SecurityGroupProjectUtils.addProjectGroupPermission(admin, TEAM_ID, CUSTOM, PROJECT_ID, "READ_ONLY", endDate);
		SecurityGroupEngineUtils.addEngineGroupPermission(admin, TEAM_ID, CUSTOM, ENGINE_ID, "READ_ONLY", endDate);
		SecurityGroupInsightsUtils.addInsightGroupPermission(admin, TEAM_ID, CUSTOM, PROJECT_ID, INSIGHT_ID,
				"READ_ONLY", endDate);
	}

	/** Makes the engine and the insight, which admin owns. */
	private void createEngineAndInsight() {
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "saved engine", admin);
		UnitTestSecurityAuthUtils.createInsight(PROJECT_ID, INSIGHT_ID, "saved insight", "grid");
		SecurityInsightUtils.addUserInsightCreator(admin, PROJECT_ID, INSIGHT_ID);
	}

	/** A request for Editor access; no request row has its id, so none is marked */
	private static Map<String, String> editorRequest(String userId) {
		return Map.of("requestid", "request", "userid", userId, "type", "NATIVE", "permission", "EDIT");
	}

	private static List<Map<String, String>> strangerRows(String level) {
		return List.of(Map.of("userid", "strangerid", "permission", level));
	}

	/**
	 * Makes the rows of a bulk engine edit of stranger, where the {@code endDate}
	 * key is there only when an end date is given.
	 */
	private static List<Map<String, Object>> strangerEngineRows(String level, String endDate) {
		Map<String, Object> row = new HashMap<>(Map.of("userid", "strangerid", "permission", level));
		if (endDate != null) {
			row.put("endDate", endDate);
		}
		return List.of(row);
	}

	private static void endStrangersGrantsYesterday() throws Exception {
		for (GrantTable grants : EVERY_GRANT_TABLE) {
			UnitTestSecurityAuthUtils.endGrantYesterday(grants.table(), grants.idColumn(), grants.id(), "strangerid");
		}
	}

	/**
	 * Ends stranger's grant, then runs a save that gives stranger Editor access for
	 * good while the ended row is removed between the save's check and its write,
	 * and checks that the save leaves the one row it gave.
	 *
	 * @param grants where the save gives the access
	 * @param save   the save
	 */
	private void assertGivenAccessWhenTheEndedRowIsRemovedDuringTheSave(GrantTable grants, Executable save)
			throws Exception {
		UnitTestSecurityAuthUtils.endGrantYesterday(grants.table(), grants.idColumn(), grants.id(), "strangerid");
		List<Integer> removed = new ArrayList<>();
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			// a save first asks for the time after its check and before its write; the
			// removal asks for it too
			utility.when(Utility::getCurrentSqlTimestampUTC).thenAnswer(call -> {
				if (removed.isEmpty()) {
					removed.add(0);
					removed.set(0, ExpiredAccessRemoval.removeAllEndedAccess());
				}
				return call.callRealMethod();
			});
			assertDoesNotThrow(save, grants.table());
		}

		assertEquals(List.of(1), removed, grants.table());
		assertEquals(1L, rowCount(grants.table(), grants.idColumn(), grants.id(), "strangerid"), grants.table());
		assertEquals(2, levelOf(grants, "strangerid"), grants.table());
		assertNull(endDateOf(grants, "strangerid"), grants.table());
	}

	private void changeEveryone(String level, String endDate) {
		SecurityAdminUtils utils = SecurityAdminUtils.getInstance(admin);
		utils.updateProjectUserPermissions(PROJECT_ID, level, admin, endDate);
		utils.updateEngineUserPermissions(ENGINE_ID, level, admin, endDate);
		utils.updateInsightUserPermissions(PROJECT_ID, INSIGHT_ID, level, admin, endDate);
	}

	private void addEveryone(String level, String endDate) {
		SecurityAdminUtils utils = SecurityAdminUtils.getInstance(admin);
		utils.addAllProjectUsers(PROJECT_ID, level, admin, endDate);
		utils.addAllEngineUsers(ENGINE_ID, level, admin, endDate);
		utils.addAllInsightUsers(PROJECT_ID, INSIGHT_ID, level, admin, endDate);
	}

	private void changeAllOfStrangersGrants(String level, String endDate) {
		SecurityAdminUtils utils = SecurityAdminUtils.getInstance(admin);
		utils.grantAllProjects("strangerid", null, level, false, admin, endDate);
		utils.grantAllEngines("strangerid", null, level, false, null, admin, endDate);
		utils.grantAllProjectInsights(PROJECT_ID, "strangerid", null, level, admin, endDate);
	}

	private Integer levelOf(GrantTable grants, String userId) throws Exception {
		Object level = readGrant("PERMISSION", grants, userId);
		return level == null ? null : Integer.valueOf(((Number) level).intValue());
	}

	private Timestamp endDateOf(GrantTable grants, String userId) throws Exception {
		return (Timestamp) readGrant("ENDDATE", grants, userId);
	}

	private Object readGrant(String column, GrantTable grants, String userId) throws Exception {
		return UnitTestGroupTables.queryValue(securityDb,
				"SELECT " + column + " FROM " + grants.table() + " WHERE USERID=? AND " + grants.idColumn() + "=?",
				userId, grants.id());
	}

	private int teamLevelOf(GrantTable grants) throws Exception {
		return ((Number) readTeamGrant("PERMISSION", grants)).intValue();
	}

	private Timestamp teamEndDateOf(GrantTable grants) throws Exception {
		return (Timestamp) readTeamGrant("ENDDATE", grants);
	}

	private Object readTeamGrant(String column, GrantTable grants) throws Exception {
		return UnitTestGroupTables.queryValue(securityDb, "SELECT " + column + " FROM " + grants.table()
				+ " WHERE ID=? AND TYPE=? AND " + grants.idColumn() + "=?", TEAM_ID, CUSTOM, grants.id());
	}

	private static List<String> ids(List<Map<String, Object>> people) {
		return people.stream().map(person -> String.valueOf(person.get("id"))).toList();
	}

	private static ModelUsageLimit usageLimit(String userId) {
		return SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.direct(ENGINE_ID, userId, null));
	}

	private static ModelUsageLimit tokensADay(long amount) {
		return ModelUsageLimit.of(List.of(new ModelUsageLimitRule(ModelUsageLimitRule.Metric.TOKENS, amount,
				ModelUsageLimitRule.Window.DAY, ModelUsageLimitRule.Counts.EACH_PERSON)));
	}
}
