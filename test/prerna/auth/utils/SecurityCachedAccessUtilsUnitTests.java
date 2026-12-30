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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.UserAccess;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.SystemEngineRegistry;

/**
 * The cached answers the engine proxy's check asks for: a user's level on an
 * engine or project, what the platform may read for a user with no permission,
 * who is an admin, and which engines and projects exist. Each test is one rule
 * of docs/platform_services/engine_access.md.
 */
class SecurityCachedAccessUtilsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String ENGINE_ID = "ordersdb";
	private static final String PUBLIC_ENGINE_ID = "publicdb";
	private static final String PROJECT_ID = "ordersapp";
	private static final String INSIGHT_ID = "insight-1";

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	private User admin;
	private User owner;
	private User editor;
	private User reader;
	private User stranger;

	@BeforeEach
	void setup() throws Exception {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		editor = UnitTestSecurityAuthUtils.createUser("editor", false);
		reader = UnitTestSecurityAuthUtils.createUser("reader", false);
		stranger = UnitTestSecurityAuthUtils.createUser("stranger", false);

		UnitTestSecurityAuthUtils.createEngineGlobal(PUBLIC_ENGINE_ID, "public", owner);
		UnitTestSecurityAuthUtils.createProject(PROJECT_ID, "orders app", owner);
		UnitTestSecurityAuthUtils.createEngine(ENGINE_ID, "orders", owner);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(owner, "editorid", ENGINE_ID, "EDIT");
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(owner, "readerid", ENGINE_ID, "READ_ONLY");
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void theServerHoldsTheSecurityDatabase() {
		assertTrue(SecurityCachedAccessUtils.isSecurityDatabaseLoaded());
	}

	@Test
	void aUsersLevelOnAnEngineIsTheirHighestGrant() {
		assertEquals(AccessPermissionEnum.OWNER, SecurityCachedAccessUtils.getUserPermission(owner, ENGINE_ID, false));
		assertEquals(AccessPermissionEnum.EDIT, SecurityCachedAccessUtils.getUserPermission(editor, ENGINE_ID, false));
		assertEquals(AccessPermissionEnum.READ_ONLY,
				SecurityCachedAccessUtils.getUserPermission(reader, ENGINE_ID, false));
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, ENGINE_ID, false));
		assertNull(SecurityCachedAccessUtils.getUserPermission(admin, ENGINE_ID, false));
	}

	@Test
	void aUsersAccessSaysWhetherItIsTheirOwnGrantATeamsGrantOrPublic() throws Exception {
		AdminSecurityGroupUtils.getInstance(admin).addGroup(admin, "ordersteam",
				SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE, "the orders team");
		UnitTestSecurityAuthUtils.addUserToGroup(admin, "ordersteam", "strangerid", AuthProvider.NATIVE.getLabel());
		UnitTestSecurityAuthUtils.addUserToGroup(admin, "ordersteam", "editorid", AuthProvider.NATIVE.getLabel());
		SecurityGroupEngineUtils.addEngineGroupPermission(owner, "ordersteam",
				SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE, ENGINE_ID, "EDIT",
				ZonedDateTime.now().plusDays(2).toString());

		assertEquals(UserAccess.direct(AccessPermissionEnum.OWNER),
				SecurityCachedAccessUtils.getUserAccess(owner, ENGINE_ID, false));
		assertEquals(
				UserAccess.team(AccessPermissionEnum.EDIT, "ordersteam", SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE),
				SecurityCachedAccessUtils.getUserAccess(stranger, ENGINE_ID, false));
		assertEquals(UserAccess.direct(AccessPermissionEnum.EDIT),
				SecurityCachedAccessUtils.getUserAccess(editor, ENGINE_ID, false));
		assertEquals(UserAccess.publicRead(), SecurityCachedAccessUtils.getUserAccess(reader, PUBLIC_ENGINE_ID, false));
		assertNull(SecurityCachedAccessUtils.getUserAccess(reader, PROJECT_ID, true));
	}

	@Test
	void everyoneCanViewAPublicEngine() {
		assertEquals(AccessPermissionEnum.READ_ONLY,
				SecurityCachedAccessUtils.getUserPermission(stranger, PUBLIC_ENGINE_ID, false));
		assertEquals(AccessPermissionEnum.OWNER,
				SecurityCachedAccessUtils.getUserPermission(owner, PUBLIC_ENGINE_ID, false));
	}

	@Test
	void aUsersLevelOnAProjectIsReadFromTheProjectsOwnGrants() {
		assertEquals(AccessPermissionEnum.OWNER, SecurityCachedAccessUtils.getUserPermission(owner, PROJECT_ID, true));
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, PROJECT_ID, true));
		assertNull(SecurityCachedAccessUtils.getUserPermission(owner, PROJECT_ID, false));
	}

	@Test
	void noUserAndNoIdHoldNothing() {
		assertNull(SecurityCachedAccessUtils.getUserPermission(null, ENGINE_ID, false));
		assertNull(SecurityCachedAccessUtils.getUserPermission(owner, null, false));
		assertNull(SecurityCachedAccessUtils.getUserPermission(owner, "no-such-engine", false));
		assertFalse(SecurityCachedAccessUtils.isAdmin(null));
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(null, ENGINE_ID, false));
		assertNull(SecurityCachedAccessUtils.getDelegatedPermission(null, ENGINE_ID));
		assertNull(SecurityCachedAccessUtils.getDelegatedPermission(EngineGrantee.ofProject(PROJECT_ID), null));
		assertNull(SecurityCachedAccessUtils.getDelegatedPermission(new EngineGrantee(PROJECT_ID, null), ENGINE_ID));
	}

	@Test
	void aSavedPermissionIsReadAtOnce() throws Exception {
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, ENGINE_ID, false));

		SecurityEngineUtils.addEngineUser(owner, "strangerid", null, ENGINE_ID, "EDIT", null, null);
		assertEquals(AccessPermissionEnum.EDIT,
				SecurityCachedAccessUtils.getUserPermission(stranger, ENGINE_ID, false));

		SecurityEngineUtils.removeEngineUser(owner, "strangerid", null, ENGINE_ID);
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, ENGINE_ID, false));
	}

	@Test
	void theOwnerOfANewEngineHoldsItAtOnce() {
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, "newdb", false));

		UnitTestSecurityAuthUtils.createEngine("newdb", "new", stranger);

		assertEquals(AccessPermissionEnum.OWNER, SecurityCachedAccessUtils.getUserPermission(stranger, "newdb", false));
	}

	@Test
	void aProjectMadePublicOrPrivateIsReadAtOnce() throws Exception {
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(admin);
		assertNull(SecurityCachedAccessUtils.getUserAccess(stranger, PROJECT_ID, true));

		// By its owner
		SecurityProjectUtils.setProjectGlobal(owner, PROJECT_ID, true);
		assertEquals(UserAccess.publicRead(), SecurityCachedAccessUtils.getUserAccess(stranger, PROJECT_ID, true));
		SecurityProjectUtils.setProjectGlobal(owner, PROJECT_ID, false);
		assertNull(SecurityCachedAccessUtils.getUserAccess(stranger, PROJECT_ID, true));

		// By an admin
		adminUtils.setProjectGlobal(PROJECT_ID, true);
		assertEquals(UserAccess.publicRead(), SecurityCachedAccessUtils.getUserAccess(stranger, PROJECT_ID, true));
		adminUtils.setProjectGlobal(PROJECT_ID, false);
		assertNull(SecurityCachedAccessUtils.getUserAccess(stranger, PROJECT_ID, true));
	}

	@Test
	void anEngineMadePublicOrPrivateIsReadAtOnce() throws Exception {
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(admin);
		assertFalse(SecurityCachedAccessUtils.isPublic(ENGINE_ID));

		SecurityEngineUtils.setEngineGlobal(owner, ENGINE_ID, true);
		assertTrue(SecurityCachedAccessUtils.isPublic(ENGINE_ID));
		adminUtils.setEngineGlobal(ENGINE_ID, false);
		assertFalse(SecurityCachedAccessUtils.isPublic(ENGINE_ID));
	}

	@Test
	void anAdminIsKnownAsOne() {
		assertTrue(SecurityCachedAccessUtils.isAdmin(admin));
		assertFalse(SecurityCachedAccessUtils.isAdmin(owner));
	}

	@Test
	void aPersonMadeAnAdminIsKnownAsOneAtOnce() {
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(admin);
		assertFalse(SecurityCachedAccessUtils.isAdmin(stranger));

		assertTrue(adminUtils.editUser(accountOfStranger(true)));
		assertTrue(SecurityCachedAccessUtils.isAdmin(stranger));

		assertTrue(adminUtils.editUser(accountOfStranger(false)));
		assertFalse(SecurityCachedAccessUtils.isAdmin(stranger));
	}

	@Test
	void anEngineOrProjectExistsWhileTheSecurityDatabaseHasIt() {
		assertTrue(SecurityCachedAccessUtils.idExists(ENGINE_ID, false));
		assertTrue(SecurityCachedAccessUtils.idExists(PROJECT_ID, true));
		assertFalse(SecurityCachedAccessUtils.idExists("no-such-engine", false));
		assertFalse(SecurityCachedAccessUtils.idExists(ENGINE_ID, true));
		assertFalse(SecurityCachedAccessUtils.idExists(null, false));

		SecurityEngineUtils.deleteEngine(owner, ENGINE_ID);
		assertFalse(SecurityCachedAccessUtils.idExists(ENGINE_ID, false));
	}

	@Test
	void anEngineOrProjectThePlatformAddsExistsAtOnce() {
		assertFalse(SecurityCachedAccessUtils.idExists("platformdb", false));
		assertFalse(SecurityCachedAccessUtils.idExists("platformapp", true));

		// Added for no user, so no owner's grant is written after it
		SecurityEngineUtils.addEngine("platformdb", "platform", IEngine.CATALOG_TYPE.DATABASE, null, null, false, null);
		SecurityProjectUtils.addProject("platformapp", "platform app", "CODE", null, false, null);

		assertTrue(SecurityCachedAccessUtils.idExists("platformdb", false));
		assertTrue(SecurityCachedAccessUtils.idExists("platformapp", true));
	}

	@Test
	void thePlatformReadsADiscoverableEngineForAnyone() throws Exception {
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, ENGINE_ID, false));

		SecurityEngineUtils.setEngineDiscoverable(owner, ENGINE_ID, true);

		assertTrue(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, ENGINE_ID, false));
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, ENGINE_ID, false));
	}

	@Test
	void thePlatformReadsADiscoverableProjectForAnyone() throws Exception {
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));

		SecurityProjectUtils.setProjectDiscoverable(owner, PROJECT_ID, true);

		assertTrue(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));
	}

	@Test
	void whatAnAdminMakesDiscoverableIsReadAtOnce() {
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(admin);
		assertFalse(SecurityCachedAccessUtils.isDiscoverable(ENGINE_ID, false));
		assertFalse(SecurityCachedAccessUtils.isDiscoverable(PROJECT_ID, true));

		adminUtils.setEngineDiscoverable(ENGINE_ID, true);
		assertTrue(SecurityCachedAccessUtils.isDiscoverable(ENGINE_ID, false));

		adminUtils.setProjectDiscoverable(PROJECT_ID, true);
		assertTrue(SecurityCachedAccessUtils.isDiscoverable(PROJECT_ID, true));
	}

	@Test
	void thePlatformReadsAProjectForAUserGivenOneOfItsInsights() {
		UnitTestSecurityAuthUtils.createInsight(PROJECT_ID, INSIGHT_ID, "an insight", "grid");
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));

		SecurityInsightUtils.addInsightUser(owner, "strangerid", null, PROJECT_ID, INSIGHT_ID, "READ_ONLY", null);

		assertTrue(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(reader, PROJECT_ID, true));
		assertNull(SecurityCachedAccessUtils.getUserPermission(stranger, PROJECT_ID, true));
	}

	@Test
	void thePlatformReadsAProjectWithAPublicInsightForAnyone() throws Exception {
		UnitTestSecurityAuthUtils.createInsight(PROJECT_ID, INSIGHT_ID, "an insight", "grid");
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));

		SecurityInsightUtils.setInsightGlobalWithinProject(owner, PROJECT_ID, INSIGHT_ID, true);

		assertTrue(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));
	}

	@Test
	void anInsightAddedUpdatedOrDeletedIsReadAtOnce() {
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));

		// Added public
		SecurityInsightUtils.addInsight(owner, PROJECT_ID, INSIGHT_ID, "an insight", true, "grid", false, 0, null, null,
				false, null, null);
		assertTrue(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));

		// Saved as private, then as public again
		SecurityInsightUtils.updateInsight(owner, PROJECT_ID, INSIGHT_ID, "an insight", false, "grid", false, 0, null,
				null, false, null, null);
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));
		SecurityInsightUtils.updateInsight(owner, PROJECT_ID, INSIGHT_ID, "an insight", true, "grid", false, 0, null,
				null, false, null, null);
		assertTrue(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));

		SecurityInsightUtils.deleteInsight(owner, PROJECT_ID, INSIGHT_ID);
		assertFalse(SecurityCachedAccessUtils.isReadableThroughPlatform(stranger, PROJECT_ID, true));
	}

	/**
	 * The account of {@link #stranger} as an admin saves it, with the admin role.
	 */
	private static Map<String, Object> accountOfStranger(boolean isAdmin) {
		return Map.of("id", "strangerid", "type", AuthProvider.NATIVE.getLabel(), "username", "strangerid", "name",
				"strangername", "email", "stranger@test.com", "admin", isAdmin);
	}

}
