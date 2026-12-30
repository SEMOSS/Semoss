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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.om.Insight;
import prerna.reactor.collaboration.WorkSetPersonaActiveReactor;
import prerna.reactor.project.MyProjectsReactor;
import prerna.sablecc2.om.NounStore;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.SystemEngineRegistryTestExtension;

/** Exercise the catalog and activation checks against separate, disposable security and inference databases. */
class PersonaWorkspacesUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final Map<String, Object> PERSONAS = Map.of(SecurityProjectUtils.DIGITAL_TWIN_METAKEY, List.of("true"));
	private static IRDBMSEngine inference;
	private User owner;
	private User other;

	@BeforeAll
	static void loadWorkspaces() throws Exception {
		String name = Constants.MODEL_INFERENCE_LOGS_DB;
		Files.createDirectories(dbDir.resolve(name));
		var smss = UnitTestSecurityAuthUtils.createSmssFileFromProps(UnitTestSecurityAuthUtils.getDefaultDBProperties(name),
				dbDir, name + ".smss");
		inference = SystemEngineRegistryTestExtension.loadForTesting(smss.toString());
		QueryExecutionUtility.executeUpdate(inference, "CREATE TABLE WORKSPACE (WORKSPACE_ID VARCHAR PRIMARY KEY, "
				+ "IS_ACTIVE BOOLEAN, DATE_UPDATED TIMESTAMP, SYSTEM_PROMPT VARCHAR)", ps -> {});
	}

	@BeforeEach
	void setup() {
		owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		other = UnitTestSecurityAuthUtils.createUser("other", false);
	}

	@AfterEach
	void cleanup() throws Exception {
		InternalUtility.getCoreProp().remove(Constants.COLLAB_PERSONA_MAX_ACTIVE);
		UnitTestSecurityAuthUtils.clearSecurityDB(SystemEngineRegistry.getSecurityDb(), List.of());
		QueryExecutionUtility.executeUpdate(inference, "DELETE FROM WORKSPACE", ps -> {});
	}

	@Test
	void creationAndReactivationShareFiveSlotsIncludingHiddenPersonas() throws Exception {
		workspace(owner, Constants.AGENT_COLLABORATION);
		workspace(owner, "ordinary");
		workspace(other, "shared");
		SecurityProjectUtils.markDigitalTwin(other, "shared");
		SecurityProjectUtils.addProjectUser(other, "ownerid", "NATIVE", "shared", "OWNER", null);
		personas("one", "two", "three", "four");
		SecurityProjectUtils.setProjectVisibility(owner, "one", false);
		PersonaWorkspaces.requireCapacity(owner);
		personas("five");
		assertEquals(5, mine().size());

		// A creation that passed its initial check before the fifth slot was taken must also fail.
		atLimit(() -> PersonaWorkspaces.requireCapacity(owner));
		workspace(owner, "six");
		atLimit(() -> SecurityProjectUtils.markDigitalTwin(owner, "six"));
		assertFalse(SecurityProjectUtils.isDigitalTwin("six"));
		PersonaWorkspaces.setActive(owner, "five", true);

		PersonaWorkspaces.setActive(owner, "two", false);
		PersonaWorkspaces.requireCapacity(owner);
		SecurityProjectUtils.markDigitalTwin(owner, "six");
		atLimit(() -> PersonaWorkspaces.setActive(owner, "two", true));
		assertFalse(mine().get("two"));
		PersonaWorkspaces.setActive(owner, "six", false);
		PersonaWorkspaces.setActive(owner, "two", true);
		assertTrue(mine().get("two"));
	}

	@Test
	void configuredLimitAppliesAtCreationReactivationAndStartup() throws Exception {
		InternalUtility.setDIHelperProperty(Constants.COLLAB_PERSONA_MAX_ACTIVE, " 2 ");
		personas("first", "second");
		assertTrue(assertThrows(IllegalArgumentException.class, () -> PersonaWorkspaces.requireCapacity(owner))
				.getMessage().contains("2 active personas"));
		workspace(owner, "third");
		assertThrows(IllegalArgumentException.class, () -> SecurityProjectUtils.markDigitalTwin(owner, "third"));
		PersonaWorkspaces.setActive(owner, "first", false);
		SecurityProjectUtils.markDigitalTwin(owner, "third");
		assertThrows(IllegalArgumentException.class, () -> PersonaWorkspaces.setActive(owner, "first", true));

		InternalUtility.setDIHelperProperty(Constants.COLLAB_PERSONA_MAX_ACTIVE, "1");
		assertEquals(1, PersonaWorkspaces.enforceExistingLimit());
		assertEquals(1, mine().values().stream().filter(Boolean.TRUE::equals).count());
		assertFalse(mine().get("first"));
	}

	@Test
	void unlimitedAllowsCreationAndReactivationBeyondFiveAndSkipsStartupEnforcement() throws Exception {
		InternalUtility.setDIHelperProperty(Constants.COLLAB_PERSONA_MAX_ACTIVE, "-1");
		personas("one", "two", "three", "four", "five");
		PersonaWorkspaces.requireCapacity(owner);
		personas("six");
		assertEquals(0, PersonaWorkspaces.enforceExistingLimit());
		PersonaWorkspaces.setActive(owner, "one", false);
		assertEquals(0, PersonaWorkspaces.enforceExistingLimit());
		assertFalse(mine().get("one"));
		PersonaWorkspaces.setActive(owner, "one", true);
		assertEquals(6, mine().values().stream().filter(Boolean.TRUE::equals).count());
		assertThrows(IllegalArgumentException.class, () -> PersonaWorkspaces.setActive(other, "one", false));
	}

	@Test
	void onlyTheCreatorCanManageTheirPersona() throws Exception {
		personas("mine");
		assertThrows(IllegalArgumentException.class, () -> PersonaWorkspaces.setActive(other, "mine", false));
		SecurityProjectUtils.addProjectUser(owner, "otherid", "NATIVE", "mine", "OWNER", null);
		assertTrue(SecurityProjectUtils.userIsOwner(other, "mine"));
		assertThrows(IllegalArgumentException.class, () -> PersonaWorkspaces.setActive(other, "mine", false));
		assertTrue(mine().get("mine"));
		for (String id : List.of("ordinary", Constants.AGENT_COLLABORATION)) {
			workspace(owner, id);
			assertThrows(IllegalArgumentException.class, () -> PersonaWorkspaces.setActive(owner, id, false));
		}
	}

	@Test
	void inactivePersonasStayManageableAndAreExcludedBeforePagingSharedLists() throws Exception {
		personas("alpha", "beta");
		for (String id : List.of("alpha", "beta")) {
			SecurityProjectUtils.addProjectUser(owner, "otherid", "NATIVE", id, "READ_ONLY", null);
		}
		assertEquals("alpha", firstShared(PERSONAS));
		PersonaWorkspaces.setActive(owner, "alpha", false);
		assertEquals(Map.of("alpha", false, "beta", true), mine());
		assertEquals("beta", firstShared(PERSONAS));
		assertEquals("beta", firstShared(null));
		assertEquals("keep", QueryExecutionUtility.queryOne(inference,
				"SELECT SYSTEM_PROMPT FROM WORKSPACE WHERE WORKSPACE_ID = ?", ps -> ps.setString(1, "alpha"),
				rs -> rs.getString(1)));
		PersonaWorkspaces.setActive(owner, "alpha", true);
		assertEquals("alpha", firstShared(PERSONAS));
	}

	@Test
	void upgradeKeepsTheNewestFiveActiveAndRespectsSubsequentChanges() throws Exception {
		IRDBMSEngine security = SystemEngineRegistry.getSecurityDb();
		// Seed the previous unrestricted behavior, including one already inactive.
		for (int i = 1; i <= 7; i++) {
			String id = "legacy" + i;
			workspace(owner, id);
			Timestamp created = new Timestamp(i * 1000L);
			QueryExecutionUtility.executeUpdate(security, "UPDATE PROJECT SET DATECREATED = ? WHERE PROJECTID = ?",
					ps -> {
						ps.setTimestamp(1, created);
						ps.setString(2, id);
					});
			QueryExecutionUtility.executeUpdate(security,
					"INSERT INTO PROJECTMETA (PROJECTID, METAKEY, METAVALUE, METAORDER) VALUES (?, 'digital_twin', 'true', 0)",
					ps -> ps.setString(1, id));
		}
		PersonaWorkspaces.setActive(owner, "legacy7", false);
		assertEquals(1, PersonaWorkspaces.enforceExistingLimit());
		assertEquals(Map.of("legacy1", false, "legacy2", true, "legacy3", true, "legacy4", true, "legacy5", true,
				"legacy6", true, "legacy7", false), mine());
		PersonaWorkspaces.setActive(owner, "legacy6", false);
		PersonaWorkspaces.setActive(owner, "legacy1", true);
		assertEquals(0, PersonaWorkspaces.enforceExistingLimit());
		assertTrue(mine().get("legacy1"));
		assertFalse(mine().get("legacy6"));
	}

	@Test
	void theReactorRequiresAnExplicitStateAndReturnsTheSavedValue() throws Exception {
		personas("mine");
		WorkSetPersonaActiveReactor reactor = new WorkSetPersonaActiveReactor() {
			@Override
			protected User getUser() {
				return owner;
			}
		};
		reactor.setInsight(mock(Insight.class));
		NounStore store = new NounStore("set-persona-active");
		store.makeGenRowStruct("project").addLiteral("mine");
		reactor.setNounStore(store);
		assertThrows(IllegalArgumentException.class, reactor::execute);
		store.makeGenRowStruct("active").addLiteral("invalid");
		assertThrows(IllegalArgumentException.class, reactor::execute);
		assertTrue(mine().get("mine"));

		NounStore deactivate = new NounStore("set-persona-active");
		deactivate.makeGenRowStruct("project").addLiteral("mine");
		deactivate.makeGenRowStruct("active").addBoolean(false);
		reactor.setNounStore(deactivate);
		assertEquals(Map.of("project", "mine", "active", false), reactor.execute().getValue());
		assertFalse(mine().get("mine"));
		assertThrows(IllegalArgumentException.class, () -> SecurityProjectUtils.deleteProject(owner, "mine"));
	}

	@Test
	void onlyOneConcurrentReactivationCanTakeTheLastSlot() throws Exception {
		personas("one", "two", "three", "four", "five");
		PersonaWorkspaces.setActive(owner, "five", false);
		personas("six");
		PersonaWorkspaces.setActive(owner, "six", false);
		var start = new CyclicBarrier(2);
		try (var requests = Executors.newFixedThreadPool(2)) {
			var fifth = requests.submit(() -> activate(start, "five"));
			var sixth = requests.submit(() -> activate(start, "six"));
			assertNotEquals(fifth.get(10, TimeUnit.SECONDS), sixth.get(10, TimeUnit.SECONDS));
		}
		assertEquals(5, mine().values().stream().filter(Boolean.TRUE::equals).count());
	}

	private boolean activate(CyclicBarrier start, String id) throws Exception {
		start.await(5, TimeUnit.SECONDS);
		try {
			PersonaWorkspaces.setActive(owner, id, true);
			return true;
		} catch (IllegalArgumentException e) {
			assertTrue(e.getMessage().contains("5 active personas"));
			return false;
		}
	}

	private static void atLimit(Executable action) {
		assertTrue(assertThrows(IllegalArgumentException.class, action).getMessage().contains("5 active personas"));
	}

	private void personas(String... ids) throws Exception {
		for (String id : ids) {
			workspace(owner, id);
			SecurityProjectUtils.markDigitalTwin(owner, id);
		}
	}

	private static void workspace(User creator, String id) throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType(id, id, "WORKSPACE", creator);
		QueryExecutionUtility.executeUpdate(inference,
				"INSERT INTO WORKSPACE (WORKSPACE_ID, IS_ACTIVE, SYSTEM_PROMPT) VALUES (?, TRUE, 'keep')",
				ps -> ps.setString(1, id));
	}

	// The owner's gallery requests the active flag even when it omits all project metadata.
	@SuppressWarnings("unchecked")
	private Map<String, Boolean> mine() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(owner);
		MyProjectsReactor list = new MyProjectsReactor();
		list.setInsight(insight);
		NounStore store = new NounStore("my-personas");
		store.makeGenRowStruct("projectType").addLiteral("WORKSPACE");
		store.makeGenRowStruct("metaFilters").addMap(Map.of("digital_twin", List.of("true")));
		store.makeGenRowStruct("noMeta").addBoolean(true);
		store.makeGenRowStruct("createdByMe").addBoolean(true);
		store.makeGenRowStruct("effectivePermissions").addInteger(AccessPermissionEnum.OWNER.getId());
		list.setNounStore(store);
		List<Map<String, Object>> rows = (List<Map<String, Object>>) list.execute().getValue();
		return rows.stream().collect(Collectors.toMap(row -> (String) row.get("project_id"),
				row -> (Boolean) row.get("digital_twin_active")));
	}

	private String firstShared(Map<String, Object> filter) {
		return (String) SecurityProjectUtils.getUserProjectList(other, List.of("WORKSPACE"), null, false, filter, null,
				null, "1", "0").getFirst().get("project_id");
	}
}
