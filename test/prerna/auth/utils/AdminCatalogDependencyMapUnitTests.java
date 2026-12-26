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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockStatic;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.auth.utils.reactors.admin.AdminCatalogDependencyGraph;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

/**
 * The admin dependency map's reads against a disposable security database: the
 * whole graph and a traced one ({@link AdminCatalogDependencyGraph}), and a
 * person's access to every engine and project, which matches the access checks
 * of a signed in person.
 */
public class AdminCatalogDependencyMapUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String NATIVE = AuthProvider.NATIVE.getLabel();

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User admin;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	/**
	 * agent1 depends on vector1 (manual), on model1 (automatic) and on gone, a
	 * deleted skill; vector1 depends on model1; lonely has no links.
	 */
	private void createGraph() throws Exception {
		UnitTestSecurityAuthUtils.createEngine("model1", "Model", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createEngine("vector1", "Vector", IEngine.CATALOG_TYPE.VECTOR, admin);
		UnitTestSecurityAuthUtils.createEngine("lonely", "Lonely", IEngine.CATALOG_TYPE.DATABASE, admin);
		UnitTestSecurityAuthUtils.createProjectOfType("agent1", "Agent", "WORKSPACE", admin);
		SecurityEngineUtils.updateEngineMetadata(admin, "vector1", Map.of("description", "Some vectors"));
		SecurityCatalogDependencyUtils.setManualDependencies(admin, "agent1", "WORKSPACE",
				List.of(new Dependency("vector1", "VECTOR")));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, "vector1", "VECTOR",
				List.of(new Dependency("model1", "MODEL", true, CatalogDependencyRole.EMBEDDER, null, "Embeds")));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, "agent1", "WORKSPACE",
				List.of(new Dependency("model1", "MODEL", true, CatalogDependencyRole.AGENT_MODEL, null, null)));
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO CATALOGDEPENDENCIES (CATALOGID, CATALOGTYPE, DEPENDENCYID, DEPENDENCYTYPE, USERID, "
						+ "IS_AUTOMATIC, ROLE) VALUES (?, ?, ?, ?, ?, ?, ?)",
				ps -> {
					ps.setString(1, "agent1");
					ps.setString(2, "WORKSPACE");
					ps.setString(3, "gone");
					ps.setString(4, "SKILL");
					ps.setString(5, "adminid");
					ps.setBoolean(6, true);
					ps.setString(7, CatalogDependencyRole.SKILL.name());
				});
		CatalogDependencyLinks.markChanged();
	}

	private static Map<String, Map<String, Object>> byId(Object rows) {
		assertTrue(rows instanceof List<?>);
		Map<String, Map<String, Object>> byId = new LinkedHashMap<>();
		for (Object row : (List<?>) rows) {
			Map<String, Object> map = asMap(row);
			byId.put(String.valueOf(map.get("id")), map);
		}
		return byId;
	}

	private static Map<String, Object> asMap(Object value) {
		Map<String, Object> map = ValueUtils.toStringKeyMap(value);
		assertNotNull(map);
		return map;
	}

	@Test
	void theWholeGraphHasEveryItemAndLink() throws Exception {
		createGraph();
		Map<String, Object> graph = AdminCatalogDependencyGraph.read(null, CatalogDependencyDirection.BOTH, null);

		Map<String, Map<String, Object>> nodes = byId(graph.get("nodes"));
		assertEquals(Set.of("model1", "vector1", "lonely", "agent1", "gone"), nodes.keySet());
		Map<String, Object> vector = nodes.get("vector1");
		assertEquals("ENGINE", vector.get("kind"));
		assertEquals("VECTOR", vector.get("type"));
		assertEquals("Vector", vector.get("name"));
		assertEquals("Some vectors", vector.get("description"));
		assertEquals(false, vector.get("missing"));
		assertEquals(1, vector.get("dependencyCount"));
		assertEquals(1, vector.get("dependentCount"));
		assertTrue(vector.get("dateCreated") instanceof String);
		assertEquals("adminid", vector.get("createdBy"));
		assertEquals(NATIVE, vector.get("createdByType"));

		Map<String, Object> agent = nodes.get("agent1");
		assertEquals("PROJECT", agent.get("kind"));
		assertEquals("WORKSPACE", agent.get("type"));
		assertNull(agent.get("subtype"));
		assertEquals(3, agent.get("dependencyCount"));
		assertEquals("adminid", agent.get("createdBy"));
		assertEquals(NATIVE, agent.get("createdByType"));

		Map<String, Object> gone = nodes.get("gone");
		assertEquals(true, gone.get("missing"));
		assertEquals("PROJECT", gone.get("kind"));
		assertEquals("SKILL", gone.get("type"));
		assertEquals("gone", gone.get("name"));
		assertNull(gone.get("createdBy"));
		assertNull(gone.get("createdByType"));

		assertEquals(-1, nodes.get("lonely").get("component"));
		assertEquals(0, nodes.get("agent1").get("component"));

		Map<String, Map<String, Object>> edges = byId(graph.get("edges"));
		assertEquals(Set.of("agent1|vector1|MANUAL", "vector1|model1|EMBEDDER", "agent1|model1|AGENT_MODEL",
				"agent1|gone|SKILL"), edges.keySet());
		Map<String, Object> embedder = edges.get("vector1|model1|EMBEDDER");
		assertEquals("vector1", embedder.get("source"));
		assertEquals("model1", embedder.get("target"));
		assertEquals(true, embedder.get("isAutomatic"));
		assertEquals("Embeds", embedder.get("description"));
		assertEquals(false, embedder.get("inCycle"));
		assertEquals("adminid", embedder.get("addedBy"));
		assertEquals(NATIVE, embedder.get("addedByType"));
		assertTrue(embedder.get("dateAdded") instanceof String);
		assertEquals(false, edges.get("agent1|vector1|MANUAL").get("isAutomatic"));
		Map<String, Object> addedWithNoLoginType = edges.get("agent1|gone|SKILL");
		assertEquals("adminid", addedWithNoLoginType.get("addedBy"));
		assertTrue(addedWithNoLoginType.containsKey("addedByType"));
		assertNull(addedWithNoLoginType.get("addedByType"));

		Map<String, Object> stats = asMap(graph.get("stats"));
		assertEquals(5, stats.get("nodes"));
		assertEquals(4, stats.get("edges"));
		assertEquals(3, stats.get("automatic"));
		assertEquals(1, stats.get("manual"));
		assertEquals(1, stats.get("missing"));
		assertEquals(1, stats.get("isolated"));
		assertEquals(0, stats.get("cycles"));
		assertEquals(1, stats.get("components"));
		assertEquals(Map.of("width", 240, "height", 64), graph.get("nodeSize"));
		Map<String, Object> bounds = asMap(graph.get("bounds"));
		assertTrue(((Number) bounds.get("width")).doubleValue() >= 240);
	}

	@Test
	void aLinkCarriesThePermissionItsDependencyGivesTheItem() throws Exception {
		createGraph();
		UnitTestSecurityAuthUtils.createProjectOfType("skill1", "Skill", "SKILL", admin);
		UnitTestSecurityAuthUtils.createProjectOfType("blocks1", "Blocks", "BLOCKS", admin);
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, "agent1", "WORKSPACE",
				List.of(new Dependency("skill1", "SKILL", true, CatalogDependencyRole.SKILL, null, null)));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, "blocks1", "BLOCKS",
				List.of(new Dependency("model1", "MODEL", true, CatalogDependencyRole.BLOCK_ENGINE, null, null)));
		try (MockedStatic<ModelUsageCost> prices = mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineDelegatedPermission(admin, "vector1", "VECTOR", "model1", "READ_ONLY", null);
			SecurityEngineUtils.setEngineDelegatedPermission(admin, "agent1", "PROJECT", "model1", "EDIT", null);
			SecurityEngineUtils.setEngineDelegatedPermission(admin, "blocks1", "PROJECT", "model1", "EDIT", null);
		}
		SecurityProjectUtils.setProjectDelegatedPermission(admin, "agent1", "PROJECT", "skill1", "READ_ONLY", null);

		Map<String, Map<String, Object>> edges = byId(
				AdminCatalogDependencyGraph.read(null, CatalogDependencyDirection.BOTH, null).get("edges"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				edges.get("vector1|model1|EMBEDDER").get("delegatedPermission"));
		assertEquals(AccessPermissionEnum.EDIT.getId(),
				edges.get("agent1|model1|AGENT_MODEL").get("delegatedPermission"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				edges.get("agent1|skill1|SKILL").get("delegatedPermission"));
		assertNull(edges.get("agent1|vector1|MANUAL").get("delegatedPermission"));
		assertNull(edges.get("agent1|gone|SKILL").get("delegatedPermission"));
		assertNull(edges.get("blocks1|model1|BLOCK_ENGINE").get("delegatedPermission"));
		assertNull(SecurityCatalogDependencyUtils.getDelegatedPermissionForLink("vector1", null, "model1", "MODEL",
				CatalogDependencyRole.EMBEDDER));

		endYesterday("UPDATE ENGINE2ENGINEPERMISSION SET ENDDATE=? WHERE GRANTEEENGINEID=? AND ENGINEID=?", "agent1",
				"model1");
		AccessChangeVersion.markChanged();

		edges = byId(AdminCatalogDependencyGraph.read(null, CatalogDependencyDirection.BOTH, null).get("edges"));
		assertNull(edges.get("agent1|model1|AGENT_MODEL").get("delegatedPermission"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				edges.get("vector1|model1|EMBEDDER").get("delegatedPermission"));
	}

	@Test
	void aTracedGraphHasOnlyWhatTheItemReaches() throws Exception {
		createGraph();
		Map<String, Object> dependents = AdminCatalogDependencyGraph.read("model1",
				CatalogDependencyDirection.DEPENDENTS, 1);
		assertEquals(Set.of("model1", "vector1", "agent1"), byId(dependents.get("nodes")).keySet());
		assertEquals(Set.of("vector1|model1|EMBEDDER", "agent1|model1|AGENT_MODEL", "agent1|vector1|MANUAL"),
				byId(dependents.get("edges")).keySet());

		Map<String, Object> dependencies = AdminCatalogDependencyGraph.read("vector1",
				CatalogDependencyDirection.DEPENDENCIES, null);
		assertEquals(Set.of("vector1", "model1"), byId(dependencies.get("nodes")).keySet());

		assertThrows(IllegalArgumentException.class,
				() -> AdminCatalogDependencyGraph.read("nothing", CatalogDependencyDirection.BOTH, null));
	}

	@Test
	void aLinkFromACatalogItemToItselfIsLeftOut() throws Exception {
		createGraph();
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO CATALOGDEPENDENCIES (CATALOGID, CATALOGTYPE, DEPENDENCYID, DEPENDENCYTYPE, USERID, TYPE, "
						+ "IS_AUTOMATIC) VALUES (?, ?, ?, ?, ?, ?, ?)",
				ps -> {
					ps.setString(1, "lonely");
					ps.setString(2, "DATABASE");
					ps.setString(3, "lonely");
					ps.setString(4, "DATABASE");
					ps.setString(5, "adminid");
					ps.setString(6, NATIVE);
					ps.setBoolean(7, false);
				});
		CatalogDependencyLinks.markChanged();

		Map<String, Object> graph = AdminCatalogDependencyGraph.read(null, CatalogDependencyDirection.BOTH, null);

		assertEquals(Set.of("agent1|vector1|MANUAL", "vector1|model1|EMBEDDER", "agent1|model1|AGENT_MODEL",
				"agent1|gone|SKILL"), byId(graph.get("edges")).keySet());
		Map<String, Object> lonely = byId(graph.get("nodes")).get("lonely");
		assertEquals(0, lonely.get("dependencyCount"));
		assertEquals(0, lonely.get("dependentCount"));
		assertEquals(-1, lonely.get("component"));
		Map<String, Object> stats = asMap(graph.get("stats"));
		assertEquals(1, stats.get("isolated"));
		assertEquals(0, stats.get("cycles"));
	}

	@Test
	void aCatalogItemWithSeveralDescriptionsHasTheFirstByOrder() throws Exception {
		createGraph();
		for (Map.Entry<String, Integer> description : List.of(Map.entry("Written second", 1),
				Map.entry("Written first", 0))) {
			QueryExecutionUtility.executeUpdate(securityDb,
					"INSERT INTO PROJECTMETA (PROJECTID, METAKEY, METAVALUE, METAORDER) VALUES (?, ?, ?, ?)", ps -> {
						ps.setString(1, "agent1");
						ps.setString(2, "description");
						ps.setString(3, description.getKey());
						ps.setInt(4, description.getValue());
					});
		}

		Map<String, Map<String, Object>> nodes = byId(
				AdminCatalogDependencyGraph.read(null, CatalogDependencyDirection.BOTH, null).get("nodes"));

		assertEquals("Written first", nodes.get("agent1").get("description"));
		assertEquals("Some vectors", nodes.get("vector1").get("description"));
		assertNull(nodes.get("model1").get("description"));
	}

	/**
	 * Each engine is one case: direct, an edit grant; team, a read only grant under
	 * the team's owner grant, which wins; tie, an edit grant from both, where the
	 * direct one wins; public, public and nothing else; publicdirect, public with a
	 * direct read only grant, which wins the tie; hidden, no access. teamproject is
	 * a project the team gives read only, and the admin owns everything.
	 */
	@Test
	void aPersonsAccessTakesTheHighestGrantAndMatchesTheSignedInCheck() throws Exception {
		User member = UnitTestSecurityAuthUtils.createUser("member", false);
		AdminSecurityGroupUtils groups = joinTeam();

		UnitTestSecurityAuthUtils.createEngine("direct", "Direct", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "memberid", "direct", "EDIT");
		UnitTestSecurityAuthUtils.createEngine("team", "Team", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "memberid", "team", "READ_ONLY");
		groups.addGroupEnginePermission(admin, "team", "CUSTOM", "team", 1, null);
		UnitTestSecurityAuthUtils.createEngine("tie", "Tie", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "memberid", "tie", "EDIT");
		groups.addGroupEnginePermission(admin, "team", "CUSTOM", "tie", 2, null);
		UnitTestSecurityAuthUtils.createEngineGlobal("public", "Public", admin);
		UnitTestSecurityAuthUtils.createEngineGlobal("publicdirect", "Public Direct", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "memberid", "publicdirect", "READ_ONLY");
		UnitTestSecurityAuthUtils.createEngine("hidden", "Hidden", admin);
		UnitTestSecurityAuthUtils.createProject("teamproject", "Team Project", admin);
		groups.addGroupProjectPermission(admin, "team", "CUSTOM", "teamproject", 3, null);

		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor("memberid", NATIVE);
		Map<String, UserAccess> engines = permissions.accessByEngineId();
		assertEquals(List.of("direct", "public", "publicdirect", "team", "tie"), new ArrayList<>(engines.keySet()));
		assertEquals(UserAccess.direct(AccessPermissionEnum.EDIT), engines.get("direct"));
		assertEquals(UserAccess.team(AccessPermissionEnum.OWNER, "team", "CUSTOM"), engines.get("team"));
		assertEquals(UserAccess.direct(AccessPermissionEnum.EDIT), engines.get("tie"));
		assertEquals(UserAccess.publicRead(), engines.get("public"));
		assertEquals(UserAccess.direct(AccessPermissionEnum.READ_ONLY), engines.get("publicdirect"));
		for (String engineId : List.of("direct", "team", "tie", "public", "publicdirect", "hidden")) {
			assertEquals(SecurityEngineUtils.getCurrentUserEngineAccess(member, engineId), engines.get(engineId),
					engineId);
		}

		Map<String, UserAccess> projects = permissions.accessByProjectId();
		assertEquals(Map.of("teamproject", UserAccess.team(AccessPermissionEnum.READ_ONLY, "team", "CUSTOM")),
				projects);
		assertEquals(SecurityProjectUtils.getCurrentUserProjectAccess(member, "teamproject"),
				projects.get("teamproject"));

		assertEquals(UserAccess.direct(AccessPermissionEnum.OWNER),
				UserCatalogPermissions.readAllFor("adminid", NATIVE).accessByEngineId().get("hidden"));
	}

	@Test
	void endedGrantsAndEndedTeamMembershipsDoNotCount() throws Exception {
		User member = UnitTestSecurityAuthUtils.createUser("member", false);
		AdminSecurityGroupUtils groups = joinTeam();
		UnitTestSecurityAuthUtils.createEngine("ended", "Ended", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, "memberid", "ended", "EDIT");
		UnitTestSecurityAuthUtils.createEngine("teamonly", "Team Only", admin);
		groups.addGroupEnginePermission(admin, "team", "CUSTOM", "teamonly", 2, null);
		assertEquals(Set.of("ended", "teamonly"),
				UserCatalogPermissions.readAllFor("memberid", NATIVE).accessByEngineId().keySet());

		endYesterday("UPDATE ENGINEPERMISSION SET ENDDATE=? WHERE USERID=? AND ENGINEID=?", "memberid", "ended");
		endYesterday("UPDATE CUSTOMGROUPASSIGNMENT SET ENDDATE=? WHERE USERID=? AND GROUPID=?", "memberid", "team");

		assertTrue(UserCatalogPermissions.readAllFor("memberid", NATIVE).accessByEngineId().isEmpty());
		assertNull(SecurityEngineUtils.getCurrentUserEngineAccess(member, "ended"));
		assertNull(SecurityEngineUtils.getCurrentUserEngineAccess(member, "teamonly"));
	}

	@Test
	void aTeamCountsOnlyForTheLoginTypeThatJoinedIt() throws Exception {
		UnitTestSecurityAuthUtils.createUser("member", false);
		AdminSecurityGroupUtils groups = joinTeam();
		UnitTestSecurityAuthUtils.createEngine("teamonly", "Team Only", admin);
		groups.addGroupEnginePermission(admin, "team", "CUSTOM", "teamonly", 2, null);

		assertEquals(Set.of("teamonly"),
				UserCatalogPermissions.readAllFor("memberid", NATIVE).accessByEngineId().keySet());
		assertEquals(Set.of("teamonly"),
				UserCatalogPermissions.readAllFor("memberid", " ").accessByEngineId().keySet());
		assertTrue(UserCatalogPermissions.readAllFor("memberid", AuthProvider.MICROSOFT.getLabel()).accessByEngineId()
				.isEmpty());
	}

	@Test
	void aUserIdIsRequired() {
		assertThrows(IllegalArgumentException.class, () -> UserCatalogPermissions.readAllFor(" ", NATIVE));
		assertThrows(IllegalArgumentException.class, () -> UserCatalogPermissions.readAllFor(null, null));
		assertThrows(IllegalArgumentException.class, () -> SecurityAdminUtils.getUserCatalogAccess(" ", NATIVE));
	}

	@Test
	void aPersonsCatalogAccessListsEnginesThenProjectsWithTheTeamThatGivesEach() throws Exception {
		UnitTestSecurityAuthUtils.createUser("member", false);
		AdminSecurityGroupUtils groups = joinTeam();
		UnitTestSecurityAuthUtils.createEngine("teamonly", "Team Only", admin);
		groups.addGroupEnginePermission(admin, "team", "CUSTOM", "teamonly", 2, null);
		UnitTestSecurityAuthUtils.createProject("teamproject", "Team Project", admin);
		groups.addGroupProjectPermission(admin, "team", "CUSTOM", "teamproject", 3, null);

		Map<String, Object> catalogAccess = SecurityAdminUtils.getUserCatalogAccess("memberid", NATIVE);
		assertEquals(List.of(
				Map.of("id", "teamonly", "kind", "ENGINE", "permission", 2, "source", "TEAM", "teamId", "team",
						"teamType", "CUSTOM"),
				Map.of("id", "teamproject", "kind", "PROJECT", "permission", 3, "source", "TEAM", "teamId", "team",
						"teamType", "CUSTOM")),
				catalogAccess.get("access"));
		assertEquals(List.of(), catalogAccess.get("links"));
		assertEquals(List.of(), catalogAccess.get("reachedIds"));
	}

	@Test
	void aPersonsCatalogAccessSaysHowTheyGetThroughEachLinkTheirCallsReach() throws Exception {
		createGraph();
		UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, "agent1", "memberid", "READ_ONLY");
		try (MockedStatic<ModelUsageCost> prices = mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineDelegatedPermission(admin, "agent1", "PROJECT", "vector1", "READ_ONLY", null);
		}

		Map<String, Object> catalogAccess = SecurityAdminUtils.getUserCatalogAccess("memberid", NATIVE);

		assertEquals(
				List.of(Map.of("id", "agent1|gone|SKILL", "access", "GAP", "delegatedTo", List.of()),
						Map.of("id", "agent1|model1|AGENT_MODEL", "access", "GAP", "delegatedTo", List.of()),
						Map.of("id", "agent1|vector1|MANUAL", "access", "DELEGATED", "delegatedTo", List.of("agent1")),
						Map.of("id", "vector1|model1|EMBEDDER", "access", "GAP", "delegatedTo", List.of())),
				catalogAccess.get("links"));
		assertEquals(List.of("vector1"), catalogAccess.get("reachedIds"));
		Map<String, Map<String, Object>> edges = byId(
				AdminCatalogDependencyGraph.read(null, CatalogDependencyDirection.BOTH, null).get("edges"));
		assertTrue(edges.keySet().containsAll(List.of("agent1|gone|SKILL", "agent1|model1|AGENT_MODEL",
				"agent1|vector1|MANUAL", "vector1|model1|EMBEDDER")));
	}

	/**
	 * Makes the custom team {@code team} and adds the native login {@code memberid}
	 * to it.
	 *
	 * @return the admin's group utilities, to give the team access
	 */
	private AdminSecurityGroupUtils joinTeam() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);
		groups.addGroup(admin, "team", "CUSTOM", "catalog access team");
		groups.addUserToGroup(admin, "team", "memberid", NATIVE, null);
		return groups;
	}

	/**
	 * Ends a grant or a team membership a day ago.
	 *
	 * @param update the update, setting ENDDATE for one user id and one resource or
	 *               team id
	 * @param userId the user id
	 * @param id     the resource or team id
	 */
	private void endYesterday(String update, String userId, String id) throws Exception {
		Timestamp yesterday = Timestamp.from(Instant.now().minus(1, ChronoUnit.DAYS));
		QueryExecutionUtility.executeUpdate(securityDb, update, ps -> {
			ps.setTimestamp(1, yesterday);
			ps.setString(2, userId);
			ps.setString(3, id);
		});
	}
}
