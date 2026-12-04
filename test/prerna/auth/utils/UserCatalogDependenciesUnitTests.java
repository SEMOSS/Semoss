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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

/**
 * What a catalog item depends on as a signed in user may see it, against a
 * disposable security database: an agent uses a vector database, which uses a
 * model. Each test gives the member the access it is about.
 */
public class UserCatalogDependenciesUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String NATIVE = AuthProvider.NATIVE.getLabel();
	private static final String MEMBER_ID = "memberid";
	private static final String AGENT = "agent1";
	private static final String OTHER_AGENT = "agent2";
	private static final String VECTOR = "vector1";
	private static final String MODEL = "model1";
	private static final String AGENT_TYPE = "WORKSPACE";
	private static final String VECTOR_TYPE = "VECTOR";
	private static final String MODEL_TYPE = "MODEL";
	private static final String READ_ONLY = "READ_ONLY";

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User admin;
	private User member;

	@BeforeEach
	void setup() throws Exception {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		member = UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.createEngine(MODEL, "Model", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createEngine(VECTOR, "Vector", IEngine.CATALOG_TYPE.VECTOR, admin);
		UnitTestSecurityAuthUtils.createProjectOfType(AGENT, "Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, VECTOR, VECTOR_TYPE, CatalogDependencyRole.KNOWLEDGE, null);
		uses(VECTOR, VECTOR_TYPE, MODEL, MODEL_TYPE, CatalogDependencyRole.EMBEDDER, "Embeds");
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);
		SecurityModelUsageLimitUtils.markChanged();
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void eachDependencyIsSentOnceWithWhatItIsAndTheUsersOwnAccess() throws Exception {
		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(admin);
		teams.addGroup(admin, "team", "CUSTOM", "the member's team");
		teams.addUserToGroup(admin, "team", MEMBER_ID, NATIVE, null);
		teams.addGroupEnginePermission(admin, "team", "CUSTOM", VECTOR, 1, null);
		SecurityEngineUtils.setEngineGlobal(admin, MODEL, true);
		SecurityEngineUtils.updateEngineMetadata(admin, MODEL,
				Map.of("description", "A model", "tag", List.of("fast", "open")));

		Map<String, Object> read = dependenciesOf(member, AGENT);

		assertEquals(Set.of("dependencies", "dependencyIds", "links"), read.keySet());
		assertEquals(List.of(VECTOR), read.get("dependencyIds"));
		Map<String, Map<String, Object>> nodes = nodesOf(read);
		assertEquals(Set.of(VECTOR, MODEL), nodes.keySet());

		Map<String, Object> vector = nodes.get(VECTOR);
		assertEquals(VECTOR_TYPE, vector.get("catalog_type"));
		assertEquals("Vector", vector.get("catalog_name"));
		assertEquals(false, vector.get("is_private"));
		assertEquals(false, vector.get("catalog_global"));
		assertEquals(false, vector.get("catalog_discoverable"));
		assertEquals("OWNER", vector.get("permission_name"));
		assertNull(vector.get("access_permission"));
		assertEquals(true, vector.get("can_view_dependencies"));
		assertEquals(List.of(MODEL), vector.get("dependencies"));

		Map<String, Object> model = nodes.get(MODEL);
		assertEquals(MODEL_TYPE, model.get("catalog_type"));
		assertEquals("Model", model.get("catalog_name"));
		assertEquals(false, model.get("is_private"));
		assertEquals(true, model.get("catalog_global"));
		assertNull(model.get("permission_name"));
		assertEquals("A model", model.get("description"));
		assertEquals(Set.of("fast", "open"), Set.of(String.valueOf(model.get("tags")).split(",")));
		assertNotNull(model.get("catalog_date_created"));
		assertEquals(true, model.get("can_view_dependencies"));
		assertEquals(List.of(), model.get("dependencies"));

		List<Map<String, Object>> links = linksOf(read);
		assertEquals(2, links.size());
		Map<String, Object> knowledge = linkBetween(links, AGENT, VECTOR, "KNOWLEDGE");
		assertEquals(true, knowledge.get("is_automatic"));
		assertNull(knowledge.get("dependency_name"));
		assertNull(knowledge.get("dependency_description"));
		Map<String, Object> embedder = linkBetween(links, VECTOR, MODEL, "EMBEDDER");
		assertEquals(true, embedder.get("is_automatic"));
		assertEquals("Embeds", embedder.get("dependency_description"));
	}

	@Test
	void aDependencyPrivateToTheUserIsItsIdAndTypeAndNothingBelowItIsRead() {
		Map<String, Object> read = dependenciesOf(member, AGENT);

		assertEquals(List.of(VECTOR), read.get("dependencyIds"));
		Map<String, Map<String, Object>> nodes = nodesOf(read);
		assertEquals(Set.of(VECTOR), nodes.keySet());
		Map<String, Object> vector = nodes.get(VECTOR);
		assertEquals(true, vector.get("is_private"));
		assertEquals(VECTOR_TYPE, vector.get("catalog_type"));
		for (String whatItIs : List.of("catalog_name", "catalog_subtype", "catalog_date_created", "description",
				"tags")) {
			assertFalse(vector.containsKey(whatItIs), whatItIs);
		}
		assertNull(vector.get("permission_name"));
		assertEquals(false, vector.get("can_view_dependencies"));
		assertFalse(vector.containsKey("dependencies"));
		assertEquals(1, linksOf(read).size());
		assertNotNull(linkBetween(linksOf(read), AGENT, VECTOR, "KNOWLEDGE"));
		assertFalse(read.toString().contains(MODEL));
		assertFalse(read.toString().contains("Vector"));
	}

	@Test
	void aDiscoverableDependencyTheUserCannotUseSaysWhatItIsAndTheRequestThatWaits() throws Exception {
		SecurityEngineUtils.setEngineDiscoverable(admin, VECTOR, true);

		Map<String, Map<String, Object>> nodes = nodesOf(dependenciesOf(member, AGENT));
		assertEquals(Set.of(VECTOR), nodes.keySet());
		Map<String, Object> vector = nodes.get(VECTOR);
		assertEquals(false, vector.get("is_private"));
		assertEquals("Vector", vector.get("catalog_name"));
		assertEquals(true, vector.get("catalog_discoverable"));
		assertEquals(false, vector.get("catalog_global"));
		assertNull(vector.get("permission_name"));
		assertNull(vector.get("access_permission"));
		assertEquals(false, vector.get("can_view_dependencies"));
		assertFalse(vector.containsKey("dependencies"));

		SecurityEngineUtils.setUserAccessRequest(MEMBER_ID, NATIVE, VECTOR, "to read it",
				AccessPermissionEnum.READ_ONLY.getId(), member);

		Object requested = nodesOf(dependenciesOf(member, AGENT)).get(VECTOR).get("access_permission");
		assertTrue(requested instanceof Number);
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), ((Number) requested).intValue());
	}

	@Test
	void aGrantGivenToAnyOfTheUsersLoginsCounts() throws Exception {
		AccessToken github = new AccessToken();
		github.setId("membergithub");
		github.setName("membername");
		github.setProvider(AuthProvider.GITHUB);
		SecurityUpdateUtils.addOAuthUser(github);
		member.setAccessToken(github);
		assertEquals(MEMBER_ID, member.getPrimaryLoginToken().getId());
		SecurityEngineUtils.addEngineUserPermissions(admin, VECTOR, List
				.of(Map.of("userid", "membergithub", "type", AuthProvider.GITHUB.getLabel(), "permission", "EDIT")));

		Map<String, Map<String, Object>> nodes = nodesOf(dependenciesOf(member, AGENT));

		assertEquals(Set.of(VECTOR, MODEL), nodes.keySet());
		assertEquals(false, nodes.get(VECTOR).get("is_private"));
		assertEquals("EDIT", nodes.get(VECTOR).get("permission_name"));
		assertEquals("Vector", nodes.get(VECTOR).get("catalog_name"));
	}

	@Test
	void aGrantThatHasEndedDoesNotCount() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, VECTOR, READ_ONLY);
		assertEquals(READ_ONLY, nodesOf(dependenciesOf(member, AGENT)).get(VECTOR).get("permission_name"));

		Timestamp yesterday = Timestamp.from(Instant.now().minus(1, ChronoUnit.DAYS));
		QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE ENGINEPERMISSION SET ENDDATE=? WHERE USERID=? AND ENGINEID=?", ps -> {
					ps.setTimestamp(1, yesterday);
					ps.setString(2, MEMBER_ID);
					ps.setString(3, VECTOR);
				});

		Map<String, Map<String, Object>> nodes = nodesOf(dependenciesOf(member, AGENT));
		assertEquals(Set.of(VECTOR), nodes.keySet());
		assertEquals(true, nodes.get(VECTOR).get("is_private"));
		assertNull(nodes.get(VECTOR).get("permission_name"));
	}

	@Test
	void aDependencyAboveOneTheUserCannotUseDoesNotLetThemViewAllBelowIt() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, VECTOR, READ_ONLY);

		Map<String, Map<String, Object>> nodes = nodesOf(dependenciesOf(member, AGENT));
		assertEquals(Set.of(VECTOR, MODEL), nodes.keySet());
		assertEquals(READ_ONLY, nodes.get(VECTOR).get("permission_name"));
		assertEquals(false, nodes.get(VECTOR).get("can_view_dependencies"));
		assertEquals(List.of(MODEL), nodes.get(VECTOR).get("dependencies"));
		assertEquals(true, nodes.get(MODEL).get("is_private"));
		assertEquals(false, nodes.get(MODEL).get("can_view_dependencies"));

		SecurityEngineUtils.setEngineGlobal(admin, MODEL, true);

		nodes = nodesOf(dependenciesOf(member, AGENT));
		assertEquals(true, nodes.get(VECTOR).get("can_view_dependencies"));
		assertEquals(true, nodes.get(MODEL).get("can_view_dependencies"));
	}

	@Test
	void aCycleEndsWithEachDependencyOnce() {
		UnitTestSecurityAuthUtils.createProjectOfType(OTHER_AGENT, "Other Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, OTHER_AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);
		uses(OTHER_AGENT, AGENT_TYPE, AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);

		Map<String, Object> read = dependenciesOf(admin, AGENT);

		assertEquals(4, ((List<?>) read.get("dependencies")).size());
		Map<String, Map<String, Object>> nodes = nodesOf(read);
		assertEquals(Set.of(OTHER_AGENT, VECTOR, MODEL, AGENT), nodes.keySet());
		assertEquals(Set.of(OTHER_AGENT, VECTOR), Set.copyOf((List<?>) read.get("dependencyIds")));
		assertEquals(List.of(AGENT), nodes.get(OTHER_AGENT).get("dependencies"));
		assertEquals(4, linksOf(read).size());
		assertNotNull(linkBetween(linksOf(read), OTHER_AGENT, AGENT, "SUBAGENT"));
		nodes.values().forEach(node -> assertEquals(true, node.get("can_view_dependencies")));
	}

	@Test
	void whatIsBelowADependencyIsFollowedAroundACycle() throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType(OTHER_AGENT, "Other Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, OTHER_AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);
		uses(OTHER_AGENT, AGENT_TYPE, AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, OTHER_AGENT, MEMBER_ID, READ_ONLY);

		Map<String, Map<String, Object>> nodes = nodesOf(dependenciesOf(member, AGENT));

		assertEquals(Set.of(OTHER_AGENT, VECTOR, AGENT), nodes.keySet());
		assertEquals(true, nodes.get(VECTOR).get("is_private"));
		assertEquals(false, nodes.get(AGENT).get("can_view_dependencies"));
		assertEquals(false, nodes.get(OTHER_AGENT).get("can_view_dependencies"));
	}

	@Test
	void oneDependencyInTwoRolesIsOneNodeAndALinkForEachRole() {
		SecurityCatalogDependencyUtils.setManualDependencies(admin, AGENT, AGENT_TYPE, List.of(new Dependency(VECTOR,
				VECTOR_TYPE, false, CatalogDependencyRole.MANUAL, "docs", "Where answers come from")));

		Map<String, Object> read = dependenciesOf(admin, AGENT);

		assertEquals(List.of(VECTOR), read.get("dependencyIds"));
		assertEquals(2, ((List<?>) read.get("dependencies")).size());
		List<Map<String, Object>> links = linksOf(read);
		assertEquals(3, links.size());
		Map<String, Object> manual = linkBetween(links, AGENT, VECTOR, "MANUAL");
		assertEquals(false, manual.get("is_automatic"));
		assertEquals("docs", manual.get("dependency_name"));
		assertEquals("Where answers come from", manual.get("dependency_description"));
		assertEquals(true, linkBetween(links, AGENT, VECTOR, "KNOWLEDGE").get("is_automatic"));
	}

	@Test
	void anEngineHasItsDisplayNameAndSubtypeAndAProjectHasNoSubtype() {
		SecurityEngineUtils.addEngine("function1", "function_one", "Function One", IEngine.CATALOG_TYPE.FUNCTION,
				"REST", null, false, admin);
		SecurityEngineUtils.addEngineOwner(admin, "function1");
		UnitTestSecurityAuthUtils.createProjectOfType(OTHER_AGENT, "Other Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, "function1", "FUNCTION", CatalogDependencyRole.TOOLBOX, null);
		uses(AGENT, AGENT_TYPE, OTHER_AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);

		Map<String, Map<String, Object>> nodes = nodesOf(dependenciesOf(admin, AGENT));

		assertEquals("Function One", nodes.get("function1").get("catalog_name"));
		assertEquals("FUNCTION", nodes.get("function1").get("catalog_type"));
		assertEquals("REST", nodes.get("function1").get("catalog_subtype"));
		assertEquals("Other Agent", nodes.get(OTHER_AGENT).get("catalog_name"));
		assertEquals(AGENT_TYPE, nodes.get(OTHER_AGENT).get("catalog_type"));
		assertNull(nodes.get(OTHER_AGENT).get("catalog_subtype"));
	}

	@Test
	void aProjectsDescriptionIsTheFirstByOrderAndItsTagsAreInTheirOrder() throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType(OTHER_AGENT, "Other Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, OTHER_AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);
		for (String[] metadata : new String[][] { { "description", "Written second", "1" }, { "tag", "later", "1" },
				{ "description", "Written first", "0" }, { "tag", "sooner", "0" } }) {
			QueryExecutionUtility.executeUpdate(securityDb,
					"INSERT INTO PROJECTMETA (PROJECTID, METAKEY, METAVALUE, METAORDER) VALUES (?, ?, ?, ?)", ps -> {
						ps.setString(1, OTHER_AGENT);
						ps.setString(2, metadata[0]);
						ps.setString(3, metadata[1]);
						ps.setInt(4, Integer.parseInt(metadata[2]));
					});
		}

		Map<String, Object> otherAgent = nodesOf(dependenciesOf(admin, AGENT)).get(OTHER_AGENT);

		assertEquals("Written first", otherAgent.get("description"));
		assertEquals("sooner,later", otherAgent.get("tags"));
	}

	/**
	 * Records that one item uses another, as a save of its configuration does.
	 *
	 * @param source      the item that has the dependency
	 * @param sourceType  its type
	 * @param target      the item it depends on
	 * @param targetType  that one's type
	 * @param role        why
	 * @param description what the link is for, or null
	 */
	private void uses(String source, String sourceType, String target, String targetType, CatalogDependencyRole role,
			String description) {
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, source, sourceType,
				List.of(new Dependency(target, targetType, true, role, null, description)));
	}

	/**
	 * Reads what a catalog item depends on, as a user.
	 *
	 * @param user      the signed in user
	 * @param catalogId the engine or project
	 * @return dependencies, dependencyIds and links
	 */
	private static Map<String, Object> dependenciesOf(User user, String catalogId) {
		return UserCatalogDependencies.read(user, catalogId);
	}

	private static Map<String, Map<String, Object>> nodesOf(Map<String, Object> read) {
		assertTrue(read.get("dependencies") instanceof List<?>);
		Map<String, Map<String, Object>> nodes = new LinkedHashMap<>();
		for (Object row : (List<?>) read.get("dependencies")) {
			Map<String, Object> node = ValueUtils.toStringKeyMap(row);
			assertNull(nodes.put(String.valueOf(node.get("catalog_id")), node));
		}
		return nodes;
	}

	private static List<Map<String, Object>> linksOf(Map<String, Object> read) {
		assertTrue(read.get("links") instanceof List<?>);
		List<Map<String, Object>> links = new ArrayList<>();
		for (Object row : (List<?>) read.get("links")) {
			links.add(ValueUtils.toStringKeyMap(row));
		}
		return links;
	}

	private static Map<String, Object> linkBetween(List<Map<String, Object>> links, String parentId, String catalogId,
			String role) {
		List<Map<String, Object>> found = links.stream().filter(link -> parentId.equals(link.get("parent_id"))
				&& catalogId.equals(link.get("catalog_id")) && role.equals(link.get("role"))).toList();
		assertEquals(1, found.size(), parentId + " to " + catalogId + " as " + role);
		return found.get(0);
	}
}
