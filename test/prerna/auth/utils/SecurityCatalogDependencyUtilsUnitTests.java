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
import static org.mockito.ArgumentMatchers.anyString;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.engine.impl.pipeline.PlatformOperation;
import prerna.reactor.security.CatalogDependencyDerivation;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * Dependencies of engines and projects, each kept with its own engine type or
 * project type.
 */
public class SecurityCatalogDependencyUtilsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User owner;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createEngine("function1", "Function", IEngine.CATALOG_TYPE.FUNCTION, owner);
		UnitTestSecurityAuthUtils.createEngine("model1", "Model", IEngine.CATALOG_TYPE.MODEL, owner);
		UnitTestSecurityAuthUtils.createEngine("database1", "Database", IEngine.CATALOG_TYPE.DATABASE, owner);
		UnitTestSecurityAuthUtils.createProjectOfType("skill1", "Skill", "SKILL", owner);
		UnitTestSecurityAuthUtils.createProjectOfType("notebook1", "Notebook", "NOTEBOOK", owner);
		UnitTestSecurityAuthUtils.createProjectOfType("automation1", "Automation", "AUTOMATION", owner);
	}

	@AfterEach
	void cleanup() throws SQLException {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void anEngineOwnsDependenciesOnEnginesAndProjects() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("model1", "MODEL"), new Dependency("skill1", "SKILL")));

		List<Map<String, Object>> details = SecurityCatalogDependencyUtils.getDependencyDetails("function1");
		Map<String, Map<String, Object>> byId = byCatalogId(details);
		assertEquals("MODEL", byId.get("model1").get("catalog_type"));
		assertEquals("Model", byId.get("model1").get("catalog_name"));
		assertEquals("SKILL", byId.get("skill1").get("catalog_type"));
		assertEquals("Skill", byId.get("skill1").get("catalog_name"));
		assertEquals("FUNCTION", queryString("SELECT DISTINCT CATALOGTYPE FROM CATALOGDEPENDENCIES"));
	}

	@Test
	void aProjectOwnsDependenciesOnEnginesAndProjects() {
		List<String> failed = new ArrayList<>();
		List<Dependency> used = new ArrayList<>();
		for (Dependency found : SecurityCatalogDependencyUtils
				.resolveDependencies(List.of("database1", "notebook1", "missing"), failed)) {
			used.add(automatic(found.id(), found.type(), CatalogDependencyRole.AUTOMATION_NODE));
		}
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "automation1", "AUTOMATION",
				List.of(CatalogDependencyRole.AUTOMATION_NODE), used);

		assertEquals(List.of("missing"), failed);
		Map<String, Map<String, Object>> byId = byCatalogId(
				SecurityCatalogDependencyUtils.getDependencies("automation1"));
		assertEquals("DATABASE", byId.get("database1").get("catalog_type"));
		assertEquals("NOTEBOOK", byId.get("notebook1").get("catalog_type"));
		assertEquals(2, byId.size());
	}

	@Test
	void setDependencies_replacesAndSkipsTheItemItselfAndRepeats() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("model1", "MODEL")));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("database1", "DATABASE"), new Dependency("database1", "DATABASE"),
						new Dependency("function1", "FUNCTION")));

		assertEquals(List.of("database1"), ids(SecurityCatalogDependencyUtils.getDependencies("function1")));
	}

	@Test
	void addAutomaticDependencies_keepsTheOnesThere() {
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "function1", "FUNCTION",
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.TOOLBOX)));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "function1", "FUNCTION",
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.TOOLBOX),
						automatic("skill1", "SKILL", CatalogDependencyRole.SKILL)));

		assertEquals(2, SecurityCatalogDependencyUtils.getDependencyDetails("function1").size());
	}

	/**
	 * Saving the automation again keeps the manual dependency, and setting the
	 * manual dependencies keeps the automatic one.
	 */
	@Test
	void manualAndAutomaticDependenciesAreSavedApart() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "automation1", "AUTOMATION",
				List.of(Dependency.manual("database1", "DATABASE", "salesDb", "Sales numbers")));
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "automation1", "AUTOMATION",
				List.of(CatalogDependencyRole.AUTOMATION_NODE),
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.AUTOMATION_NODE)));

		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "automation1", "AUTOMATION",
				List.of(CatalogDependencyRole.AUTOMATION_NODE),
				List.of(automatic("function1", "FUNCTION", CatalogDependencyRole.AUTOMATION_NODE)));
		Map<String, Map<String, Object>> byId = byCatalogId(
				SecurityCatalogDependencyUtils.getDependencyDetails("automation1"));
		assertEquals(Set.of("database1", "function1"), byId.keySet());
		assertEquals(false, byId.get("database1").get("is_automatic"));
		assertEquals("MANUAL", byId.get("database1").get("role"));
		assertEquals("salesDb", byId.get("database1").get("dependency_name"));
		assertEquals("Sales numbers", byId.get("database1").get("dependency_description"));
		assertEquals(true, byId.get("function1").get("is_automatic"));
		assertEquals("AUTOMATION_NODE", byId.get("function1").get("role"));
		assertNull(byId.get("function1").get("dependency_name"));

		SecurityCatalogDependencyUtils.setManualDependencies(owner, "automation1", "AUTOMATION", List.of());
		assertEquals(List.of("function1"), ids(SecurityCatalogDependencyUtils.getDependencies("automation1")));
	}

	@Test
	void syncAutomaticDependencies_replacesOnlyItsOwnRoles() {
		UnitTestSecurityAuthUtils.createEngine("guardrail1", "Guardrail", IEngine.CATALOG_TYPE.GUARDRAIL, owner);
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "model1", "MODEL",
				List.of(CatalogDependencyRole.GUARDRAIL),
				List.of(automatic("guardrail1", "GUARDRAIL", CatalogDependencyRole.GUARDRAIL)));
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "model1", "MODEL",
				CatalogDependencyDerivation.ROUTER_ROLES,
				List.of(automatic("function1", "FUNCTION", CatalogDependencyRole.ROUTE_MODEL)));

		assertEquals(Set.of("guardrail1", "function1"),
				new HashSet<>(ids(SecurityCatalogDependencyUtils.getDependencies("model1"))));
		assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "model1", "MODEL",
						List.of(CatalogDependencyRole.GUARDRAIL),
						List.of(automatic("function1", "FUNCTION", CatalogDependencyRole.ROUTE_MODEL))));
	}

	@Test
	void aDependencyWithTwoRolesIsTwoLinksAndOneDependency() {
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "model1", "MODEL",
				CatalogDependencyDerivation.ROUTER_ROLES,
				List.of(automatic("function1", "FUNCTION", CatalogDependencyRole.ROUTE_MODEL),
						automatic("function1", "FUNCTION", CatalogDependencyRole.ROUTER_FALLBACK)));

		assertEquals(2, SecurityCatalogDependencyUtils.getDependencyDetails("model1").size());
		assertEquals(List.of("function1"), ids(SecurityCatalogDependencyUtils.getDependencies("model1")));
	}

	@Test
	void anAutomaticDependencyReplacesARowFromBeforeTheColumn() throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO CATALOGDEPENDENCIES (CATALOGID, CATALOGTYPE, DEPENDENCYID, DEPENDENCYTYPE) "
						+ "VALUES ('automation1', 'AUTOMATION', 'model1', 'MODEL')",
				QueryExecutionUtility.NO_PARAMETERS);
		CatalogDependencyLinks.markChanged();
		Map<String, Object> legacy = SecurityCatalogDependencyUtils.getDependencyDetails("automation1").get(0);
		assertEquals(false, legacy.get("is_automatic"));
		assertEquals("MANUAL", legacy.get("role"));

		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "automation1", "AUTOMATION",
				List.of(CatalogDependencyRole.AUTOMATION_NODE),
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.AUTOMATION_NODE)));

		List<Map<String, Object>> rows = SecurityCatalogDependencyUtils.getDependencyDetails("automation1");
		assertEquals(1, rows.size());
		assertEquals(true, rows.get(0).get("is_automatic"));
	}

	@Test
	void setManualDependencies_rejectsTwoWithOneName() {
		assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.setManualDependencies(owner, "automation1", "AUTOMATION",
						List.of(Dependency.manual("model1", "MODEL", "llm", null),
								Dependency.manual("database1", "DATABASE", "LLM", null))));
		assertTrue(SecurityCatalogDependencyUtils.getDependencies("automation1").isEmpty());
	}

	@Test
	void removeAutomaticDependency_keepsAManualOneOnTheSameItem() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "automation1", "AUTOMATION",
				List.of(new Dependency("skill1", "SKILL")));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "automation1", "AUTOMATION",
				List.of(automatic("skill1", "SKILL", CatalogDependencyRole.SKILL)));

		SecurityCatalogDependencyUtils.removeAutomaticDependency(owner, "automation1", "AUTOMATION", "skill1",
				CatalogDependencyRole.SKILL);

		List<Map<String, Object>> rows = SecurityCatalogDependencyUtils.getDependencyDetails("automation1");
		assertEquals(1, rows.size());
		assertEquals("MANUAL", rows.get(0).get("role"));
	}

	@Test
	void aUserWhoCannotEditTheItemWritesNoneOfItsDependencies() {
		User stranger = UnitTestSecurityAuthUtils.createUser("stranger", false);
		List<Dependency> skill = List.of(automatic("skill1", "SKILL", CatalogDependencyRole.SKILL));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "automation1", "AUTOMATION", skill);

		assertThrows(IllegalArgumentException.class, () -> SecurityCatalogDependencyUtils
				.setManualDependencies(stranger, "function1", "FUNCTION", List.of(new Dependency("model1", "MODEL"))));
		assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.syncAutomaticDependencies(stranger, "automation1", "AUTOMATION",
						List.of(CatalogDependencyRole.SKILL), List.of()));
		assertThrows(IllegalArgumentException.class, () -> SecurityCatalogDependencyUtils
				.addAutomaticDependencies(stranger, "function1", "FUNCTION", skill));
		assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.removeAutomaticDependency(stranger, "automation1", "AUTOMATION",
						"skill1", CatalogDependencyRole.SKILL));
		assertThrows(IllegalArgumentException.class, () -> SecurityCatalogDependencyUtils
				.replaceAllDependencies(stranger, "automation1", "AUTOMATION", List.of()));

		assertTrue(SecurityCatalogDependencyUtils.getDependencies("function1").isEmpty());
		assertEquals(1, SecurityCatalogDependencyUtils.countAutomaticDependencies("automation1"));
	}

	@Test
	void aWriteWithNoUserIsOnlyThePlatformsOwnWork() {
		List<Dependency> skill = List.of(automatic("skill1", "SKILL", CatalogDependencyRole.SKILL));

		assertThrows(IllegalArgumentException.class, () -> SecurityCatalogDependencyUtils.addAutomaticDependencies(null,
				"automation1", "AUTOMATION", skill));
		assertEquals(0, SecurityCatalogDependencyUtils.countAutomaticDependencies("automation1"));

		try (PlatformOperation operation = PlatformOperation.begin("catalog dependency test")) {
			SecurityCatalogDependencyUtils.addAutomaticDependencies(null, "automation1", "AUTOMATION", skill);
		}
		assertEquals(1, SecurityCatalogDependencyUtils.countAutomaticDependencies("automation1"));
	}

	@Test
	void exportsKeepTheLink() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "automation1", "AUTOMATION",
				List.of(Dependency.manual("database1", "DATABASE", "salesDb", "Sales numbers")));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "automation1", "AUTOMATION",
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.AUTOMATION_NODE)));

		List<Dependency> exported = SecurityCatalogDependencyUtils
				.fromExported(SecurityCatalogDependencyUtils.getDependencyDetails("automation1"));

		assertTrue(exported.contains(Dependency.manual("database1", "DATABASE", "salesDb", "Sales numbers")));
		assertTrue(exported.contains(automatic("model1", "MODEL", CatalogDependencyRole.AUTOMATION_NODE)));
	}

	/**
	 * A clone gets every link, automatic and manual, as EngineCloneUtility copies
	 * them, and the source keeps its own.
	 */
	@Test
	void aCloneGetsTheSourcesLinksAsTheyAre() {
		UnitTestSecurityAuthUtils.createEngine("guardrail1", "Guardrail", IEngine.CATALOG_TYPE.GUARDRAIL, owner);
		UnitTestSecurityAuthUtils.createEngine("guardrail2", "Guardrail Copy", IEngine.CATALOG_TYPE.GUARDRAIL, owner);
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "guardrail1", "GUARDRAIL",
				CatalogDependencyDerivation.SMSS_ROLES,
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.JUDGE_MODEL)));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "guardrail1", "GUARDRAIL",
				List.of(Dependency.manual("database1", "DATABASE", "policies", "Policy tables")));

		SecurityCatalogDependencyUtils.replaceAllDependencies(owner, "guardrail2", "GUARDRAIL",
				SecurityCatalogDependencyUtils
						.fromExported(SecurityCatalogDependencyUtils.getDependencyDetails("guardrail1")));

		Map<String, Map<String, Object>> byId = byCatalogId(
				SecurityCatalogDependencyUtils.getDependencyDetails("guardrail2"));
		assertEquals(Set.of("model1", "database1"), byId.keySet());
		assertEquals("JUDGE_MODEL", byId.get("model1").get("role"));
		assertEquals(true, byId.get("model1").get("is_automatic"));
		assertEquals("MANUAL", byId.get("database1").get("role"));
		assertEquals("policies", byId.get("database1").get("dependency_name"));
		assertEquals("Policy tables", byId.get("database1").get("dependency_description"));
		assertEquals(2, SecurityCatalogDependencyUtils.getDependencyDetails("guardrail1").size());
	}

	/**
	 * Each item is listed once: the skill, its model, and the function itself where
	 * the cycle closes.
	 */
	@Test
	void getDependencies_followsEnginesAndProjectsAndEndsOnACycle() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("skill1", "SKILL")));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "skill1", "SKILL",
				List.of(new Dependency("model1", "MODEL"), new Dependency("function1", "FUNCTION")));

		List<Map<String, Object>> all = SecurityCatalogDependencyUtils.getDependencies("function1", true);

		assertEquals(3, all.size());
		assertEquals(Set.of("skill1", "model1", "function1"), new HashSet<>(ids(all)));
	}

	@Test
	void permissionsBranchOnTheOwnersType() {
		User other = UnitTestSecurityAuthUtils.createUser("other", false);
		assertTrue(SecurityCatalogDependencyUtils.userCanEdit(owner, "function1", "FUNCTION"));
		assertTrue(SecurityCatalogDependencyUtils.userCanEdit(owner, "skill1", "SKILL"));
		assertFalse(SecurityCatalogDependencyUtils.userCanEdit(other, "function1", "FUNCTION"));
		assertFalse(SecurityCatalogDependencyUtils.userCanView(other, "skill1", "SKILL"));
	}

	/**
	 * The type of an item is the one the security database has for its id; an id it
	 * has no item for is refused.
	 */
	@Test
	void resolveCatalogType_readsTheTypeTheSecurityDatabaseHas() {
		assertEquals("FUNCTION", SecurityCatalogDependencyUtils.resolveCatalogType("function1"));
		assertEquals("SKILL", SecurityCatalogDependencyUtils.resolveCatalogType("skill1"));

		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveCatalogType("missing"));
		assertEquals("No engine or project has the id missing", missing.getMessage());
	}

	/**
	 * A project whose PROJECT.TYPE is not a project type is an INSIGHTS project.
	 */
	@Test
	void resolveCatalogType_readsAProjectWithNoProjectTypeAsInsights() {
		UnitTestSecurityAuthUtils.createProject("legacyApp", "Legacy", owner);

		assertEquals("INSIGHTS", SecurityCatalogDependencyUtils.resolveCatalogType("legacyApp"));
	}

	@Test
	void anEngineWhoseTypeIsNotACatalogTypeIsNotACatalogItem() {
		UnitTestSecurityAuthUtils.createEngine("venv1", "Venv", IEngine.CATALOG_TYPE.VENV, owner);

		assertEquals("No engine or project has the id venv1", assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveCatalogType("venv1")).getMessage());
		assertEquals("Engine or project venv1 does not exist or user does not have access to view it",
				assertThrows(IllegalArgumentException.class,
						() -> SecurityCatalogDependencyUtils.resolveCatalogTypeForViewer(owner, "venv1")).getMessage());
		assertEquals("Engine or project venv1 does not exist or user does not have access to edit it",
				assertThrows(IllegalArgumentException.class,
						() -> SecurityCatalogDependencyUtils.resolveCatalogTypeForEditor(owner, "venv1")).getMessage());

		List<String> failed = new ArrayList<>();
		List<Dependency> dependencies = SecurityCatalogDependencyUtils
				.resolveDependencies(List.of("function1", "venv1", "skill1"), failed);
		assertEquals(List.of("function1", "skill1"), dependencies.stream().map(Dependency::id).toList());
		assertEquals(List.of("venv1"), failed);
	}

	@Test
	void resolveDependencies_readsEachIdOnceInOrderAndCollectsTheOnesWithNoType() {
		List<String> failed = new ArrayList<>();
		List<Dependency> dependencies = SecurityCatalogDependencyUtils
				.resolveDependencies(Arrays.asList("skill1", "missing", "function1", "skill1", null), failed);

		assertEquals(List.of("skill1", "function1"), dependencies.stream().map(Dependency::id).toList());
		assertEquals(List.of("SKILL", "FUNCTION"), dependencies.stream().map(Dependency::type).toList());
		assertEquals(List.of("missing"), failed);
	}

	@Test
	void aDelegatedPermissionIsNoneWhenATypeIsNotACatalogType() {
		assertNull(SecurityCatalogDependencyUtils.getDelegatedPermissionForLink("skill1", "RETIRED", "database1",
				"DATABASE", CatalogDependencyRole.MANUAL));
		assertNull(SecurityCatalogDependencyUtils.getDelegatedPermissionForLink("skill1", "SKILL", "database1",
				"RETIRED", CatalogDependencyRole.MANUAL));
		assertNull(SecurityCatalogDependencyUtils.getDelegatedPermissionForLink("skill1", null, "database1", null,
				CatalogDependencyRole.MANUAL));
		assertNull(SecurityCatalogDependencyUtils.getGranteeForLink("function1", "FUNCTION", "database1", "RETIRED",
				CatalogDependencyRole.MANUAL, "skill1"));
	}

	@Test
	void resolvingATypeForAViewerAnswersTheSameForAMissingItemAndOneTheyCannotView() {
		User other = UnitTestSecurityAuthUtils.createUser("other", false);
		assertEquals("SKILL", SecurityCatalogDependencyUtils.resolveCatalogTypeForViewer(owner, "skill1"));
		assertEquals("FUNCTION", SecurityCatalogDependencyUtils.resolveCatalogTypeForViewer(owner, "function1"));

		IllegalArgumentException cannotView = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveCatalogTypeForViewer(other, "skill1"));
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveCatalogTypeForViewer(other, "missing"));
		assertEquals("Engine or project skill1 does not exist or user does not have access to view it",
				cannotView.getMessage());
		assertEquals(cannotView.getMessage().replace("skill1", "missing"), missing.getMessage());
	}

	@Test
	void resolvingAVisibleTypeAcceptsADiscoverableItemTheUserCannotView() throws Exception {
		User other = UnitTestSecurityAuthUtils.createUser("other", false);
		SecurityEngineUtils.setEngineDiscoverable(owner, "function1", true);

		assertEquals("FUNCTION", SecurityCatalogDependencyUtils.resolveVisibleCatalogType(other, "function1"));
		assertEquals("SKILL", SecurityCatalogDependencyUtils.resolveVisibleCatalogType(owner, "skill1"));
		// skill1 is not discoverable, so it is answered as an id that does not exist
		IllegalArgumentException hidden = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveVisibleCatalogType(other, "skill1"));
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveVisibleCatalogType(other, "missing"));
		assertEquals("Engine or project skill1 does not exist or user does not have access to view it",
				hidden.getMessage());
		assertEquals(hidden.getMessage().replace("skill1", "missing"), missing.getMessage());
	}

	@Test
	void resolvingATypeForAnEditorAnswersTheSameForAMissingItemAndOneTheyCannotEdit() {
		User other = UnitTestSecurityAuthUtils.createUser("other", false);
		assertEquals("FUNCTION", SecurityCatalogDependencyUtils.resolveCatalogTypeForEditor(owner, "function1"));
		assertEquals("SKILL", SecurityCatalogDependencyUtils.resolveCatalogTypeForEditor(owner, "skill1"));

		IllegalArgumentException cannotEdit = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveCatalogTypeForEditor(other, "function1"));
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> SecurityCatalogDependencyUtils.resolveCatalogTypeForEditor(other, "missing"));
		assertEquals("Engine or project function1 does not exist or user does not have access to edit it",
				cannotEdit.getMessage());
		assertEquals(cannotEdit.getMessage().replace("function1", "missing"), missing.getMessage());
	}

	@Test
	void recordingAfterASaveRunsTheWriteAndKeepsTheSaveWhenItFails() {
		SecurityCatalogDependencyUtils.recordAfterSave("automation1",
				() -> SecurityCatalogDependencyUtils.syncAutomaticDependencies(owner, "automation1", "AUTOMATION",
						List.of(CatalogDependencyRole.AUTOMATION_NODE),
						List.of(automatic("function1", "FUNCTION", CatalogDependencyRole.AUTOMATION_NODE))));
		assertEquals(List.of("function1"), ids(SecurityCatalogDependencyUtils.getDependencyDetails("automation1")));

		assertDoesNotThrow(() -> SecurityCatalogDependencyUtils.recordAfterSave("automation1", () -> {
			throw new IllegalStateException("Unable to save the dependencies of automation1");
		}));
		assertEquals(List.of("function1"), ids(SecurityCatalogDependencyUtils.getDependencyDetails("automation1")));
	}

	/**
	 * The skill that depends on the deleted engine still lists it, so validating
	 * the skill shows it is gone.
	 */
	@Test
	void deletingAnEngineRemovesTheDependenciesItOwned() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("model1", "MODEL")));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "skill1", "SKILL",
				List.of(new Dependency("function1", "FUNCTION")));

		SecurityEngineUtils.deleteEngine(owner, "function1");

		assertTrue(SecurityCatalogDependencyUtils.getDependencies("function1").isEmpty());
		assertEquals(List.of("function1"), ids(SecurityCatalogDependencyUtils.getDependencies("skill1")));
	}

	@Test
	void fromExported_readsOldAndNewExports() {
		List<Dependency> dependencies = SecurityCatalogDependencyUtils
				.fromExported(List.of(Map.of("engine_id", "skill1", "engine_type", "PROJECT"),
						Map.of("catalog_id", "model1", "catalog_type", "MODEL"),
						Map.of("engine_id", "platformTool", "engine_type", "FUNCTION"),
						Map.of("engine_id", "unknownProject", "engine_type", "PROJECT")));

		assertEquals(List.of(new Dependency("skill1", "SKILL"), new Dependency("model1", "MODEL"),
				new Dependency("platformTool", "FUNCTION")), dependencies);
	}

	@Test
	void changingAProjectsTypeUpdatesTheLinksItHasAndTheLinksToIt() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("notebook1", "NOTEBOOK")));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "notebook1", "NOTEBOOK",
				List.of(new Dependency("model1", "MODEL")));

		SecurityProjectUtils.updateProject("notebook1", "Notebook", "CODE", null, false);

		assertEquals("CODE", SecurityCatalogDependencyUtils.getDependencies("function1").get(0).get("catalog_type"));
		assertEquals("CODE", queryString("SELECT CATALOGTYPE FROM CATALOGDEPENDENCIES WHERE CATALOGID='notebook1'"));
	}

	@Test
	void updateProjectType_leavesTheLinksForATypeThatIsNotAProjectType() throws Exception {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("notebook1", "NOTEBOOK")));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "notebook1", "NOTEBOOK",
				List.of(new Dependency("model1", "MODEL")));

		QueryExecutionUtility.write(securityDb, connection -> {
			SecurityCatalogDependencyUtils.updateProjectType(connection, "notebook1", "MODEL");
			SecurityCatalogDependencyUtils.updateProjectType(connection, "notebook1", "NOT_A_TYPE");
			SecurityCatalogDependencyUtils.updateProjectType(connection, "notebook1", null);
			return null;
		});

		assertEquals("NOTEBOOK",
				SecurityCatalogDependencyUtils.getDependencies("function1").get(0).get("catalog_type"));
		assertEquals("NOTEBOOK",
				queryString("SELECT CATALOGTYPE FROM CATALOGDEPENDENCIES WHERE CATALOGID='notebook1'"));
	}

	/**
	 * The function that depends on the deleted project still lists it, so its owner
	 * sees the project is gone.
	 */
	@Test
	void deletingAProjectRemovesTheDependenciesItOwned() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "notebook1", "NOTEBOOK",
				List.of(new Dependency("model1", "MODEL"), new Dependency("skill1", "SKILL")));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("notebook1", "NOTEBOOK")));

		SecurityProjectUtils.deleteProject(owner, "notebook1");

		assertTrue(SecurityCatalogDependencyUtils.getDependencies("notebook1").isEmpty());
		assertEquals(List.of("notebook1"), ids(SecurityCatalogDependencyUtils.getDependencies("function1")));
	}

	@Test
	void deleteAllDependencies_removesManualAndAutomaticAndKeepsTheLinksToTheItem() {
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "function1", "FUNCTION",
				List.of(new Dependency("database1", "DATABASE")));
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "function1", "FUNCTION",
				List.of(automatic("model1", "MODEL", CatalogDependencyRole.IMAGE_MODEL)));
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "skill1", "SKILL",
				List.of(new Dependency("function1", "FUNCTION")));

		SecurityCatalogDependencyUtils.deleteAllDependencies("function1");

		assertTrue(SecurityCatalogDependencyUtils.getDependencies("function1").isEmpty());
		assertEquals(List.of("function1"), ids(SecurityCatalogDependencyUtils.getDependencies("skill1")));
	}

	private static Dependency automatic(String id, String type, CatalogDependencyRole role) {
		return Dependency.automatic(id, type, role, "Derived for the test");
	}

	private static Map<String, Map<String, Object>> byCatalogId(List<Map<String, Object>> rows) {
		Map<String, Map<String, Object>> byId = new HashMap<>();
		for (Map<String, Object> row : rows) {
			byId.put((String) row.get("catalog_id"), row);
		}
		return byId;
	}

	@Test
	void givingAccess_leavesADependencyThatGivesTheProjectADelegatedPermission() throws Exception {
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "app1", "CODE",
				List.of(new Dependency("database1", "DATABASE"), new Dependency("function1", "FUNCTION")));
		givesReadOnly("database1", "app1");

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(owner, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);

		assertEquals(List.of("database1"), result.get("delegated"));
		assertEquals(List.of("function1"), result.get("accessGranted"));
		assertNull(SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
		assertEquals(3, SecurityEngineUtils.getUserEnginePermission("readerid", null, "function1"));
	}

	@Test
	void givingAccess_givesAccessWhereTheLinkRunsAsThePerson() throws Exception {
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("blocks1", "Blocks", "BLOCKS", owner);
		SecurityCatalogDependencyUtils.addAutomaticDependencies(owner, "blocks1", "BLOCKS",
				List.of(automatic("database1", "DATABASE", CatalogDependencyRole.BLOCK_ENGINE)));
		givesReadOnly("database1", "blocks1");

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(owner, "blocks1",
				"readerid", "NATIVE", "READ_ONLY", null);

		assertEquals(List.of(), result.get("delegated"));
		assertEquals(List.of("database1"), result.get("accessGranted"));
		assertEquals(3, SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
	}

	@Test
	void givingAccess_leavesADependencyATeamGivesAtThatLevelAndGivesAHigherOne() throws Exception {
		User admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "app1", "CODE",
				List.of(new Dependency("database1", "DATABASE")));
		theTeamOf(admin, "readerid").addGroupEnginePermission(admin, "team", "CUSTOM", "database1", 3, null);

		Map<String, Object> asReader = SecurityCatalogDependencyUtils.giveAccessToDependencies(owner, "app1",
				"readerid", "NATIVE", "READ_ONLY", null);

		assertEquals(List.of("database1"), asReader.get("accessThroughTeam"));
		assertEquals(List.of(), asReader.get("accessGranted"));
		assertNull(SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));

		Map<String, Object> asEditor = SecurityCatalogDependencyUtils.giveAccessToDependencies(owner, "app1",
				"readerid", "NATIVE", "EDIT", null);

		assertEquals(List.of(), asEditor.get("accessThroughTeam"));
		assertEquals(List.of("database1"), asEditor.get("accessGranted"));
		assertEquals(2, SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
	}

	@Test
	void givingAccess_reportsALevelThePersonAlreadyHoldsOrExceeds() throws Exception {
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "app1", "CODE",
				List.of(new Dependency("database1", "DATABASE")));
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(owner, "readerid", "database1", "EDIT");

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(owner, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);

		assertEquals(List.of("database1"), result.get("alreadyHaveAccess"));
		assertEquals(2, SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
	}

	@Test
	void givingAccess_countsTheTeamsOfThePersonWhoGives() throws Exception {
		User admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		User sharer = UnitTestSecurityAuthUtils.createUser("sharer", false);
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "app1", "CODE",
				List.of(new Dependency("database1", "DATABASE")));
		theTeamOf(admin, "sharerid").addGroupEnginePermission(admin, "team", "CUSTOM", "database1", 1, null);
		assertNull(SecurityEngineUtils.getUserEnginePermission("sharerid", null, "database1"));

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(sharer, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);

		assertEquals(List.of("database1"), result.get("accessGranted"));
		assertEquals(List.of(), result.get("newRequestAdded"));
		assertEquals(3, SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
	}

	/**
	 * The sharer holds nothing on the database, so its owners are asked, and asking
	 * again reports the request that waits.
	 */
	@Test
	void givingAccess_reportsARequestThatAlreadyWaitsOnAnEngine() throws Exception {
		User sharer = UnitTestSecurityAuthUtils.createUser("sharer", false);
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "app1", "CODE",
				List.of(new Dependency("database1", "DATABASE")));

		Map<String, Object> first = SecurityCatalogDependencyUtils.giveAccessToDependencies(sharer, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);
		assertEquals(List.of("database1"), first.get("newRequestAdded"));

		Map<String, Object> second = SecurityCatalogDependencyUtils.giveAccessToDependencies(sharer, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);
		assertEquals(List.of("database1"), second.get("requestAlreadyExists"));
		assertEquals(List.of(), second.get("newRequestAdded"));
	}

	@Test
	void givingAccess_asksTheOwnersWhenThePersonWhoGivesIsReadOnlyThere() throws Exception {
		User sharer = UnitTestSecurityAuthUtils.createUser("sharer", false);
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		SecurityCatalogDependencyUtils.setManualDependencies(owner, "app1", "CODE",
				List.of(new Dependency("database1", "DATABASE")));
		SecurityEngineUtils.addEngineUser(owner, "sharerid", null, "database1", "READ_ONLY", null, null);

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(sharer, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);

		assertEquals(List.of("database1"), result.get("newRequestAdded"));
		assertEquals(List.of(), result.get("accessGranted"));
		assertNull(SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
	}

	@Test
	void givingAccess_readsAStoredTypeThatIsNoLongerACatalogTypeAsAnEngines() throws Exception {
		UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createProjectOfType("app1", "App", "CODE", owner);
		QueryExecutionUtility
				.executeUpdate(securityDb,
						"INSERT INTO CATALOGDEPENDENCIES (CATALOGID, CATALOGTYPE, DEPENDENCYID, DEPENDENCYTYPE) "
								+ "VALUES ('app1', 'CODE', 'database1', 'RETIRED')",
						QueryExecutionUtility.NO_PARAMETERS);
		CatalogDependencyLinks.markChanged();

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(owner, "app1", "readerid",
				"NATIVE", "READ_ONLY", null);

		assertEquals(List.of("database1"), result.get("accessGranted"));
		assertEquals(3, SecurityEngineUtils.getUserEnginePermission("readerid", null, "database1"));
	}

	/**
	 * Gives an app a read only delegated permission on an engine.
	 *
	 * @param engineId the engine that gives it
	 * @param appId    the app that gets it
	 */
	private void givesReadOnly(String engineId, String appId) throws Exception {
		try (MockedStatic<ModelUsageCost> prices = Mockito.mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineDelegatedPermission(owner, appId, "PROJECT", engineId, "READ_ONLY", null);
		}
	}

	/**
	 * Makes a custom team with one person in it.
	 *
	 * @param admin  an admin, who makes the team
	 * @param userId the person's id
	 * @return the team utilities, to give the team its permissions
	 */
	private static AdminSecurityGroupUtils theTeamOf(User admin, String userId) throws Exception {
		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(admin);
		teams.addGroup(admin, "team", "CUSTOM", "a team");
		teams.addUserToGroup(admin, "team", userId, "NATIVE", null);
		return teams;
	}

	private static List<String> ids(List<Map<String, Object>> rows) {
		List<String> ids = new ArrayList<>();
		for (Map<String, Object> row : rows) {
			ids.add((String) row.get("catalog_id"));
		}
		return ids;
	}

	private String queryString(String sql) {
		try {
			return QueryExecutionUtility.queryOne(securityDb, sql, QueryExecutionUtility.NO_PARAMETERS,
					rs -> rs.getString(1));
		} catch (Exception e) {
			throw new IllegalStateException(e);
		}
	}
}
