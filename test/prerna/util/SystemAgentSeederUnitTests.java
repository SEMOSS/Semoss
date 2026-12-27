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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.javatuples.Pair;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatcher;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.reactor.agent.config.AgentConfigLoader;
import prerna.reactor.security.CatalogDependencySync;

class SystemAgentSeederUnitTests {

	// system agents belong to no user
	private static final Pair<String, String> SYSTEM_OWNER = Pair.with(null, null);

	// the resource types a system agent's definition lists completely: its tools
	// and its skills
	private static final Set<String> MANAGED_TYPES = Set.of("PROJECT", "SKILL");

	@Test
	void officeAgentSeedsItsNameAndSkillsWithoutForcingAPresentationWorkflow() throws Exception {
		String id = Constants.AGENT_OFFICE;
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var workspaces = mockStatic(ModelInferenceLogsUtils.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			SystemAgentSeeder.seed(id);

			JSONObject config = savedConfig(workspaces, id, "Office Agent",
					resources -> resources.size() == 3
							&& resources.stream().allMatch(resource -> "SKILL".equals(resource.get("resource_type")))
							&& resources.stream().map(resource -> resource.get("resource_id")).toList()
									.equals(List.of("docx", "pptx", "xlsx")));
			String prompt = config.getString("system_prompt");
			assertFalse(prompt.isBlank());
			assertFalse(config.has("model_id"));
			assertFalse(config.getBoolean("greeting_enabled"));
			assertTrue(config.getBoolean("use_default_agent_tools"));

			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(id))
					.thenReturn(Map.of("name", "Office Agent", "system_prompt", prompt));
			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(id)).thenReturn(config);
			var loaded = AgentConfigLoader.load(mock(Room.class), null, "selected-model", Map.of(), Map.of(), 30, 0,
					id);
			assertEquals(prompt, loaded.getAuthoredPrompt());
			assertEquals("selected-model", loaded.getModelId());
			assertEquals(List.of("docx", "pptx", "xlsx"),
					loaded.getSkills().stream().map(skill -> skill.get("skill_id")).toList());
			assertTrue(loaded.useDefaultAgentTools());
			assertTrue(loaded.getDisabledDefaultTools().isEmpty());
			assertTrue(loaded.getMcps().isEmpty());
			assertFalse(loaded.hasPptxWorkflow());
			assertNull(loaded.getResultTool());
		}
	}

	@Test
	void analysisAgentsSeedNamedWorkspacesAndLoadTheirRuntimeSkills() throws Exception {
		for (var agent : Map.of(Constants.AGENT_DATABASE_EXPLORER, "Database Explorer",
				Constants.AGENT_NOTEBOOK_ANALYST, "Notebook Analyst").entrySet()) {
			String id = agent.getKey();
			try (var registry = mockStatic(SystemEngineRegistry.class);
					var workspaces = mockStatic(ModelInferenceLogsUtils.class);
					var projects = mockStatic(SecurityProjectUtils.class)) {
				registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
				projects.when(() -> SecurityProjectUtils.getProjectTypeForId(anyString())).thenReturn("CODE");
				SystemAgentSeeder.seed(id);
				JSONObject config = savedConfig(workspaces, id, agent.getValue(), resources -> resources.stream()
						.anyMatch(resource -> "python".equals(resource.get("resource_id"))));
				String prompt = config.getString("system_prompt");
				assertTrue(prompt.contains("Load") && prompt.contains("python"));
				if (Constants.AGENT_NOTEBOOK_ANALYST.equals(id)) {
					assertTrue(prompt.contains("public/main.ipynb"));
					assertTrue(prompt.contains("data-analysis"));
				}
				workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(id))
						.thenReturn(Map.of("name", agent.getValue(), "system_prompt", prompt));
				workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(id)).thenReturn(config);
				var loaded = AgentConfigLoader.load(mock(Room.class), null, "selected-model", Map.of(), Map.of(), 30, 0,
						id);
				assertEquals(prompt, loaded.getAuthoredPrompt());
				assertEquals("selected-model", loaded.getModelId());
				assertTrue(loaded.useDefaultAgentTools());
				assertEquals(SystemDefaultEngines.getSystemAgentSkills(id),
						loaded.getSkills().stream().map(skill -> skill.get("skill_id")).toList());
				assertFalse(loaded.hasPptxWorkflow());
			}
		}
	}

	@Test
	void newPptxAuthorSeedsPixabayAndItsSkillAndResolvesTheSystemReviewer() throws Exception {
		String id = Constants.AGENT_PPTX;
		assertTrue(SystemDefaultEngines.getSystemAgents().contains(id));
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var workspaces = mockStatic(ModelInferenceLogsUtils.class);
				var projects = mockStatic(SecurityProjectUtils.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.getProjectTypeForId(Constants.MCP_PIXABAY)).thenReturn("CODE");
			SystemAgentSeeder.seed(id);

			JSONObject config = savedConfig(workspaces, id, "PPTX Agent",
					resources -> resources.size() == 2
							&& resources.stream()
									.anyMatch(resource -> Constants.SKILL_PPTX.equals(resource.get("resource_id"))
											&& "SKILL".equals(resource.get("resource_type")))
							&& resources.stream()
									.anyMatch(resource -> Constants.MCP_PIXABAY.equals(resource.get("resource_id"))
											&& "PROJECT".equals(resource.get("resource_type"))
											&& "CODE".equals(resource.get("resource_subtype"))));
			String prompt = config.getString("system_prompt");
			projects.verify(() -> SecurityProjectUtils.getProjectTypeForId(Constants.MCP_PIXABAY));
			assertFalse(config.has("model_id"));

			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(id))
					.thenReturn(Map.of("name", "PPTX Agent", "system_prompt", prompt));
			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(id)).thenReturn(config);
			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(Constants.AGENT_PPTX_REVIEWER))
					.thenReturn(Map.of("name", "PPTX Reviewer", "is_active", true));
			var loaded = AgentConfigLoader.load(mock(Room.class), null, "selected-tool-model", Map.of(), Map.of(), 40,
					5, id);
			assertEquals(prompt, loaded.getAuthoredPrompt());
			assertEquals("selected-tool-model", loaded.getModelId());
			assertTrue(loaded.useDefaultAgentTools());
			assertEquals(List.of("pixabay"), loaded.getMcps().stream().map(mcp -> mcp.get("id")).toList());
			assertEquals(List.of(Constants.SKILL_PPTX),
					loaded.getSkills().stream().map(skill -> skill.get("skill_id")).toList());
			assertTrue(loaded.hasPptxWorkflow());
			assertEquals(1, loaded.getSubagents().size());
			var reviewer = loaded.getSubagents().getFirst();
			assertEquals(Constants.AGENT_PPTX_REVIEWER, reviewer.getWorkspaceId());
			assertEquals(loaded.getPptxWorkflow().get("reviewer_alias"), reviewer.getAlias());
			assertEquals(6, loaded.getPptxWorkflow().get("repair_turns"));
			assertEquals(600, loaded.getPptxWorkflow().get("review_timeout_seconds"));
			assertEquals(false, loaded.getPptxWorkflow().get("review_enabled"), "visual review is off by default");
			assertEquals(Set.of("InspectPptx", "ExecuteNodeCode"), loaded.getDisabledDefaultTools());
			assertEquals(Set.of(".claude/skills/pptx", ".semoss/pptx-workflow"), loaded.getReadOnlyPaths());
			assertNull(loaded.getResultTool());
			assertEquals(6, loaded.getFinishingTurns());
			assertTrue(loaded.getSpawnPolicy().getMaxSubagentDepth() > 0);
			assertEquals(2, loaded.getSpawnPolicy().getMaxSubagentsPerRun());
			assertEquals(1, loaded.getSpawnPolicy().getMaxSpawnsPerTurn());
		}
	}

	@Test
	void existingPptxAuthorRestoresPixabayAndItsSkillAndRemovesUnbundledResources() throws Exception {
		String id = Constants.AGENT_PPTX;
		try (var db = new JdbcTestDatabase(); var projects = mockStatic(SecurityProjectUtils.class)) {
			workspaceTables(db);
			db.registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.getProjectTypeForId(Constants.MCP_PIXABAY)).thenReturn("CODE");
			db.execute(
					"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, SYSTEM_PROMPT, IS_ACTIVE) VALUES ('" + id
							+ "', 'Drifted author', 'Old prompt', TRUE)",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('kept', '" + id + "', '" + Constants.SKILL_PPTX
							+ "', 'SKILL', NULL), ('unbundled-tool', '" + id
							+ "', 'local-image-mcp', 'PROJECT', 'CODE'), ('unbundled-skill', '" + id
							+ "', 'app-bootstrap', 'SKILL', NULL), ('prompt', '" + id
							+ "', 'saved-prompt', 'PROMPT', NULL)");

			SystemAgentSeeder.seed(id);

			assertEquals(1, db.count("WORKSPACE"));
			assertEquals("PPTX Agent", db.value("SELECT NAME FROM WORKSPACE"));
			JSONObject config = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals(config.getString("system_prompt"), db.value("SELECT SYSTEM_PROMPT FROM WORKSPACE"));
			assertEquals(Constants.AGENT_PPTX_REVIEWER,
					config.getJSONArray("subagents").getJSONObject(0).getString("workspaceId"));
			assertEquals(1, config.getJSONArray("mcps").length());
			assertEquals("pixabay", config.getJSONArray("mcps").getJSONObject(0).getString("id"));
			// the bundled skill keeps its row, Pixabay comes back, the unbundled tool and
			// skill are removed, and the saved prompt, a type the seed does not manage,
			// stays
			assertEquals("kept", db.value("SELECT WORKSPACE_RESOURCE_ID FROM WORKSPACE_RESOURCE WHERE RESOURCE_ID = '"
					+ Constants.SKILL_PPTX + "'"));
			assertEquals("CODE", db.value("SELECT RESOURCE_SUBTYPE FROM WORKSPACE_RESOURCE WHERE RESOURCE_ID = '"
					+ Constants.MCP_PIXABAY + "'"));
			assertEquals(Set.of(Constants.SKILL_PPTX, Constants.MCP_PIXABAY, "saved-prompt"), resourceIds(db));
		}
	}

	@Test
	void newReviewerSeedsAnOwnerlessWorkspaceAndLoadsItsRuntimePolicy() throws Exception {
		String id = Constants.AGENT_PPTX_REVIEWER;
		assertTrue(SystemDefaultEngines.getSystemAgents().contains(id));
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var workspaces = mockStatic(ModelInferenceLogsUtils.class);
				var projects = mockStatic(SecurityProjectUtils.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			SystemAgentSeeder.seed(id);

			JSONObject config = savedConfig(workspaces, id, "PPTX Reviewer", resources -> resources.isEmpty());
			String prompt = config.getString("system_prompt");
			projects.verifyNoInteractions();
			assertFalse(config.has("model_id"));
			assertFalse(config.getJSONObject("tool_policy").has("parameter_defaults"));

			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(id))
					.thenReturn(Map.of("name", "PPTX Reviewer", "system_prompt", prompt));
			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(id)).thenReturn(config);
			var loaded = AgentConfigLoader.load(mock(Room.class), null, "selected-tool-model", Map.of(), Map.of(), 40,
					5, id);
			assertEquals(prompt, loaded.getAuthoredPrompt());
			assertEquals("selected-tool-model", loaded.getModelId());
			assertTrue(loaded.useDefaultAgentTools());
			assertEquals("InspectPptx", loaded.getResultTool());
			assertEquals(Set.of("WriteFile", "EditFile", "MultiEdit", "MoveFile", "DeleteFile", "BashCommand",
					"ExecuteNodeCode", "TodoWrite"), loaded.getDisabledDefaultTools());
			assertFalse(loaded.getDisabledDefaultTools().contains("InspectPptx"));
			assertTrue(loaded.getMcps().isEmpty());
			assertTrue(loaded.getSkills().isEmpty());
			assertTrue(loaded.getSubagents().isEmpty());
			assertTrue(loaded.getRunHooks().isEmpty());
			assertTrue(loaded.getToolHooks().isEmpty());
			assertEquals(3, loaded.getBudgets().getMaxTurns());
			assertEquals(0, loaded.getBudgets().getMaxReflections());
			assertEquals(900, loaded.getBudgets().getMaxSeconds());
			assertEquals(0, loaded.getSpawnPolicy().getMaxSubagentDepth());
			assertEquals(0, loaded.getSpawnPolicy().getMaxSubagentsPerRun());
			assertEquals(0, loaded.getSpawnPolicy().getMaxSpawnsPerTurn());
		}
	}

	@Test
	void repeatedReviewerSeedingRepairsConfigAndPrunesUnwantedResources() throws Exception {
		String id = Constants.AGENT_PPTX_REVIEWER;
		try (var db = new JdbcTestDatabase()) {
			workspaceTables(db);
			db.registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			db.execute("INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, SYSTEM_PROMPT, CONFIG_JSON, IS_ACTIVE) VALUES ('"
					+ id + "', 'Drifted reviewer', 'Drifted prompt', '{\"mcps\":[{\"id\":\"node-builder\"}]}', TRUE)",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('tool', '" + id
							+ "', 'node-builder', 'PROJECT', 'CODE'), ('skill', '" + id + "', 'pptx', 'SKILL', NULL)");

			SystemAgentSeeder.seed(id);
			JSONObject first = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			SystemAgentSeeder.seed(id);
			JSONObject second = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));

			assertTrue(first.similar(second));
			assertEquals(0, first.getJSONArray("mcps").length());
			assertEquals(0, first.getJSONArray("skills").length());
			assertEquals(1, db.count("WORKSPACE"));
			assertEquals("PPTX Reviewer", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals(first.getString("system_prompt"), db.value("SELECT SYSTEM_PROMPT FROM WORKSPACE"));
			assertEquals(0, db.count("WORKSPACE_RESOURCE"));
		}
	}

	@Test
	void appBuilderSeedsItsExplicitSkillsAndUnrestrictedPolicy() throws Exception {
		String id = Constants.AGENT_APP_BUILDER;
		List<String> expectedSkills = List.of("agent-run", "app-bootstrap", "app-data", "build-and-publish", "database",
				"exports", "file-uploads", "frontend-design", "functions", "mcp", "model", "pagination", "permissions",
				"python", "room", "storage", "user", "vector");
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var workspaces = mockStatic(ModelInferenceLogsUtils.class);
				var projects = mockStatic(SecurityProjectUtils.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.getProjectTypeForId(anyString())).thenReturn("CODE");
			SystemAgentSeeder.seed(id);

			JSONObject config = savedConfig(workspaces, id, "App Building Agent",
					resources -> resources.size() == SystemDefaultEngines.getSystemAgentMCPs(id).size()
							+ expectedSkills.size()
							&& resources.stream()
									.noneMatch(resource -> Constants.SKILL_PPTX.equals(resource.get("resource_id"))));
			assertEquals(SystemDefaultEngines.getSystemAgentMCPs(id),
					config.getJSONArray("mcps").toList().stream().map(value -> ((Map<?, ?>) value).get("id")).toList());
			assertEquals(expectedSkills, config.getJSONArray("skills").toList().stream()
					.map(value -> ((Map<?, ?>) value).get("skill_id")).toList());
			assertFalse(config.has("tool_policy"));
			assertFalse(config.has("spawn_policy"));
			assertFalse(config.has("budgets"));
		}
	}

	@Test
	void disabledInferenceLogsDatabaseDoesNotWriteWorkspaceData() {
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var workspaces = mockStatic(ModelInferenceLogsUtils.class);
				var syncs = mockStatic(CatalogDependencySync.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(false);
			SystemAgentSeeder.seed(Constants.AGENT_PPTX_REVIEWER);
			SystemAgentSeeder.recordDependencies(Constants.AGENT_PPTX_REVIEWER);
			workspaces.verifyNoInteractions();
			syncs.verifyNoInteractions();
		}
	}

	@Test
	void aSeededAgentsDependenciesAreRecordedAfterTheSeedWithNoUser() {
		String id = Constants.AGENT_PPTX_REVIEWER;
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var workspaces = mockStatic(ModelInferenceLogsUtils.class);
				var syncs = mockStatic(CatalogDependencySync.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);

			SystemAgentSeeder.seed(id);
			workspaces.verify(() -> ModelInferenceLogsUtils.saveWorkspace(eq(id), eq(SYSTEM_OWNER), anyString(),
					anyString(), anyString(), any(), anyList(), eq(MANAGED_TYPES)));
			syncs.verifyNoInteractions();

			SystemAgentSeeder.recordDependencies(id);
			syncs.verify(() -> CatalogDependencySync.syncWorkspace(null, id));
		}
	}

	@Test
	void aDependencyWriteThatFailsIsLoggedAndTheNextAgentIsStillRecorded() {
		try (var registry = mockStatic(SystemEngineRegistry.class);
				var syncs = mockStatic(CatalogDependencySync.class)) {
			registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			syncs.when(() -> CatalogDependencySync.syncWorkspace(null, Constants.AGENT_PPTX))
					.thenThrow(new IllegalStateException("The resources of agent could not be read"));

			assertDoesNotThrow(() -> SystemAgentSeeder.recordDependencies(Constants.AGENT_PPTX));
			SystemAgentSeeder.recordDependencies(Constants.AGENT_PPTX_REVIEWER);

			syncs.verify(() -> CatalogDependencySync.syncWorkspace(null, Constants.AGENT_PPTX));
			syncs.verify(() -> CatalogDependencySync.syncWorkspace(null, Constants.AGENT_PPTX_REVIEWER));
		}
	}

	/**
	 * Verifies the one save of a seeded agent's workspace and returns the
	 * CONFIG_JSON it stored, after checking the SYSTEM_PROMPT column gets the
	 * config's prompt.
	 */
	private static JSONObject savedConfig(MockedStatic<ModelInferenceLogsUtils> workspaces, String id, String name,
			ArgumentMatcher<List<Map<String, String>>> resources) {
		ArgumentCaptor<String> prompt = ArgumentCaptor.forClass(String.class);
		ArgumentCaptor<JSONObject> config = ArgumentCaptor.forClass(JSONObject.class);
		workspaces.verify(() -> ModelInferenceLogsUtils.saveWorkspace(eq(id), eq(SYSTEM_OWNER), eq(name), anyString(),
				prompt.capture(), config.capture(), argThat(resources), eq(MANAGED_TYPES)));
		assertEquals(config.getValue().getString("system_prompt"), prompt.getValue());
		return config.getValue();
	}

	private static void workspaceTables(JdbcTestDatabase db) throws Exception {
		db.execute(
				"CREATE TABLE WORKSPACE (WORKSPACE_ID VARCHAR, NAME VARCHAR, DESCRIPTION CLOB, SYSTEM_PROMPT CLOB, OWNER VARCHAR, OWNER_TYPE VARCHAR, IS_ACTIVE BOOLEAN, DATE_CREATED TIMESTAMP, DATE_UPDATED TIMESTAMP, CONFIG_JSON CLOB)",
				"CREATE TABLE WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID VARCHAR, WORKSPACE_ID VARCHAR, RESOURCE_ID VARCHAR, RESOURCE_TYPE VARCHAR, RESOURCE_SUBTYPE VARCHAR)");
	}

	private static Set<Object> resourceIds(JdbcTestDatabase db) throws Exception {
		Set<Object> ids = new HashSet<>();
		try (var statement = db.connection.createStatement();
				var result = statement.executeQuery("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE")) {
			while (result.next()) {
				ids.add(result.getObject(1));
			}
		}
		return ids;
	}
}
