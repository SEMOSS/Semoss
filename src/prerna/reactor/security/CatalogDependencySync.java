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
package prerna.reactor.security;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyRole;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.impl.model.ModelRouterEngine;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.pipeline.EngineProxyFactory;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.project.impl.notebook.NotebookHelperFactory;
import prerna.reactor.automation.AutomationConstants;
import prerna.reactor.automation.definition.AutomationDefinitionService;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Works out the automatic dependencies of one catalog item again from what it
 * has saved, and records them: an engine's smss references, guardrails and
 * model router routes; an agent's tools, knowledge, skills, model and
 * subagents; an automation's nodes; a blocks app's engines; and the ids in a
 * code app's files. Manual dependencies are kept.
 *
 * <p>
 * Unlike the syncs a save runs in {@link CatalogDependencyDerivation}, which
 * only log, these throw when the item cannot be read or its dependencies cannot
 * be recorded, so the caller can report it. They never clear an item's
 * dependencies because its configuration could not be read: an item that is
 * missing, or whose saved configuration is present but cannot be read or parsed
 * (an agent's resources or config json, an automation's definition, a blocks
 * app's blocks json, an engine's pipeline.json or router.json), throws before
 * anything is written. Only an item that has genuinely saved nothing, such as
 * an agent with no config json or a blocks app with no blocks json, has the
 * dependencies it derives cleared.
 * </p>
 *
 * <p>
 * A save of an agent or a blocks app records its dependencies through
 * {@link #syncWorkspace} or {@link #syncBlocks} once the save has happened,
 * inside {@link SecurityCatalogDependencyUtils#recordAfterSave}, so what is
 * recorded is what the item has saved.
 * </p>
 *
 * <p>
 * An engine's smss, guardrail and router dependencies are worked out first and
 * then recorded in one transaction, so a malformed pipeline.json or router.json
 * leaves all of them as they were.
 * </p>
 */
public final class CatalogDependencySync {

	private CatalogDependencySync() {

	}

	/**
	 * Works out and records the automatic dependencies of a catalog item. A project
	 * type with nothing to derive, such as SKILL or INSIGHTS, is left as it is.
	 *
	 * @param user        who asks, recorded on each row
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type, or null to read it from
	 *                    the security database
	 * @throws IllegalArgumentException when no engine or project has the id
	 * @throws IllegalStateException    when the item, or its saved configuration,
	 *                                  cannot be read; nothing is written then
	 * @throws Exception                when the item cannot be read or its
	 *                                  dependencies cannot be recorded
	 */
	public static void sync(User user, String catalogId, String catalogType) throws Exception {
		String type = ValueUtils.isBlank(catalogType) ? CatalogTypes.readTypeOf(catalogId)
				: CatalogTypes.normalize(catalogType);
		if (type == null) {
			throw new IllegalArgumentException("No engine or project has the id " + catalogId);
		}
		if (!CatalogTypes.isProjectType(type)) {
			syncEngine(user, catalogId);
			return;
		}
		IProject.PROJECT_TYPE projectType = IProject.PROJECT_TYPE.valueOf(type);
		switch (projectType) {
		case WORKSPACE -> syncWorkspace(user, catalogId);
		case AUTOMATION -> syncAutomation(user, catalogId);
		case BLOCKS -> syncBlocks(user, catalogId);
		case CODE -> syncCode(user, catalogId);
		default -> {
		}
		}
	}

	/**
	 * Works out and records the automatic dependencies of a project whose files are
	 * on this node, reading them by the project's name without loading it. An agent
	 * is read from its database rows, which need no files. A project type with
	 * nothing to derive is left as it is.
	 *
	 * @param user        who asks, recorded on each row
	 * @param projectId   the project id
	 * @param projectName its name, which names its folder
	 * @param projectType its project type
	 * @throws IllegalStateException when its saved configuration cannot be read;
	 *                               nothing is written then
	 */
	static void syncProjectFromFiles(User user, String projectId, String projectName,
			IProject.PROJECT_TYPE projectType) {
		switch (projectType) {
		case WORKSPACE -> syncWorkspace(user, projectId);
		case AUTOMATION -> syncAutomationFromFiles(user, projectId, projectName);
		case BLOCKS -> syncBlocksFromFiles(user, projectId, projectName);
		case CODE -> syncCodeFromFiles(user, projectId, projectName);
		default -> {
		}
		}
	}

	/**
	 * Records an engine's smss references, the guardrails its pipeline.json runs
	 * (but for a guardrail's own), and a model router's routes, in one transaction.
	 *
	 * @param user     who asks, recorded on each row
	 * @param engineId the engine id
	 * @throws IllegalStateException when the engine cannot be loaded, or its
	 *                               pipeline.json or router.json cannot be parsed;
	 *                               nothing is written then
	 * @throws Exception             when one of its files cannot be read or its
	 *                               dependencies cannot be recorded
	 */
	public static void syncEngine(User user, String engineId) throws Exception {
		IEngine engine = Utility.getEngine(engineId);
		if (engine == null) {
			throw new IllegalStateException("Engine " + engineId + " could not be loaded");
		}
		syncEngine(user, engine);
	}

	/**
	 * Does what {@link #syncEngine(User, String)} does, for an engine that is
	 * already loaded.
	 *
	 * @param user   who asks, recorded on each row
	 * @param engine the engine
	 * @throws IOException           when its pipeline.json or router.json cannot be
	 *                               read
	 * @throws IllegalStateException when its pipeline.json or router.json cannot be
	 *                               parsed; nothing is written then
	 */
	static void syncEngine(User user, IEngine engine) throws IOException {
		Properties smss = engine.getSmssProp();
		String pipelineName = pipelineFileName(smss);
		File pipelineFile = pipelineName == null ? null : EngineProxyFactory.pipelineFile(engine, pipelineName);
		File routerConfigFile = engine instanceof ModelRouterEngine router ? router.resolveConfigFile() : null;
		saveEngineDependencies(user, engine.getEngineId(), engine.getCatalogType(), smss, pipelineFile,
				routerConfigFile);
	}

	/**
	 * Records an engine's automatic dependencies from its smss and the files in its
	 * folder, without loading the engine, as an upload has them: its smss
	 * references, the guardrails its pipeline.json runs and, for a model router,
	 * the routes in its router.json. It reads the same files
	 * {@link EngineProxyFactory#pipelineFile} and
	 * {@link ModelRouterEngine#resolveConfigFile} find for a loaded engine.
	 *
	 * @param user       who uploads, recorded on each row
	 * @param engineId   the engine id
	 * @param engineName the engine name, which names its folder
	 * @param engineType its catalog type
	 * @param smss       its smss properties
	 * @throws IOException           when its pipeline.json or router.json cannot be
	 *                               read
	 * @throws IllegalStateException when its pipeline.json or router.json cannot be
	 *                               parsed; nothing is written then
	 */
	public static void syncEngineFromFiles(User user, String engineId, String engineName,
			IEngine.CATALOG_TYPE engineType, Properties smss) throws IOException {
		if (engineType == null || smss == null) {
			return;
		}
		String assetsFolder = EngineUtility.getSpecificEngineAssetsFolder(engineType, engineId, engineName);
		String pipelineName = pipelineFileName(smss);
		File pipelineFile = pipelineName == null ? null : Utility.fileInFolder(assetsFolder, pipelineName);
		File routerConfigFile = null;
		if (isModelRouter(smss)) {
			String configName = smss.getProperty(ModelRouterEngine.ROUTER_CONFIG);
			if (ValueUtils.isBlank(configName)) {
				configName = ModelRouterEngine.DEFAULT_CONFIG_FILE;
			}
			String routerAssetsFolder = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.MODEL,
					engineId, engineName);
			routerConfigFile = Utility.fileInFolder(routerAssetsFolder, configName);
		}
		saveEngineDependencies(user, engineId, engineType, smss, pipelineFile, routerConfigFile);
	}

	/**
	 * Works out every automatic dependency of an engine, then writes them once. The
	 * guardrail role applies to every engine but a guardrail; the router roles
	 * apply only to a model router whose router.json exists.
	 */
	private static void saveEngineDependencies(User user, String engineId, IEngine.CATALOG_TYPE catalogType,
			Properties smss, File pipelineFile, File routerConfigFile) throws IOException {
		String engineType = catalogType.name();
		Set<CatalogDependencyRole> roles = new LinkedHashSet<>(CatalogDependencyDerivation.SMSS_ROLES);
		List<Dependency> dependencies = new ArrayList<>(
				CatalogDependencyDerivation.fromSmss(engineType, smss, CatalogTypes::readTypesOf));

		if (catalogType != IEngine.CATALOG_TYPE.GUARDRAIL) {
			roles.add(CatalogDependencyRole.GUARDRAIL);
			dependencies.addAll(CatalogDependencyDerivation
					.fromGuardrailPipelines(readPipelines(engineId, pipelineFile), CatalogTypes::readTypesOf));
		}

		if (routerConfigFile != null && routerConfigFile.isFile()) {
			roles.addAll(CatalogDependencyDerivation.ROUTER_ROLES);
			dependencies.addAll(CatalogDependencyDerivation
					.fromRouterConfig(readRouterConfig(engineId, routerConfigFile), CatalogTypes::readTypesOf));
		}

		SecurityCatalogDependencyUtils.syncAutomaticDependencies(user, engineId, engineType, roles, dependencies);
	}

	/** The pipeline.json an engine's smss names, or null for none */
	private static String pipelineFileName(Properties smss) {
		return ValueUtils.trimToNull(smss == null ? null : smss.getProperty(IEngine.PIPELINE));
	}

	/**
	 * Whether an engine's smss names a model router class, without loading the
	 * engine. A class that cannot be found or linked is not one.
	 */
	private static boolean isModelRouter(Properties smss) {
		String className = smss.getProperty(Constants.ENGINE_TYPE);
		if (ValueUtils.isBlank(className)) {
			return false;
		}
		try {
			Class<?> engineClass = Class.forName(className.trim(), false, CatalogDependencySync.class.getClassLoader());
			return ModelRouterEngine.class.isAssignableFrom(engineClass);
		} catch (ClassNotFoundException | LinkageError e) {
			return false;
		}
	}

	/**
	 * The pipelines a pipeline.json holds. An engine without one, or whose named
	 * file does not exist, runs no guardrails.
	 */
	private static Map<?, ?> readPipelines(String engineId, File pipelineFile) throws IOException {
		if (pipelineFile == null || !pipelineFile.isFile()) {
			return Map.of();
		}
		Map<?, ?> config;
		try {
			config = new Gson().fromJson(Files.readString(pipelineFile.toPath(), StandardCharsets.UTF_8), Map.class);
		} catch (JsonParseException e) {
			throw new IllegalStateException(
					"The pipeline configuration of engine " + engineId + " could not be parsed: " + e.getMessage(), e);
		}
		if (config != null && config.get("pipelines") instanceof Map<?, ?> pipelines) {
			return pipelines;
		}
		return Map.of();
	}

	/** A model router's router.json, which the router cannot run without */
	private static Map<?, ?> readRouterConfig(String engineId, File configFile) throws IOException {
		Map<?, ?> config;
		try {
			config = new Gson().fromJson(Files.readString(configFile.toPath(), StandardCharsets.UTF_8), Map.class);
		} catch (JsonParseException e) {
			throw new IllegalStateException(
					"The router configuration of engine " + engineId + " could not be parsed: " + e.getMessage(), e);
		}
		if (config == null) {
			throw new IllegalStateException("The router configuration of engine " + engineId + " is empty");
		}
		return config;
	}

	/**
	 * Records an agent's tools, knowledge, skills, model and subagents, from the
	 * resources and the config json it has saved. An agent with no config json
	 * records no model or subagents.
	 *
	 * @param user        who asks or who saved the agent, recorded on each row
	 * @param workspaceId the agent's id
	 * @throws IllegalStateException when the agent has no workspace row, its
	 *                               resources cannot be read, or its config json
	 *                               cannot be parsed; nothing is written then
	 */
	public static void syncWorkspace(User user, String workspaceId) {
		JSONObject config = readWorkspaceConfig(workspaceId);
		List<Map<String, Object>> resources = ModelInferenceLogsUtils.getWorkspaceResourcesByType(workspaceId, null);
		if (resources == null) {
			throw new IllegalStateException("The resources of agent " + workspaceId + " could not be read");
		}
		String modelId = config == null ? null : config.optString("model_id", null);
		List<String> subagentIds = new ArrayList<>();
		JSONArray subagents = config == null ? null : config.optJSONArray("subagents");
		if (subagents != null) {
			for (int i = 0; i < subagents.length(); i++) {
				JSONObject subagent = subagents.optJSONObject(i);
				if (subagent != null) {
					subagentIds.add(subagent.optString("workspaceId", null));
				}
			}
		}
		List<Dependency> dependencies = CatalogDependencyDerivation.fromWorkspace(resources, modelId, subagentIds,
				CatalogTypes::readTypesOf);
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(user, workspaceId,
				IProject.PROJECT_TYPE.WORKSPACE.name(), CatalogDependencyDerivation.WORKSPACE_ROLES, dependencies);
	}

	/**
	 * An agent's saved config json, or null when it has none. Read from the row
	 * itself, since ModelInferenceLogsUtils.getWorkspaceConfigJson gives null for a
	 * missing row and an unparseable value too.
	 */
	private static JSONObject readWorkspaceConfig(String workspaceId) {
		Map<String, Object> row = ModelInferenceLogsUtils.getWorkspaceEntry(workspaceId);
		if (row == null) {
			throw new IllegalStateException("Agent " + workspaceId + " could not be read");
		}
		String text = ValueUtils.trimToNull(row.get("config_json"));
		if (text == null) {
			return null;
		}
		try {
			return new JSONObject(text);
		} catch (JSONException e) {
			throw new IllegalStateException(
					"The configuration of agent " + workspaceId + " could not be parsed: " + e.getMessage(), e);
		}
	}

	/**
	 * Records the engines, apps and agents an automation's nodes use. A workflow
	 * with no nodes records none. A missing definition file is refused before the
	 * read, since {@link AutomationDefinitionService#load} gives an empty workflow
	 * for it, which would clear the nodes.
	 *
	 * @param user      who asks, recorded on each row
	 * @param projectId the automation's id
	 * @throws IllegalStateException when the automation, or its saved definition,
	 *                               cannot be found or parsed
	 */
	public static void syncAutomation(User user, String projectId) {
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalStateException("Automation " + projectId + " could not be loaded");
		}
		syncAutomationFromFiles(user, projectId, project.getProjectName());
	}

	/**
	 * {@link #syncAutomation} for an automation whose files are on this node, found
	 * by its name without loading it.
	 *
	 * @param user        who asks, recorded on each row
	 * @param projectId   the automation's id
	 * @param projectName its name, which names its folder
	 * @throws IllegalStateException when its saved definition cannot be found or
	 *                               parsed
	 */
	static void syncAutomationFromFiles(User user, String projectId, String projectName) {
		File definitionFile = new File(AssetUtility.getProjectAssetsFolder(projectName, projectId),
				AutomationConstants.AUTOMATION_PYTHON_DEFINITION_FILE_NAME);
		if (!definitionFile.isFile()) {
			throw new IllegalStateException("Automation " + projectId + " has no saved definition");
		}
		String definition;
		Map<?, ?> parsed;
		try {
			definition = AutomationDefinitionService.load(projectName, projectId).definition();
			parsed = ValueUtils.isBlank(definition) ? null : new Gson().fromJson(definition, Map.class);
		} catch (IllegalArgumentException | JsonParseException e) {
			throw new IllegalStateException(
					"The definition of automation " + projectId + " could not be parsed: " + e.getMessage(), e);
		}
		if (parsed == null) {
			throw new IllegalStateException("The definition of automation " + projectId + " is empty");
		}
		List<Map<?, ?>> nodes = new ArrayList<>();
		if (parsed.get("nodes") instanceof List<?> list) {
			for (Object node : list) {
				if (node instanceof Map<?, ?> nodeMap) {
					nodes.add(nodeMap);
				}
			}
		}
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(user, projectId,
				IProject.PROJECT_TYPE.AUTOMATION.name(), List.of(CatalogDependencyRole.AUTOMATION_NODE),
				CatalogDependencyDerivation.fromAutomationNodes(nodes, CatalogTypes::readTypesOf));
	}

	/**
	 * Records a blocks app's BLOCK_ENGINE dependencies, read from its saved blocks
	 * json. An app with no blocks json records none. The file is read here rather
	 * than through {@link IProject#getBlocksEngineDependencies()}, which gives null
	 * both for no blocks json and for one it cannot read.
	 *
	 * @param user      who asks or who saved the blocks, recorded on each row
	 * @param projectId the app's id
	 * @throws IllegalStateException when the app cannot be loaded, or its blocks
	 *                               json cannot be read or parsed; nothing is
	 *                               written then
	 */
	public static void syncBlocks(User user, String projectId) {
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalStateException("Blocks app " + projectId + " could not be loaded");
		}
		syncBlocksFromFiles(user, projectId, project.getProjectName());
	}

	/**
	 * {@link #syncBlocks} for a blocks app whose files are on this node, found by
	 * its name without loading it.
	 *
	 * @param user        who asks or who saved the blocks, recorded on each row
	 * @param projectId   the app's id
	 * @param projectName its name, which names its folder
	 * @throws IllegalStateException when its blocks json cannot be read or parsed;
	 *                               nothing is written then
	 */
	static void syncBlocksFromFiles(User user, String projectId, String projectName) {
		File blocksFile = new File(AssetUtility.getProjectPortalsFolder(projectName, projectId),
				IProject.BLOCK_FILE_NAME);
		Map<String, String> engineIdByVariable = null;
		if (blocksFile.isFile()) {
			try {
				engineIdByVariable = NotebookHelperFactory.getNotebookHelper(blocksFile).getBlocksEngineDependencies();
			} catch (IOException | RuntimeException e) {
				throw new IllegalStateException(
						"The blocks of app " + projectId + " could not be read: " + e.getMessage(), e);
			}
		}
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(user, projectId, IProject.PROJECT_TYPE.BLOCKS.name(),
				List.of(CatalogDependencyRole.BLOCK_ENGINE),
				CatalogDependencyDerivation.fromBlockEngines(engineIdByVariable, CatalogTypes::readTypesOf));
	}

	/**
	 * Records a code app's CODE_REFERENCE dependencies: the engine and project ids
	 * found in its files.
	 *
	 * @param user      who asks, recorded on each row
	 * @param projectId the app's id
	 * @throws IllegalStateException when the app cannot be loaded or has no assets
	 *                               folder; nothing is written then
	 */
	public static void syncCode(User user, String projectId) {
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalStateException("Code app " + projectId + " could not be loaded");
		}
		syncCodeFromFiles(user, projectId, project.getProjectName());
	}

	/**
	 * {@link #syncCode} for a code app whose files are on this node, found by its
	 * name without loading it.
	 *
	 * @param user        who asks, recorded on each row
	 * @param projectId   the app's id
	 * @param projectName its name, which names its folder
	 * @throws IllegalStateException when it has no assets folder; nothing is
	 *                               written then
	 */
	static void syncCodeFromFiles(User user, String projectId, String projectName) {
		File assets = new File(
				EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT, projectId, projectName));
		if (!assets.isDirectory()) {
			throw new IllegalStateException("The files of code app " + projectId + " could not be found");
		}
		SecurityCatalogDependencyUtils.syncAutomaticDependencies(user, projectId, IProject.PROJECT_TYPE.CODE.name(),
				List.of(CatalogDependencyRole.CODE_REFERENCE),
				CatalogDependencyDerivation.fromProjectFiles(ProjectHelper.extractEngineIdsFromProjectFolder(assets)));
	}
}
