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

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyRole;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IGuardrailReactorFunctionEngine;
import prerna.engine.impl.function.AWSTextractFunctionEngine;
import prerna.engine.impl.function.GoogleOCRFunctionEngine;
import prerna.engine.impl.guardrail.OnTopicGuardrailEngine;
import prerna.engine.impl.vector.ProxyVectorDatabaseEngine;
import prerna.project.api.IProject;
import prerna.project.impl.notebook.INotebookHelper;
import prerna.util.Constants;
import prerna.util.ValueUtils;

/**
 * Works out the automatic dependencies of a catalog item from its own
 * configuration, and saves them. It is the one place a configuration is read
 * for what it depends on: every save and every resync
 * ({@link CatalogDependencyResync}) makes its automatic dependencies here.
 *
 * <p>
 * The derive methods are pure, given a reader of the types of ids
 * ({@link CatalogTypes.ITypeReader}), so they can be tested without a security
 * database. A derive method asks the reader once, for every id the
 * configuration names. A link's words come from its role
 * ({@link CatalogDependencyRole#fixedDescription()}), or are written here when
 * they say where the dependency is used.
 * </p>
 *
 * <p>
 * A save of an engine or an automation has the whole configuration in hand and
 * calls the sync for it. A save of an agent or a blocks app changes a part of
 * what is saved, so it reads the dependencies back from what it saved, through
 * {@link CatalogDependencyResync}. A sync never fails the save that calls it:
 * the configuration is the source of truth and was saved already, so a
 * dependency that cannot be recorded is logged and left for the backfill.
 * </p>
 */
public final class CatalogDependencyDerivation {

	private static final Logger classLogger = LogManager.getLogger(CatalogDependencyDerivation.class);

	/** The roles read from an engine's smss */
	public static final List<CatalogDependencyRole> SMSS_ROLES = List.of(CatalogDependencyRole.JUDGE_MODEL,
			CatalogDependencyRole.TOPIC_VECTOR, CatalogDependencyRole.EMBEDDER, CatalogDependencyRole.FUNCTION_STORAGE,
			CatalogDependencyRole.KEYWORD_ENGINE, CatalogDependencyRole.DOCUMENT_PROCESSOR,
			CatalogDependencyRole.PROXY_TARGET, CatalogDependencyRole.IMAGE_MODEL);
	/** The roles read from a model router's router.json */
	public static final List<CatalogDependencyRole> ROUTER_ROLES = List.of(CatalogDependencyRole.ROUTE_MODEL,
			CatalogDependencyRole.ROUTER_CLASSIFIER, CatalogDependencyRole.ROUTER_EMBEDDINGS,
			CatalogDependencyRole.ROUTER_FALLBACK);

	/** The roles {@link #fromWorkspace} derives */
	public static final List<CatalogDependencyRole> WORKSPACE_ROLES = List.of(CatalogDependencyRole.TOOLBOX,
			CatalogDependencyRole.KNOWLEDGE, CatalogDependencyRole.SKILL, CatalogDependencyRole.AGENT_MODEL,
			CatalogDependencyRole.SUBAGENT);

	/** The smss key of the model a guardrail asks to evaluate the text */
	static final String MODEL_ENGINE_ID = IGuardrailReactorFunctionEngine.MODEL_ENGINE_ID_KEY;
	/** The smss key of the vector database an On Topic guardrail compares with */
	static final String VECTOR_ENGINE_ID = OnTopicGuardrailEngine.VECTOR_ENGINE_ID_KEY;
	/** The smss key of the model a vector database embeds with */
	static final String EMBEDDER_ENGINE_ID = Constants.EMBEDDER_ENGINE_ID;
	/**
	 * The legacy smss key of a vector database's embedding model, read only when
	 * {@link #EMBEDDER_ENGINE_ID} is not set, as the vector database reads it
	 */
	static final String ENCODER_ID = "ENCODER_ID";
	/** The smss key of the model a vector database generates keywords with */
	static final String KEYWORD_ENGINE_ID = Constants.KEYWORD_ENGINE_ID;
	/** The smss key that turns on a vector database's custom document processor */
	static final String CUSTOM_DOCUMENT_PROCESSOR = Constants.CUSTOM_DOCUMENT_PROCESSOR;
	/**
	 * The smss key of the function a vector database processes its documents with
	 */
	static final String CUSTOM_DOCUMENT_PROCESSOR_FUNCTION_ID = Constants.CUSTOM_DOCUMENT_PROCESSOR_FUNCTION_ID;
	/** The smss key of the vector database a proxy vector database calls */
	static final String TARGET_ENGINE_ID = ProxyVectorDatabaseEngine.TARGET_ENGINE_ID;
	/** The smss key of the storage engine a Google bucket function reads */
	static final String GOOGLE_BUCKET_ENGINEID = GoogleOCRFunctionEngine.BUCKETENGINEID;
	/**
	 * The smss key of the storage engine an AWS Textract or Transcribe function
	 * reads
	 */
	static final String S3BUCKETENGINEID = AWSTextractFunctionEngine.BUCKETENGINEID;
	/**
	 * The smss key of the model an image description function describes images with
	 */
	static final String IMAGE_ENGINE_ID = Constants.IMAGE_ENGINE_ID;

	/** The node config keys that hold a catalog id */
	private static final String[] AUTOMATION_ID_KEYS = { "engineId", "appId", "workspaceId" };

	/**
	 * An id a configuration names, with why, before its catalog type is read.
	 *
	 * @param id          the engine id or project id
	 * @param role        why the link exists
	 * @param description what the link is for, in words
	 */
	private record UntypedDependency(String id, CatalogDependencyRole role, String description) {
	}

	private CatalogDependencyDerivation() {

	}

	/*
	 * Derive
	 */

	/**
	 * The guardrails an engine's pipeline.json runs, each once with every place it
	 * checks.
	 *
	 * @param pipelines  the pipelines map: method name to {input, output}, each a
	 *                   list of checks with params.guardrailEngineId
	 * @param typeReader reads the catalog types of the ids named, together
	 * @return a GUARDRAIL dependency for each guardrail
	 */
	public static List<Dependency> fromGuardrailPipelines(Map<?, ?> pipelines, CatalogTypes.ITypeReader typeReader) {
		Map<String, Set<String>> places = new LinkedHashMap<>();
		if (pipelines == null) {
			return List.of();
		}
		for (Map.Entry<?, ?> pipelineEntry : pipelines.entrySet()) {
			if (!(pipelineEntry.getValue() instanceof Map<?, ?> pipeline)) {
				continue;
			}
			String method = methodLabel(String.valueOf(pipelineEntry.getKey()));
			for (String slot : new String[] { "input", "output" }) {
				if (!(pipeline.get(slot) instanceof List<?> checks)) {
					continue;
				}
				for (Object check : checks) {
					if (check instanceof Map<?, ?> checkMap && checkMap.get("params") instanceof Map<?, ?> params) {
						String id = ValueUtils.trimToNull(params.get("guardrailEngineId"));
						if (id != null) {
							places.computeIfAbsent(id, key -> new LinkedHashSet<>()).add(method + " " + slot);
						}
					}
				}
			}
		}
		List<UntypedDependency> untyped = new ArrayList<>();
		for (Map.Entry<String, Set<String>> entry : places.entrySet()) {
			add(untyped, entry.getKey(), CatalogDependencyRole.GUARDRAIL,
					"Guardrail that checks this engine's " + String.join(", ", entry.getValue()));
		}
		return withTypes(untyped, typeReader);
	}

	/**
	 * The engines an engine's smss names: a guardrail's judge model or vector
	 * database; a vector database's embedding model, keyword model, document
	 * processor function, or a proxy's target vector database; and a function's
	 * Google or S3 bucket storage engine or image description model. A vector
	 * database reads its embedding model from {@link #EMBEDDER_ENGINE_ID}, or from
	 * the older {@link #ENCODER_ID} when that is not set, and calls its document
	 * processor function only when the custom processor is on, so the same holds
	 * here.
	 *
	 * @param engineType the engine's type, such as GUARDRAIL
	 * @param smss       its smss properties or creation details
	 * @param typeReader reads the catalog types of the ids named, together
	 * @return the dependencies, under {@link #SMSS_ROLES}
	 */
	public static List<Dependency> fromSmss(String engineType, Map<?, ?> smss, CatalogTypes.ITypeReader typeReader) {
		if (smss == null || engineType == null) {
			return new ArrayList<>();
		}
		List<UntypedDependency> untyped = new ArrayList<>();
		String type = engineType.trim().toUpperCase(Locale.ROOT);
		if (IEngine.CATALOG_TYPE.GUARDRAIL.name().equals(type)) {
			add(untyped, ValueUtils.trimToNull(smss.get(MODEL_ENGINE_ID)), CatalogDependencyRole.JUDGE_MODEL);
			add(untyped, ValueUtils.trimToNull(smss.get(VECTOR_ENGINE_ID)), CatalogDependencyRole.TOPIC_VECTOR);
		} else if (IEngine.CATALOG_TYPE.VECTOR.name().equals(type)) {
			String embedderId = ValueUtils.trimToNull(smss.get(EMBEDDER_ENGINE_ID));
			if (embedderId == null) {
				embedderId = ValueUtils.trimToNull(smss.get(ENCODER_ID));
			}
			add(untyped, embedderId, CatalogDependencyRole.EMBEDDER);
			add(untyped, ValueUtils.trimToNull(smss.get(KEYWORD_ENGINE_ID)), CatalogDependencyRole.KEYWORD_ENGINE);
			if (Boolean.parseBoolean(ValueUtils.trimToNull(smss.get(CUSTOM_DOCUMENT_PROCESSOR)))) {
				add(untyped, ValueUtils.trimToNull(smss.get(CUSTOM_DOCUMENT_PROCESSOR_FUNCTION_ID)),
						CatalogDependencyRole.DOCUMENT_PROCESSOR);
			}
			add(untyped, ValueUtils.trimToNull(smss.get(TARGET_ENGINE_ID)), CatalogDependencyRole.PROXY_TARGET);
		} else if (IEngine.CATALOG_TYPE.FUNCTION.name().equals(type)) {
			add(untyped, ValueUtils.trimToNull(smss.get(GOOGLE_BUCKET_ENGINEID)),
					CatalogDependencyRole.FUNCTION_STORAGE);
			add(untyped, ValueUtils.trimToNull(smss.get(S3BUCKETENGINEID)), CatalogDependencyRole.FUNCTION_STORAGE);
			add(untyped, ValueUtils.trimToNull(smss.get(IMAGE_ENGINE_ID)), CatalogDependencyRole.IMAGE_MODEL);
		}
		return withTypes(untyped, typeReader);
	}

	/**
	 * The models a model router's router.json sends to.
	 *
	 * @param config     the router.json map: routes[].engine_id, classifier_engine,
	 *                   embeddings_engine and fallbacks
	 * @param typeReader reads the catalog types of the ids named, together
	 * @return the dependencies, under {@link #ROUTER_ROLES}
	 */
	public static List<Dependency> fromRouterConfig(Map<?, ?> config, CatalogTypes.ITypeReader typeReader) {
		if (config == null) {
			return new ArrayList<>();
		}
		List<UntypedDependency> untyped = new ArrayList<>();
		Map<String, Set<String>> routesByModel = new LinkedHashMap<>();
		if (config.get("routes") instanceof List<?> routes) {
			for (Object route : routes) {
				if (route instanceof Map<?, ?> routeMap) {
					String id = ValueUtils.trimToNull(routeMap.get("engine_id"));
					if (id != null) {
						String name = ValueUtils.trimToNull(routeMap.get("name"));
						routesByModel.computeIfAbsent(id, key -> new LinkedHashSet<>())
								.add(name == null ? "unnamed" : "'" + name + "'");
					}
				}
			}
		}
		for (Map.Entry<String, Set<String>> entry : routesByModel.entrySet()) {
			add(untyped, entry.getKey(), CatalogDependencyRole.ROUTE_MODEL,
					"Model this router sends the " + String.join(", ", entry.getValue())
							+ (entry.getValue().size() == 1 ? " route" : " routes") + " to");
		}
		add(untyped, ValueUtils.trimToNull(config.get("classifier_engine")), CatalogDependencyRole.ROUTER_CLASSIFIER);
		add(untyped, ValueUtils.trimToNull(config.get("embeddings_engine")), CatalogDependencyRole.ROUTER_EMBEDDINGS);
		if (config.get("fallbacks") instanceof List<?> fallbacks) {
			for (Object fallback : fallbacks) {
				add(untyped, ValueUtils.trimToNull(fallback), CatalogDependencyRole.ROUTER_FALLBACK);
			}
		}
		return withTypes(untyped, typeReader);
	}

	/**
	 * The models a model router's router.json sends to, from its JSON
	 *
	 * @param json       the router.json text, or null
	 * @param typeReader reads the catalog types of the ids named, together
	 * @return the dependencies, or none when the JSON cannot be read
	 */
	public static List<Dependency> fromRouterConfigJson(String json, CatalogTypes.ITypeReader typeReader) {
		if (ValueUtils.isBlank(json)) {
			return List.of();
		}
		try {
			return fromRouterConfig(new Gson().fromJson(json, Map.class), typeReader);
		} catch (RuntimeException e) {
			classLogger.warn("Unable to read the router configuration for its dependencies", e);
			return List.of();
		}
	}

	/**
	 * The engines, apps and agents an automation's nodes use, each once with the
	 * nodes that use it.
	 *
	 * @param nodes      the definition's nodes, each with label and config
	 * @param typeReader reads the catalog types of the ids named, together
	 * @return an AUTOMATION_NODE dependency for each
	 */
	public static List<Dependency> fromAutomationNodes(Collection<? extends Map<?, ?>> nodes,
			CatalogTypes.ITypeReader typeReader) {
		Map<String, Set<String>> nodesById = new LinkedHashMap<>();
		if (nodes == null) {
			return List.of();
		}
		for (Map<?, ?> node : nodes) {
			if (!(node.get("config") instanceof Map<?, ?> config)) {
				continue;
			}
			String label = ValueUtils.trimToNull(node.get("label"));
			if (label == null) {
				label = ValueUtils.trimToNull(node.get("id"));
			}
			for (String key : AUTOMATION_ID_KEYS) {
				String id = ValueUtils.trimToNull(config.get(key));
				if (id != null) {
					nodesById.computeIfAbsent(id, k -> new LinkedHashSet<>())
							.add(label == null ? "a node" : "'" + label + "'");
				}
			}
		}
		List<UntypedDependency> untyped = new ArrayList<>();
		for (Map.Entry<String, Set<String>> entry : nodesById.entrySet()) {
			add(untyped, entry.getKey(), CatalogDependencyRole.AUTOMATION_NODE, "Used by the automation "
					+ (entry.getValue().size() == 1 ? "step " : "steps ") + String.join(", ", entry.getValue()));
		}
		return withTypes(untyped, typeReader);
	}

	/**
	 * The automatic dependencies of an agent from what it has saved: its resources
	 * (tools, knowledge and skills; prompts are not catalog items), and the model
	 * and subagents in its CONFIG_JSON. An agent's save and a resync both read them
	 * here ({@link CatalogDependencyResync#resyncWorkspace}).
	 *
	 * @param resources   its WORKSPACE_RESOURCE rows, each with resource_id and
	 *                    resource_type
	 * @param modelId     CONFIG_JSON.model_id, or null
	 * @param subagentIds the workspaceId of each CONFIG_JSON.subagents entry
	 * @param typeReader  reads the catalog types of the ids named, together
	 * @return the dependencies, under TOOLBOX, KNOWLEDGE, SKILL, AGENT_MODEL and
	 *         SUBAGENT
	 */
	public static List<Dependency> fromWorkspace(Collection<Map<String, Object>> resources, String modelId,
			Collection<String> subagentIds, CatalogTypes.ITypeReader typeReader) {
		List<String> ids = new ArrayList<>();
		if (resources != null) {
			resources.forEach(resource -> ids.add(catalogIdOfResource(resource)));
		}
		ids.add(ValueUtils.trimToNull(modelId));
		if (subagentIds != null) {
			subagentIds.forEach(subagentId -> ids.add(ValueUtils.trimToNull(subagentId)));
		}
		Map<String, String> typeById = readTypes(ids, typeReader);

		List<UntypedDependency> untyped = new ArrayList<>();
		if (resources != null) {
			for (Map<String, Object> resource : resources) {
				String id = catalogIdOfResource(resource);
				if (id == null) {
					continue;
				}
				if ("SKILL".equalsIgnoreCase(ValueUtils.trimToNull(resource.get("resource_type")))) {
					add(untyped, id, CatalogDependencyRole.SKILL);
				} else if (IEngine.CATALOG_TYPE.VECTOR.name().equals(typeById.get(id))) {
					add(untyped, id, CatalogDependencyRole.KNOWLEDGE);
				} else {
					add(untyped, id, CatalogDependencyRole.TOOLBOX);
				}
			}
		}
		add(untyped, ValueUtils.trimToNull(modelId), CatalogDependencyRole.AGENT_MODEL);
		if (subagentIds != null) {
			for (String subagentId : subagentIds) {
				add(untyped, ValueUtils.trimToNull(subagentId), CatalogDependencyRole.SUBAGENT);
			}
		}
		return withTypes(untyped, typeById);
	}

	/**
	 * The engines the blocks of a blocks app use, each once.
	 *
	 * @param engineIdByVariable the app's blocks json read as variable name to
	 *                           engine id
	 *                           ({@link INotebookHelper#getBlocksEngineDependencies()}),
	 *                           or null for an app with none
	 * @param typeReader         reads the catalog types of the ids named, together
	 * @return a BLOCK_ENGINE dependency for each engine; a variable with no engine
	 *         set adds none
	 */
	public static List<Dependency> fromBlockEngines(Map<String, String> engineIdByVariable,
			CatalogTypes.ITypeReader typeReader) {
		if (engineIdByVariable == null) {
			return List.of();
		}
		Set<String> engineIds = new LinkedHashSet<>();
		for (String value : engineIdByVariable.values()) {
			String engineId = ValueUtils.trimToNull(value);
			if (engineId != null && !INotebookHelper.UNDEFINED_VALUE.equals(engineId)) {
				engineIds.add(engineId);
			}
		}
		List<UntypedDependency> untyped = new ArrayList<>();
		engineIds.forEach(engineId -> add(untyped, engineId, CatalogDependencyRole.BLOCK_ENGINE));
		return withTypes(untyped, typeReader);
	}

	/**
	 * The engines and projects whose ids are in an app's files. The scan of the
	 * files read each id's type already, so no type is read here.
	 *
	 * @param found what
	 *              {@link prerna.project.impl.ProjectHelper#extractEngineIdsFromProjectFolder}
	 *              found: under {@code success}, a map from each id that is an
	 *              engine or a project to its {@code engineType}. The ids under
	 *              {@code failed} are neither and name no dependency.
	 * @return a CODE_REFERENCE dependency for each id under {@code success}
	 */
	public static List<Dependency> fromProjectFiles(Map<String, ?> found) {
		List<Dependency> dependencies = new ArrayList<>();
		if (found == null || !(found.get("success") instanceof Map<?, ?> typeAndNameById)) {
			return dependencies;
		}
		for (Map.Entry<?, ?> entry : typeAndNameById.entrySet()) {
			String id = ValueUtils.trimToNull(entry.getKey());
			String type = entry.getValue() instanceof Map<?, ?> typeAndName
					? CatalogTypes.normalizeOrNull(ValueUtils.trimToNull(typeAndName.get("engineType")))
					: null;
			if (id == null || type == null) {
				classLogger.warn("{} was found with no catalog type, so it is not recorded as a {} dependency", id,
						CatalogDependencyRole.CODE_REFERENCE);
				continue;
			}
			dependencies.add(Dependency.automatic(id, type, CatalogDependencyRole.CODE_REFERENCE));
		}
		return dependencies;
	}

	/*
	 * Sync
	 */

	/**
	 * Saves the guardrails an engine's pipeline.json runs as its GUARDRAIL
	 * dependencies.
	 *
	 * @param user       who saved the configuration
	 * @param engineId   the guarded engine
	 * @param engineType its type
	 * @param pipelines  the saved pipelines map
	 */
	public static void syncGuardrails(User user, String engineId, String engineType, Map<?, ?> pipelines) {
		sync(user, engineId, engineType, List.of(CatalogDependencyRole.GUARDRAIL),
				() -> fromGuardrailPipelines(pipelines, CatalogTypes::readTypesOf));
	}

	/**
	 * Saves the engines an engine's smss names as its dependencies.
	 *
	 * @param user       who created or changed the engine
	 * @param engineId   the engine
	 * @param engineType its type
	 * @param smss       its smss properties or creation details
	 */
	public static void syncSmss(User user, String engineId, String engineType, Map<?, ?> smss) {
		sync(user, engineId, engineType, SMSS_ROLES, () -> fromSmss(engineType, smss, CatalogTypes::readTypesOf));
	}

	/**
	 * Saves the models a model router sends to as its dependencies.
	 *
	 * @param user     who saved the router
	 * @param engineId the router
	 * @param config   its router.json map
	 */
	public static void syncRouter(User user, String engineId, Map<?, ?> config) {
		sync(user, engineId, IEngine.CATALOG_TYPE.MODEL.name(), ROUTER_ROLES,
				() -> fromRouterConfig(config, CatalogTypes::readTypesOf));
	}

	/**
	 * Saves the models a model router sends to as its dependencies, from its JSON.
	 *
	 * @param user     who created the router
	 * @param engineId the router
	 * @param json     its router.json text
	 */
	public static void syncRouterJson(User user, String engineId, String json) {
		sync(user, engineId, IEngine.CATALOG_TYPE.MODEL.name(), ROUTER_ROLES,
				() -> fromRouterConfigJson(json, CatalogTypes::readTypesOf));
	}

	/**
	 * Saves the engines, apps and agents an automation's nodes use as its
	 * dependencies.
	 *
	 * @param user      who saved the automation
	 * @param projectId the automation
	 * @param nodes     the saved definition's nodes
	 */
	public static void syncAutomation(User user, String projectId, Collection<? extends Map<?, ?>> nodes) {
		sync(user, projectId, IProject.PROJECT_TYPE.AUTOMATION.name(), List.of(CatalogDependencyRole.AUTOMATION_NODE),
				() -> fromAutomationNodes(nodes, CatalogTypes::readTypesOf));
	}

	private static void sync(User user, String catalogId, String catalogType, List<CatalogDependencyRole> roles,
			Supplier<List<Dependency>> derive) {
		SecurityCatalogDependencyUtils.recordAfterSave(catalogId, () -> SecurityCatalogDependencyUtils
				.syncAutomaticDependencies(user, catalogId, catalogType, roles, derive.get()));
	}

	/*
	 * Helpers
	 */

	/**
	 * The catalog id an agent's resource names.
	 *
	 * @param resource a WORKSPACE_RESOURCE row, with resource_id and resource_type
	 * @return the id; null for a row with none and for a prompt, which is not a
	 *         catalog item
	 */
	private static String catalogIdOfResource(Map<String, Object> resource) {
		String resourceType = ValueUtils.trimToNull(resource.get("resource_type"));
		return "PROMPT".equalsIgnoreCase(resourceType) ? null : ValueUtils.trimToNull(resource.get("resource_id"));
	}

	/**
	 * Notes an id a configuration names as a dependency whose type is still to be
	 * read, with the words its role holds for every link.
	 *
	 * @param untyped the dependencies noted so far, added to
	 * @param id      the id the configuration names; null adds nothing
	 * @param role    why the link exists
	 */
	private static void add(List<UntypedDependency> untyped, String id, CatalogDependencyRole role) {
		add(untyped, id, role, role.fixedDescription());
	}

	/**
	 * Notes an id a configuration names as a dependency whose type is still to be
	 * read, with words written for this link.
	 *
	 * @param untyped     the dependencies noted so far, added to
	 * @param id          the id the configuration names; null adds nothing
	 * @param role        why the link exists
	 * @param description what the link is for, in words
	 */
	private static void add(List<UntypedDependency> untyped, String id, CatalogDependencyRole role,
			String description) {
		if (id != null) {
			untyped.add(new UntypedDependency(id, role, description));
		}
	}

	/**
	 * Reads the catalog types of a set of ids together.
	 *
	 * @param ids        the ids, where a null is passed over
	 * @param typeReader reads the catalog types
	 * @return the type of each id that has one, by id; the reader is not asked when
	 *         there is no id
	 */
	private static Map<String, String> readTypes(Collection<String> ids, CatalogTypes.ITypeReader typeReader) {
		Set<String> idsToRead = new LinkedHashSet<>(ids);
		idsToRead.remove(null);
		return idsToRead.isEmpty() ? Map.of() : typeReader.readTypesOf(idsToRead);
	}

	/**
	 * Reads the types of the ids a configuration names, together, and makes an
	 * automatic dependency of each.
	 *
	 * @param untyped    the ids, each with its role and description
	 * @param typeReader reads the catalog types
	 * @return the dependencies, in order; an id with no catalog type is logged and
	 *         left out
	 */
	private static List<Dependency> withTypes(List<UntypedDependency> untyped, CatalogTypes.ITypeReader typeReader) {
		List<String> ids = new ArrayList<>();
		untyped.forEach(dependency -> ids.add(dependency.id()));
		return withTypes(untyped, readTypes(ids, typeReader));
	}

	/**
	 * Makes an automatic dependency of each id a configuration names, with the type
	 * read for it.
	 *
	 * @param untyped  the ids, each with its role and description
	 * @param typeById the catalog type of each id that has one
	 * @return the dependencies, in order; an id with no catalog type is logged and
	 *         left out
	 */
	private static List<Dependency> withTypes(List<UntypedDependency> untyped, Map<String, String> typeById) {
		List<Dependency> dependencies = new ArrayList<>();
		for (UntypedDependency dependency : untyped) {
			String type = typeById.get(dependency.id());
			if (type == null) {
				classLogger.warn("{} is not an engine or a project, so it is not recorded as a {} dependency",
						dependency.id(), dependency.role());
				continue;
			}
			dependencies.add(Dependency.automatic(dependency.id(), type, dependency.role(), dependency.description()));
		}
		return dependencies;
	}

	private static String methodLabel(String method) {
		if (method.isBlank() || "*".equals(method) || "ALL".equalsIgnoreCase(method)) {
			return "every method's";
		}
		return method;
	}
}
