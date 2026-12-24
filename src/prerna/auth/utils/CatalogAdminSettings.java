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

import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.util.ValueUtils;

/**
 * The operations on projects and engines that a deployment keeps for admins,
 * read from RDF_Map. Each {@link Resource} has one setting per
 * {@link Operation}, named {@code ADMIN_ONLY_<RESOURCE>_<OPERATION>}, such as
 * ADMIN_ONLY_SKILL_ADD or ADMIN_ONLY_DB_SET_PUBLIC, and a setting that is not
 * set is false.
 * <p>
 * Workspaces, skills and automations have their own settings, and every other
 * project type (code, blocks, insights and notebook projects) uses the PROJECT
 * settings. Each engine catalog type has its own settings.
 * <p>
 * One more setting, {@value #EXTERNAL_MCP_SETTING}, covers projects of every
 * type: when it is true, only admins can point a project's MCP at an external
 * MCP server. {@value #EXTERNAL_AGENT_SETTING} does the same for connecting an
 * agent that runs outside the platform.
 * <p>
 * The methods that answer start with {@code adminOnly}, so project reactor code
 * can still ask them (see {@link prerna.util.SemossClassLoader}).
 */
public final class CatalogAdminSettings {

	private static final Logger classLogger = LogManager.getLogger(CatalogAdminSettings.class);

	/**
	 * The RDF_Map setting that keeps pointing a project, of any type, at an
	 * external MCP server for admins.
	 */
	public static final String EXTERNAL_MCP_SETTING = "ADMIN_ONLY_PROJECT_EXTERNAL_MCP";

	/**
	 * The RDF_Map setting that keeps connecting an external agent, one that runs
	 * outside the platform, for admins.
	 */
	public static final String EXTERNAL_AGENT_SETTING = "ADMIN_ONLY_WORKSPACE_EXTERNAL_AGENT";

	// what the last load read; replaced whole, so a reader sees one load's values
	static volatile Loaded loaded = new Loaded(Collections.emptyMap(), false, false);

	/**
	 * The admin only settings one load read.
	 *
	 * @param operations  the operations kept for admins, by resource
	 * @param externalMcp whether only admins can point a project at an external MCP
	 *                    server
	 * @param externalAgent whether only admins can connect an external agent
	 */
	record Loaded(Map<Resource, Set<Operation>> operations, boolean externalMcp, boolean externalAgent) {
	}

	/**
	 * An operation on a project or an engine that a deployment can keep for admins.
	 */
	public enum Operation {
		/** Creating or uploading one. */
		ADD,
		/** Deleting one. */
		DELETE,
		/** Giving users or teams access to one. */
		ADD_ACCESS,
		/** Making one public. */
		SET_PUBLIC,
		/** Making one discoverable. */
		SET_DISCOVERABLE
	}

	/**
	 * What one group of admin only settings covers: some project types, or one
	 * engine catalog type.
	 */
	public enum Resource {
		/** Code, blocks, insights and notebook projects. */
		PROJECT("PROJECT"),
		/** Workspace projects. */
		WORKSPACE("WORKSPACE"),
		/** Skill projects. */
		SKILL("SKILL"),
		/** Automation projects. */
		AUTOMATION("AUTOMATION"),
		/** Database engines. */
		DATABASE("DB"),
		/** Model engines. */
		MODEL("MODEL"),
		/** Storage engines. */
		STORAGE("STORAGE"),
		/** Vector database engines. */
		VECTOR("VECTOR"),
		/** Function engines. */
		FUNCTION("FUNCTION"),
		/** Guardrail engines. */
		GUARDRAIL("GUARDRAIL"),
		/** Virtual environment engines. */
		VENV("VENV");

		private final String settingName;

		Resource(String settingName) {
			this.settingName = settingName;
		}

		/**
		 * The RDF_Map setting that keeps an operation on this resource for admins.
		 *
		 * @param operation the operation
		 * @return the setting name, such as ADMIN_ONLY_SKILL_ADD
		 */
		public String setting(Operation operation) {
			return "ADMIN_ONLY_" + this.settingName + "_" + operation.name();
		}

		/**
		 * The resource whose settings cover a project type: workspaces, skills and
		 * automations have their own, and every other type uses PROJECT.
		 *
		 * @param type the project type; null is an INSIGHTS project, the type of a
		 *             project whose smss sets none
		 * @return the resource
		 */
		public static Resource of(IProject.PROJECT_TYPE type) {
			if (type == null) {
				return PROJECT;
			}
			return switch (type) {
			case WORKSPACE -> WORKSPACE;
			case SKILL -> SKILL;
			case AUTOMATION -> AUTOMATION;
			case BLOCKS, CODE, INSIGHTS, NOTEBOOK -> PROJECT;
			};
		}

		/**
		 * The resource whose settings cover an engine catalog type.
		 *
		 * @param type the engine catalog type
		 * @return the resource
		 * @throws IllegalArgumentException when the type is null or PROJECT, which has
		 *                                  no engine settings
		 */
		public static Resource of(IEngine.CATALOG_TYPE type) {
			if (type == null) {
				throw new IllegalArgumentException("Admin only configuration must be defined for catalog type = null");
			}
			return switch (type) {
			case DATABASE -> DATABASE;
			case MODEL -> MODEL;
			case STORAGE -> STORAGE;
			case VECTOR -> VECTOR;
			case FUNCTION -> FUNCTION;
			case GUARDRAIL -> GUARDRAIL;
			case VENV -> VENV;
			case PROJECT -> throw new IllegalArgumentException(
					"Admin only configuration must be defined for catalog type = " + type);
			};
		}
	}

	private CatalogAdminSettings() {
	}

	/**
	 * Read every admin only setting for projects and engines.
	 *
	 * @param settings reads an RDF_Map setting by name, null when it is not set
	 */
	public static void load(UnaryOperator<String> settings) {
		Map<Resource, Set<Operation>> operations = new EnumMap<>(Resource.class);
		// Each resource gets the operations whose ADMIN_ONLY setting reads true
		for (Resource resource : Resource.values()) {
			Set<Operation> kept = EnumSet.noneOf(Operation.class);
			for (Operation operation : Operation.values()) {
				if (ValueUtils.parseBoolean(settings.apply(resource.setting(operation)), false)) {
					kept.add(operation);
				}
			}
			operations.put(resource, Collections.unmodifiableSet(kept));
		}
		boolean externalMcp = ValueUtils.parseBoolean(settings.apply(EXTERNAL_MCP_SETTING), false);
		boolean externalAgent = ValueUtils.parseBoolean(settings.apply(EXTERNAL_AGENT_SETTING), false);
		loaded = new Loaded(Collections.unmodifiableMap(operations), externalMcp, externalAgent);
	}

	/**
	 * Whether only admins can do an operation on a resource.
	 *
	 * @param resource  the resource
	 * @param operation the operation
	 * @return true when only admins can do it
	 */
	public static boolean adminOnly(Resource resource, Operation operation) {
		Set<Operation> kept = loaded.operations().get(resource);
		// Before the first load the map is empty, so no operation is kept for
		// admins
		return kept != null && kept.contains(operation);
	}

	/**
	 * Whether only admins can do an operation on projects of a type.
	 *
	 * @param type      the project type; null is an INSIGHTS project
	 * @param operation the operation
	 * @return true when only admins can do it
	 */
	public static boolean adminOnly(IProject.PROJECT_TYPE type, Operation operation) {
		return adminOnly(Resource.of(type), operation);
	}

	/**
	 * Whether only admins can do an operation on engines of a catalog type.
	 *
	 * @param type      the engine catalog type
	 * @param operation the operation
	 * @return true when only admins can do it
	 * @throws IllegalArgumentException when the type is null or PROJECT
	 */
	public static boolean adminOnly(IEngine.CATALOG_TYPE type, Operation operation) {
		return adminOnly(Resource.of(type), operation);
	}

	/**
	 * Whether only admins can point a project's MCP at an external MCP server. It
	 * covers projects of every type.
	 *
	 * @return true when only admins can
	 */
	public static boolean adminOnlyExternalMcp() {
		return loaded.externalMcp();
	}

	/**
	 * Whether only admins can connect an external agent, or point one at another
	 * address.
	 *
	 * @return true when only admins can
	 */
	public static boolean adminOnlyExternalAgent() {
		return loaded.externalAgent();
	}

	/**
	 * Whether only admins can do an operation on a project, by its type.
	 *
	 * @param projectId the project id
	 * @param operation the operation
	 * @return true when only admins can do it
	 */
	public static boolean adminOnlyForProject(String projectId, Operation operation) {
		return adminOnly(projectType(projectId), operation);
	}

	/**
	 * Whether only admins can do an operation on an engine, by its catalog type.
	 *
	 * @param engineId  the engine id
	 * @param operation the operation
	 * @return true when only admins can do it
	 * @throws IllegalArgumentException when the engine has no catalog type
	 */
	public static boolean adminOnlyForEngine(String engineId, Operation operation) {
		return adminOnly(SecurityEngineUtils.getEngineType(engineId), operation);
	}

	/**
	 * The type of a project, for its admin only settings. A project whose type is
	 * blank, or a type this server does not know, is an INSIGHTS project.
	 *
	 * @param projectId the project id
	 * @return the project type
	 */
	private static IProject.PROJECT_TYPE projectType(String projectId) {
		String projectType = ValueUtils.trimToNull(SecurityProjectUtils.getProjectTypeForId(projectId));
		if (projectType == null) {
			return IProject.PROJECT_TYPE.INSIGHTS;
		}
		try {
			return IProject.PROJECT_TYPE.valueOf(projectType);
		} catch (IllegalArgumentException e) {
			classLogger.warn("Unknown project type '{}' for project {}; applying project admin limits", projectType,
					projectId);
			return IProject.PROJECT_TYPE.INSIGHTS;
		}
	}
}
