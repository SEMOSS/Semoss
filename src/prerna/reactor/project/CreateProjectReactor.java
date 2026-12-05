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
package prerna.reactor.project;

import java.util.Map;

import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Creates a standard SEMOSS project after applying authentication, naming, and
 * project-type policy checks.
 *
 * <p>
 * Project types that require additional scaffolding are rejected and must be
 * created through their dedicated reactors.
 * <p>
 * The new project's MCP can point at an external MCP server in the same call,
 * as SetRemoteMCP does.
 */
public class CreateProjectReactor extends AbstractReactor {

	private static final String CLASS_NAME = CreateProjectReactor.class.getName();

	public CreateProjectReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.PROJECT.getKey(),
				ReactorKeysEnum.PROJECT_TYPE.getKey(), ReactorKeysEnum.GLOBAL.getKey(),
				ReactorKeysEnum.PROVIDER.getKey(), ReactorKeysEnum.URL.getKey(), ReactorKeysEnum.MCP_ENDPOINT.getKey(),
				ReactorKeysEnum.MCP_AUTH_SCHEME.getKey(), ReactorKeysEnum.MCP_AUTH_TOKEN.getKey() };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);

		this.organizeKeys();
		IProject.PROJECT_TYPE projectType = null;

		User user = requireUser();

		int index = 1;

		String projectName = this.keyValue.get(ReactorKeysEnum.CATALOG_NAME.getKey());
		// if projectName is valid then set the name, else throw error
		if (!Utility.validateName(projectName)) {
			// error and redirect to try again
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		// String projectName = this.keyValue.get(this.keysToGet[index++]);
		// The keys after the name are read by their position in keysToGet,
		// starting at index 1
		String projectTypeStr = this.keyValue.get(this.keysToGet[index++]);
		boolean global = Boolean.parseBoolean(this.keyValue.get(this.keysToGet[index++]) + "");

		NounMetadata warning = null;
		// When making projects public is kept for admins, a public request from a
		// user who is not an admin creates a private project and returns a warning
		if (global) {
			if (CatalogAdminSettings.adminOnly(Resource.PROJECT, Operation.SET_PUBLIC)
					&& !SecurityAdminUtils.userIsAdmin(user)) {
				warning = NounMetadata.getWarningNounMessage(
						"Public access can only be enabled by administrators. This item will be created as private.");
				global = false;
			}
		}

		// Allow-list: CreateProject can only create CODE, BLOCKS, or INSIGHTS
		// projects. WORKSPACE, SKILL, and NOTEBOOK projects have additional setup
		// requirements (inference-tracking WORKSPACE row + WORKSPACE_RESOURCE
		// links for workspaces; skill metadata wiring for skills; sample .ipynb
		// scaffold for notebooks) that this reactor does not perform — calling
		// CreateProject for those types leaves the system in a half-created state
		// where downstream readers (e.g. GetAgentHooks, ListWorkspaces) cannot see
		// the new row. Reject up-front and direct the caller at the right reactor.
		if (projectTypeStr == null || (projectTypeStr = projectTypeStr.trim()).isEmpty()) {
			projectType = IProject.PROJECT_TYPE.INSIGHTS;
		} else {
			try {
				projectType = IProject.PROJECT_TYPE.valueOf(projectTypeStr);
			} catch (IllegalArgumentException e) {
				throw new IllegalArgumentException(
						"Invalid projectType '" + projectTypeStr + "'. Allowed values: CODE, BLOCKS, INSIGHTS.");
			}
			if (projectType == IProject.PROJECT_TYPE.WORKSPACE) {
				throw new IllegalArgumentException("CreateProject cannot create WORKSPACE-type projects. "
						+ "Use AddWorkspace(name='...') instead — it performs the additional "
						+ "inference-tracking WORKSPACE row + WORKSPACE_RESOURCE inserts that "
						+ "CreateProject skips.");
			}
			if (projectType == IProject.PROJECT_TYPE.SKILL) {
				throw new IllegalArgumentException("CreateProject cannot create SKILL-type projects. "
						+ "Use CreateSkill(...) instead; it performs the additional skill-metadata "
						+ "wiring that CreateProject skips.");
			}
			if (projectType == IProject.PROJECT_TYPE.NOTEBOOK) {
				throw new IllegalArgumentException("CreateProject cannot create NOTEBOOK-type projects. "
						+ "Use CreateNotebook(catalogName='...') instead; it scaffolds the sample .ipynb "
						+ "file that CreateProject skips.");
			}
			if (projectType == IProject.PROJECT_TYPE.AUTOMATION) {
				throw new IllegalArgumentException("CreateProject cannot create AUTOMATION-type projects. "
						+ "Use CreateAutomation(catalogName='...') instead; it scaffolds the automation "
						+ "definition, configuration, and MCP tool metadata.");
			}
		}
		String gitProvider = this.keyValue.get(this.keysToGet[index++]);
		String gitCloneUrl = this.keyValue.get(this.keysToGet[index++]);

		String mcpEndpoint = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.MCP_ENDPOINT.getKey()));
		String mcpAuthScheme = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.MCP_AUTH_SCHEME.getKey()));
		String mcpAuthToken = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey()));
		// the external MCP is checked before the project exists, so a refused call
		// creates nothing
		if (mcpEndpoint == null) {
			if (mcpAuthScheme != null || mcpAuthToken != null) {
				throw new IllegalArgumentException(
						"An external MCP auth scheme or token needs the mcpEndpoint of the server it is for");
			}
		} else {
			ProjectRemoteMCP.requireUserCanSet(user, mcpEndpoint, null);
			ProjectRemoteMCP.validateEndpoint(mcpEndpoint);
		}

		// generateNewProject runs the publisher and admin only checks for adding a
		// project of this type, registers it in the security database and makes
		// the user owner
		IProject project = ProjectHelper.generateNewProject(projectName, projectType, global, gitProvider, gitCloneUrl,
				this.insight.getUser(), logger);

		NounMetadata mcpWarning = null;
		if (mcpEndpoint != null) {
			try {
				ProjectRemoteMCP.save(project, mcpEndpoint, mcpAuthScheme, mcpAuthToken);
			} catch (IllegalArgumentException | SemossPixelException e) {
				// the project exists, so it is returned with what to set again
				mcpWarning = NounMetadata.getWarningNounMessage(
						"The project was created, but its external MCP could not be saved. Set it with SetRemoteMCP. "
								+ e.getMessage());
			}
		}

		Map<String, Object> retMap = UploadUtilities.getProjectReturnData(this.insight.getUser(),
				project.getProjectId());
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_CREATE, project.getProjectId(),
				projectName, Map.of("projectType", projectType.name(), "global", global));
		NounMetadata retNoun = new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP,
				PixelOperationType.MARKET_PLACE_ADDITION);
		if (warning != null) {
			retNoun.addAdditionalReturn(warning);
		}
		if (mcpWarning != null) {
			retNoun.addAdditionalReturn(mcpWarning);
		}
		return retNoun;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Creates a new CODE, BLOCKS or INSIGHTS project with the given name and returns its details. The type defaults to INSIGHTS, and a public request from a non-admin is made private with a warning when only admins may make projects public. An mcpEndpoint points the new project's MCP at an external MCP server in the same call, as SetRemoteMCP does. When only admins can point a project at an external MCP server (ADMIN_ONLY_PROJECT_EXTERNAL_MCP), a non-admin's request with an mcpEndpoint is refused before the project is created.")
				.key(ReactorKeysEnum.GLOBAL, key -> key.type(Boolean.class))
				.key(ReactorKeysEnum.CATALOG_NAME,
						"The name for this project. Note: the project ID is randomly generated and is not passed into this method")
				.key(ReactorKeysEnum.PROVIDER,
						"The GIT provider - user must be logged in with this provider for credentials")
				.key(ReactorKeysEnum.URL, "The GIT repository URL to clone for this project")
				.key(ReactorKeysEnum.MCP_ENDPOINT,
						"Optional http/https url of an external MCP server for the new project's MCP to use in place of its own tools")
				.key(ReactorKeysEnum.MCP_AUTH_SCHEME,
						"Optional authentication scheme for the external MCP server, such as Bearer or Basic; defaults to Bearer when a token is provided. Needs mcpEndpoint")
				.key(ReactorKeysEnum.MCP_AUTH_TOKEN,
						"Optional credential for the external MCP server. Needs mcpEndpoint");
	}

}
