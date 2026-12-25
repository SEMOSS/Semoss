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
package prerna.engine.impl.model.inferencetracking.reactors.workspaces;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;

public class AddWorkspaceReactor extends AbstractWorkspaceReactor {

	private static final Logger classLogger = LogManager.getLogger(AddWorkspaceReactor.class);
	private static final String CLASS_NAME = AddWorkspaceReactor.class.getName();

	public AddWorkspaceReactor() {
		this.keysToGet = new String[] { NAME, DESCRIPTION, SYSTEM_PROMPT, ReactorKeysEnum.MCP.getKey(), PROMPTS, SKILLS,
				USE_DEFAULT_AGENT_TOOLS };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		return createWorkspace((user, workspaceId, project) -> {
		});
	}

	/** What a kind of agent adds to its new workspace. */
	@FunctionalInterface
	protected interface CreationStep {
		/**
		 * Finishes the new workspace.
		 *
		 * @param user        the signed in user, who owns it
		 * @param workspaceId the workspace's id
		 * @param project     the workspace's project
		 * @throws Exception when it cannot be finished, which removes the workspace
		 */
		void finish(User user, String workspaceId, IProject project) throws Exception;
	}

	/**
	 * Creates a workspace from the reactor's inputs.
	 *
	 * @param lastStep what makes it the kind of agent it is, such as a persona's
	 *                 mark. It is part of the creation, so a refusal there rolls back
	 *                 the new workspace
	 * @return the new workspace's id, or an error
	 */
	protected NounMetadata createWorkspace(CreationStep lastStep) {
		Logger logger = getLogger(CLASS_NAME);

		organizeKeys();

		User user = this.insight.getUser();

		String workspaceId = UUID.randomUUID().toString();
		String workspaceName = this.keyValue.get(NAME);

		if (!Utility.validateName(workspaceName)) {
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		String workspaceDescription = this.keyValue.get(DESCRIPTION);
		String workspaceSystemPrompt = this.keyValue.get(SYSTEM_PROMPT);
		boolean useDefaultToolsProvided = getGenRowStruct(USE_DEFAULT_AGENT_TOOLS) != null;
		Boolean useDefaultTools = null;
		if (useDefaultToolsProvided) {
			String raw = this.keyValue.get(USE_DEFAULT_AGENT_TOOLS);
			if (!"true".equalsIgnoreCase(raw) && !"false".equalsIgnoreCase(raw)) {
				return getError(USE_DEFAULT_AGENT_TOOLS + " must be true or false");
			}
			useDefaultTools = Boolean.valueOf(raw);
		}

		Set<String> engines = new HashSet<>();
		Set<String> projectDependencies = new HashSet<>();
		List<Map<String, String>> workspaceResources = new ArrayList<>();
		Set<String> skillIds = new LinkedHashSet<>();
		try {
			validateWorkspaceInputs(user, workspaceId, null, null, engines, projectDependencies, workspaceResources,
					skillIds);
		} catch (IllegalArgumentException e) {
			return getError(e.getMessage());
		}

		IProject workspaceProject = null;
		try {
			workspaceProject = ProjectHelper.createWorkspaceProject(workspaceId, workspaceName,
					IProject.PROJECT_TYPE.WORKSPACE, false, null, null, user, logger);
			ModelInferenceLogsUtils.createNewWorkspaceEntry(workspaceId, User.getPrimaryUserIdAndTypePair(user),
					workspaceName, workspaceDescription, workspaceSystemPrompt, workspaceResources,
					configJsonWithCoreFields(workspaceSystemPrompt, engines, projectDependencies, skillIds,
							useDefaultToolsProvided, useDefaultTools));
			lastStep.finish(user, workspaceId, workspaceProject);
		} catch (Exception e) {
			classLogger.error("Failed to create workspace '{}' (ID: {}).", workspaceName, workspaceId, e);
			if (workspaceProject != null) {
				try {
					SecurityProjectUtils.deleteProject(user, workspaceId);
				} catch (Exception e2) {
					classLogger.error("Failed to remove security rows for partial workspace '{}'.", workspaceId, e2);
				}
				try {
					workspaceProject.delete();
				} catch (IOException e2) {
					classLogger.error("Failed to delete partially created workspace project '{}'.", workspaceId, e2);
				}
			}
			try {
				ModelInferenceLogsUtils.deleteWorkspaceEntry(workspaceId);
			} catch (Exception e2) {
				classLogger.error("Failed to rollback workspace inference log entry for workspace '{}'.", workspaceId,
						e2);
			}

			return getError("Failed to create workspace: " + e.getMessage());
		}

		recordWorkspaceDependencies(user, workspaceId);
		UserAuditTrailUtils.recordWorkspaceLifecycle(user, AuditEventType.WORKSPACE_CREATE, workspaceId, workspaceName,
				Map.of("resourceCount", workspaceResources.size(), "dependencyCount",
						engines.size() + projectDependencies.size() + skillIds.size()));
		return getSuccess(workspaceId);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Create a private agent workspace")
				.key(NAME, "The agent's name")
				.key(DESCRIPTION, "What the agent is for")
				.key(SYSTEM_PROMPT, "The agent's instructions")
				.key(ReactorKeysEnum.MCP, key -> key.type(List.class)
						.description("The toolboxes the agent can use, each a map with its id and type"))
				.key(PROMPTS, key -> key.list(String.class).description("Ids of the prompts attached to the agent"))
				.key(SKILLS, key -> key.list(String.class).description("Ids of the skills attached to the agent"))
				.key(USE_DEFAULT_AGENT_TOOLS, key -> key.type(Boolean.class)
						.description("Whether the agent can use the general built-in tools. Defaults to true."))
				.output(String.class, "The new agent's workspace id");
	}

}
