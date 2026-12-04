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
package prerna.reactor.agent.skill;

import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyRole;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.inferencetracking.reactors.workspaces.AbstractWorkspaceReactor;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.ValueUtils;

/**
 * Detaches a skill from a workspace. Mirrors
 * {@link AttachSkillToWorkspaceReactor}: removes the
 * {@code WORKSPACE_RESOURCE__} row, the matching {@code CONFIG_JSON.skills[]}
 * entry, and the {@code CATALOGDEPENDENCIES} entry.
 *
 * <p>
 * No-op when the attachment does not exist. Does not delete the skill itself;
 * use {@code DeleteSkillReactor} for that.
 *
 * <p>
 * Authorization: user must have edit access to the workspace
 * ({@link SecurityProjectUtils#userCanEditProject}). No skill-side check -
 * detaching is always allowed for someone who can edit the workspace.
 *
 * <p>
 * Inputs:
 * <ul>
 * <li>{@code workspaceId} - workspace identifier (required)</li>
 * <li>{@code skillId} - skill project to detach (required)</li>
 * </ul>
 */
public class DetachSkillFromWorkspaceReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(DetachSkillFromWorkspaceReactor.class);

	private static final String SKILL_ID = "skillId";

	public DetachSkillFromWorkspaceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.WORKSPACE_ID.getKey(), SKILL_ID };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		String workspaceId = this.keyValue.get(ReactorKeysEnum.WORKSPACE_ID.getKey());
		String skillId = ValueUtils.trimToNull(this.keyValue.get(SKILL_ID));

		if (workspaceId == null || workspaceId.isEmpty()) {
			throw new IllegalArgumentException("workspaceId is required");
		}
		if (skillId == null) {
			throw new IllegalArgumentException("skillId is required");
		}

		User user = this.insight.getUser();
		if (!SecurityProjectUtils.userCanEditProject(user, workspaceId)) {
			throw new IllegalArgumentException(
					"Workspace " + workspaceId + " does not exist or user does not have permission to edit it");
		}

		Map<String, Object> response = new HashMap<>();
		response.put("workspace_id", workspaceId);

		int deleted = ModelInferenceLogsUtils.deleteWorkspaceResource(workspaceId, skillId,
				AbstractWorkspaceReactor.SKILL_RESOURCE_TYPE);
		response.put("skill_id", skillId);
		response.put("removed", deleted > 0);

		try {
			ModelInferenceLogsUtils.removeSkillFromWorkspaceConfigJson(workspaceId, skillId);
		} catch (Exception mirrorEx) {
			classLogger.warn(
					"Detached skill '{}' from workspace '{}' but failed to mirror removal out of CONFIG_JSON.skills",
					skillId, workspaceId, mirrorEx);
			response.put("warning", "Skill detached but CONFIG_JSON sync failed: " + mirrorEx.getMessage());
		}

		if (deleted > 0) {
			try {
				SecurityCatalogDependencyUtils.removeAutomaticDependency(user, workspaceId,
						IProject.PROJECT_TYPE.WORKSPACE.name(), skillId, CatalogDependencyRole.SKILL);
			} catch (Exception depEx) {
				classLogger.warn(
						"Detached skill '{}' from workspace '{}' but failed to remove CATALOGDEPENDENCIES entry",
						skillId, workspaceId, depEx);
				response.put("dependency_warning",
						"Skill detached but CATALOGDEPENDENCIES sync failed: " + depEx.getMessage());
			}
			UserAuditTrailUtils.recordResourceEvent(user, AuditEventType.SKILL_DETACH, AuditTargetType.SKILL, skillId,
					null, workspaceId, null, null, Map.of("workspaceId", workspaceId));
		}

		return new NounMetadata(response, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Detaches a skill from a workspace: removes the WORKSPACE_RESOURCE__ row and the matching "
						+ "CONFIG_JSON.skills[] entry. No-op when the skill is not attached.")
				.key(ReactorKeysEnum.WORKSPACE_ID, "Workspace identifier")
				.key(SKILL_ID, "Identifier of the skill project to detach");
	}
}
