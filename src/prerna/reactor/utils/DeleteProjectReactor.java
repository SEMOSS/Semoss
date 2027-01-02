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
package prerna.reactor.utils;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ArrayList;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.cluster.util.DeleteProjectRunner;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserTrackingUtils;
import prerna.util.SystemDefaultEngines;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Deletes projects owned by the caller and removes project-type-specific
 * references before the project assets are torn down.
 */
public class DeleteProjectReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(DeleteProjectReactor.class);

	public DeleteProjectReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey() };
	}

	@Override
	public NounMetadata execute() {
		User user = this.insight.getUser();
		List<String> projectIds = getProjectIds();
		for (String projectId : projectIds) {
			// When deletes of this project type are kept for admins, this reactor
			// refuses every caller, admins included; admins delete through
			// AdminDeleteProjectReactor
			// we may have the alias
			if (CatalogAdminSettings.adminOnlyForProject(projectId, Operation.DELETE)) {
				throwFunctionalityOnlyExposedForAdminsError();
			}

			boolean isOwner = SecurityProjectUtils.userIsOwner(user, projectId);
			if (!isOwner) {
				throw new IllegalArgumentException("Project " + projectId
						+ " does not exist or user does not have permissions to delete the project. "
						+ "User must be the owner to perform this function.");
			}

			// Projects built into the platform cannot be deleted, even by their owner
			if (SystemDefaultEngines.getSystemApps().contains(projectId)
					|| SystemDefaultEngines.getSystemSkills().contains(projectId)
					|| SystemDefaultEngines.getSystemMCPs().contains(projectId)
					|| SystemDefaultEngines.getSystemAgents().contains(projectId)) {
				throw new IllegalArgumentException(
						"Project " + projectId + " is a built-in platform app/MCP/skill/agent and cannot be deleted");
			}
			SecurityProjectUtils.requireNotTwinForDeletion(projectId);
		}

		for (String projectId : projectIds) {
			IProject project = Utility.getProject(projectId);
			IProject.PROJECT_TYPE projectType = project.getProjectType();
			String projectName = project.getProjectName();
			deleteProject(project);
			UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_DELETE, projectId, projectName,
					projectType == null ? null : Map.of("projectType", projectType.name()));
			// also remove this project in case it is the current insight's project id
			if (projectId.equals(this.insight.getContextProjectId())) {
				this.insight.setContextProjectId(null);
				this.insight.setContextProjectName(null);
			}

			// Run the delete thread in the background for removing from cloud storage
			if (ClusterUtil.IS_CLUSTER) {
				Thread.ofVirtual().start(new DeleteProjectRunner(projectId));
			}
		}

		return new NounMetadata(true, PixelDataType.BOOLEAN, PixelOperationType.DELETE_PROJECT);
	}

	/**
	 * 
	 * @param project
	 * @return
	 */
	private boolean deleteProject(IProject project) {
		String projectId = project.getProjectId();
		// An automation's scheduled jobs are removed with it
		if (project.getProjectType() == IProject.PROJECT_TYPE.AUTOMATION) {
			SchedulerDatabaseUtility.removeJobsForProject(projectId);
		}
		// skill-projects carry WORKSPACE_RESOURCE__ refs + CONFIG_JSON.skills[]
		// mirrors in modellogs; scrub those before tearing down the project itself
		if (project.getProjectType() == IProject.PROJECT_TYPE.SKILL) {
			try {
				ModelInferenceLogsUtils.detachSkillFromAllWorkspaces(projectId);
			} catch (Exception e) {
				classLogger.error("Failed to detach skill project '{}' from workspaces.", projectId, e);
			}
		}
		// an agent's row, its resource links and its rooms' links to it are in
		// modellogs; a row left behind stops the agent from being imported again
		if (project.getProjectType() == IProject.PROJECT_TYPE.WORKSPACE) {
			try {
				ModelInferenceLogsUtils.deleteWorkspaceEntry(projectId);
			} catch (Exception e) {
				classLogger.error("Failed to delete the workspace entry of agent project '{}'.", projectId, e);
			}
		}
		// remove from DIHelper
		UploadUtilities.removeProjectFromDIHelper(projectId);
		// remove from security
		SecurityProjectUtils.deleteProject(this.insight.getUser(), projectId);
		// remove from user tracking
		UserTrackingUtils.deleteProject(projectId);

		// now try to actually remove from disk
		try {
			project.delete();
		} catch (IOException e) {
			classLogger.error("Failed to delete project files for project '{}'.", projectId, e);
		}

		return true;
	}

	/**
	 * Get inputs
	 * 
	 * @return list of projects to delete
	 */
	public List<String> getProjectIds() {
		List<String> projectIds = new ArrayList<>();

		// see if added as key
		GenRowStruct grs = this.store.getGenRowStruct(this.keysToGet[0]);
		if (grs != null && !grs.isEmpty()) {
			int size = grs.size();
			for (int i = 0; i < size; i++) {
				projectIds.add(grs.get(i).toString());
			}
			return projectIds;
		}

		// no key is added, grab all inputs
		int size = this.curRow.size();
		for (int i = 0; i < size; i++) {
			projectIds.add(this.curRow.get(i).toString());
		}
		return projectIds;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Deletes projects the caller owns. Built-in projects and personas cannot be deleted.")
				.key(ReactorKeysEnum.PROJECT, key -> key.list(String.class).description("The ids of the projects to delete"))
				.output(Boolean.class, "True once the projects are deleted");
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = new HashMap<>();
		// default to auto execution for reactors
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		// sidebar to view default json for reactor input+output
		meta.put(MCPUtility.UI_DISPLAY_LOCATION, MCPUtility.MCPDisplayOption.SIDEBAR.getValue());
		return meta;
	}
}
