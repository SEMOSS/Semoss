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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.cluster.util.DeleteProjectRunner;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserTrackingUtils;
import prerna.util.SystemDefaultEngines;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

public class DeleteWorkspaceReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(DeleteWorkspaceReactor.class);

	public DeleteWorkspaceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.WORKSPACE_ID.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		User user = this.insight.getUser();
		String workspaceId = this.keyValue.get(ReactorKeysEnum.WORKSPACE_ID.getKey());

		if (SystemDefaultEngines.getSystemAgents().contains(workspaceId)) {
			throw new IllegalArgumentException(
					"Workspace " + workspaceId + " is a built-in system agent and cannot be deleted");
		}

		// When workspace deletes are kept for admins, this reactor refuses every
		// caller, admins included; admins delete through AdminDeleteWorkspaceReactor
		if (CatalogAdminSettings.adminOnly(Resource.WORKSPACE, Operation.DELETE)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		boolean isOwner = SecurityProjectUtils.userIsOwner(user, workspaceId);
		if (!isOwner) {
			throw new IllegalArgumentException("Workspace " + workspaceId
					+ " does not exist or user does not have permissions to delete the workspace. "
					+ "User must be the owner to perform this function.");
		}
		SecurityProjectUtils.requireNotTwinForDeletion(workspaceId);
		// The id must name a workspace, so this reactor never deletes another kind of
		// project the user owns, such as an app or a skill
		IProject project = null;
		if (AbstractSecurityUtils.containsProjectId(workspaceId)) {
			project = Utility.getProject(workspaceId);
			if (project == null || project.getProjectType() != IProject.PROJECT_TYPE.WORKSPACE) {
				throw new IllegalArgumentException("Project " + workspaceId + " is not a workspace");
			}
		}
		try {
			// Removes the workspace row and its resource links from the model
			// inference logs and detaches the rooms that pointed at it
			ModelInferenceLogsUtils.deleteWorkspaceEntry(workspaceId);
			// The workspace's project is torn down only when the security database
			// has it
			if (project != null) {
				deleteProject(project);
				// In a cluster the project is also removed from cloud storage, on a
				// background thread
				if (ClusterUtil.IS_CLUSTER) {
					Thread.ofVirtual().start(new DeleteProjectRunner(workspaceId));
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to delete workspace '{}'.", workspaceId, e);
			return getError("Error during workspace delete: " + e.getMessage());
		}
		UserAuditTrailUtils.recordWorkspaceLifecycle(user, AuditEventType.WORKSPACE_DELETE, workspaceId, null, null);
		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

	/**
	 * 
	 * @param project
	 * @return
	 */
	private boolean deleteProject(IProject project) {
		String projectId = project.getProjectId();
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
			classLogger.error("Failed to delete workspace project files for project '{}'.", projectId, e);
		}

		return true;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Deletes a workspace the caller owns. Built-in agents and personas cannot be deleted.")
				.key(ReactorKeysEnum.WORKSPACE_ID, "The id of the workspace to delete")
				.output(Boolean.class, "True once the workspace is deleted");
	}
}
