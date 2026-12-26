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
package prerna.reactor.project.git;

import java.io.File;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.errors.GitAPIException;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ProjectSyncUtility;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.ProjectSpace;

/**
 * Does something to one branch of an app that is not the default one. Public,
 * because the scan that registers reactors does not look past a class that is not.
 */
public abstract class AbstractProjectBranchReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AbstractProjectBranchReactor.class);
	protected static final String BRANCH = "branch";

	/**
	 * @param branch        an existing branch, never the default one
	 * @param defaultBranch the branch checked out in the main folder
	 * @param result        what to answer. The project does not reach the other servers
	 *                      of a cluster when "success" is false
	 */
	protected abstract void run(User user, ProjectSpace branch, File main, String defaultBranch,
			Map<String, Object> result) throws IOException, GitAPIException;

	/** Finishes the sentence "Could not ... the branch". */
	protected abstract String verb();

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();
		String projectId = this.keyValue.get(ReactorKeysEnum.PROJECT.getKey()).trim();
		String name = this.keyValue.get(BRANCH).trim();
		if (!SecurityProjectUtils.userCanEditProject(user, projectId)) {
			throw new SemossPixelException("Project does not exist or user does not have access to edit the project");
		}
		// one at a time for an app, with its pushes and pulls
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			ProjectSpace branch = ProjectSpace.parse(projectId + "::" + name);
			File main = branch.mainFolder();
			if (!GitBranchWorkspace.hasBranch(main, name)) {
				throw new SemossPixelException("Branch '" + name + "' does not exist");
			}
			String defaultBranch = GitBranchWorkspace.currentBranch(main);
			if (name.equals(defaultBranch)) {
				throw new SemossPixelException("Could not " + verb() + " '" + name + "', because it is the default branch");
			}
			Map<String, Object> result = new LinkedHashMap<>();
			result.put("project", projectId);
			result.put(BRANCH, name);
			result.put("success", true);
			run(user, branch, main, defaultBranch, result);
			if (Boolean.TRUE.equals(result.get("success"))) {
				ClusterUtil.pushProject(projectId);
			}
			return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
		} catch (IllegalArgumentException | IllegalStateException e) {
			throw new SemossPixelException(e.getMessage(), e);
		} catch (IOException | GitAPIException e) {
			classLogger.error("Could not {} branch '{}' of project {}", verb(), name, projectId, e);
			throw new SemossPixelException("Could not " + verb() + " the branch: " + e.getMessage(), e);
		} finally {
			lock.unlock();
		}
	}
}
