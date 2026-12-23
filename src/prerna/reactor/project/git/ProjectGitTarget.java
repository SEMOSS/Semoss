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
import java.util.Map;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.reactor.ProjectCustomReactorCompilator;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.git.GitReactorTarget;
import prerna.util.git.GitTargetHandle;
import prerna.util.git.ProjectSpace;

/**
 * Binds the shared git working-tree reactors to projects: the project pixel
 * key, project security, and the project version folder.
 */
public final class ProjectGitTarget implements GitReactorTarget {

	private static final Logger classLogger = LogManager.getLogger(ProjectGitTarget.class);

	public static final GitReactorTarget INSTANCE = new ProjectGitTarget();

	private ProjectGitTarget() {

	}

	@Override
	public String getIdKey() {
		return ReactorKeysEnum.PROJECT.getKey();
	}

	@Override
	public String getLabel() {
		return "project";
	}

	@Override
	public String getLabelWithArticle() {
		return "a project";
	}

	@Override
	public PixelOperationType getOpType() {
		return PixelOperationType.PROJECT_INFO;
	}

	@Override
	public boolean userCanView(User user, String targetId) {
		ProjectSpace space = ProjectSpace.parse(targetId);
		return space.branch() == null ? SecurityProjectUtils.userCanViewProject(user, space.projectId())
				: SecurityProjectUtils.userCanEditProject(user, space.projectId());
	}

	@Override
	public boolean userCanEdit(User user, String targetId) {
		return SecurityProjectUtils.userCanEditProject(user, ProjectSpace.projectId(targetId));
	}

	@Override
	public GitTargetHandle resolve(String targetId) {
		ProjectSpace space = ProjectSpace.parse(targetId);
		IProject project = Utility.getProject(space.projectId());
		String versionFolder = space.branch() == null
				? EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT, space.projectId(),
						project.getEngineName())
				: space.versionFolder();
		return new GitTargetHandle(targetId, versionFolder,
				() -> ClusterUtil.pushProjectFolder(project, versionFolder), space::commitBack);
	}

	/** A new branch must not change what viewers get. */
	@Override
	public boolean checksOutNewBranch() {
		return false;
	}

	/** The project's folder holds the default branch, which only authors choose. */
	@Override
	public void beforeCheckout(User user, String targetId, String branch) {
		if (targetId.contains("::")) {
			throw new SemossPixelException("A branch folder cannot switch branches");
		}
		if (!SecurityProjectUtils.userIsOwner(user, targetId)) {
			throw new SemossPixelException("Only an author can change the default branch");
		}
		new ProjectSpace(targetId, branch).prepareToBecomeDefault();
	}

	/**
	 * The files and Python of the new default branch are live at once, so its Java
	 * is compiled too. A compile error is returned and does not undo the switch,
	 * which may be the way back to a working version.
	 */
	@Override
	public Map<String, Object> afterCheckout(String targetId, String branch) {
		new ProjectSpace(targetId, branch).removeWorkspace();
		String errors = reloadJava(targetId);
		return errors == null ? Map.of() : Map.of("compileErrors", errors);
	}

	/**
	 * Compiles and loads the default branch's Java after its files changed.
	 *
	 * @return the compile output when it failed, otherwise null
	 */
	public static String reloadJava(String projectId) {
		try {
			File assets = new File(new ProjectSpace(projectId, null).mainFolder(), Constants.ASSETS_FOLDER);
			File classes = new File(assets, "classes");
			if (!new File(assets, "java").exists() && new File(classes, "compileerror.out").exists()) {
				// built from files that are gone, and would be loaded on the next start
				FileUtils.deleteDirectory(classes);
			}
			IProject project = Utility.getProject(projectId);
			project.clearClassCache();
			project.compileReactors();
			String output = project.getCompileOutput();
			return ProjectCustomReactorCompilator.isFailed(projectId) && output != null && !output.isBlank() ? output
					: null;
		} catch (IOException | RuntimeException e) {
			classLogger.error("Could not load the Java reactors of project {}", projectId, e);
			return "The Java reactors could not be loaded. Compile the app to try again.";
		}
	}
}
