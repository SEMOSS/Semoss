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

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.tcp.PayloadStruct;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Settings;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.git.ProjectSpace;

public class CompileAppReactorsReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CompileAppReactorsReactor.class);

	public CompileAppReactorsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.RELEASE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		String projectId = this.keyValue.get(this.keysToGet[0]);
		Boolean release = Boolean.parseBoolean(this.keyValue.get(this.keysToGet[1]) + "");

		List<String> messages = new ArrayList<>();

		String branch = branchToCompile(projectId, release);
		if (branch != null) {
			String id = ProjectSpace.projectId(ValueUtils.isBlank(projectId) ? insight.getContextProjectId() : projectId);
			String output = Utility.getProject(id).compileBranchReactors(branch);
			messages.add("Compiled reactors for branch '" + branch + "' of project '" + id + "'.");
			messages.add(output == null ? "No compiler.out for project" : output);
		} else if (projectId != null && !projectId.isEmpty()) {
			projectId = ProjectSpace.publishableProjectId(this.insight.getUser(), projectId);
			// make sure valid id for user
			if (!SecurityProjectUtils.userCanViewProject(this.insight.getUser(), projectId)) {
				// you dont have access
				throw new IllegalArgumentException(
						"Project does not exist or user does not have access to the project");
			}

			IProject project = Utility.getProject(projectId);
			try {
				clearProjectAssets(project, release);
				messages.add("Compiled reactors for project '" + project.getProjectId() + "'.");
				messages.add(loadCompilerOutput(project));
			} catch (IllegalArgumentException e) {
				messages.add(e.getMessage());
			}
		} else {
			// clear the context project
			if (insight.getContextProjectId() != null) {
				IProject project = Utility.getProject(insight.getContextProjectId());
				try {
					clearProjectAssets(project, release);
					messages.add("Compiled reactors for project '" + project.getProjectId() + "'.");
					messages.add(loadCompilerOutput(project));
				} catch (IllegalArgumentException e) {
					messages.add(e.getMessage());
				}
			}
			// clear the insight saved reactor
			if (insight.getProjectId() != null) {
				IProject project = Utility.getProject(insight.getProjectId());
				try {
					clearProjectAssets(project, release);
					messages.add("Compiled reactors for project '" + project.getProjectId() + "'.");
					messages.add(loadCompilerOutput(project));
				} catch (IllegalArgumentException e) {
					messages.add(e.getMessage());
				}
			}
		}

		return new NounMetadata(messages, PixelDataType.VECTOR);
	}

	/**
	 * The branch to compile on its own: the one in the id, or the one open in the
	 * insight when no id is given.
	 * 
	 * @param space   the project id, with or without a branch, may be blank
	 * @param release whether the build is to be released
	 * @return the branch, or null to compile the default one
	 * @throws IllegalArgumentException when a branch viewers do not get is released
	 */
	private String branchToCompile(String space, boolean release) {
		ProjectSpace open = ValueUtils.isBlank(space)
				? new ProjectSpace(this.insight.getContextProjectId(), this.insight.getContextProjectBranch())
				: ProjectSpace.parse(space);
		if (open.branch() == null) {
			return null;
		}
		User user = this.insight.getUser();
		if (!SecurityProjectUtils.userCanEditProject(user, open.projectId())) {
			throw new IllegalArgumentException("Project does not exist or user does not have access to the project");
		}
		if (release) {
			ProjectSpace.publishableProjectId(user, open.id());
		}
		return open.isDefault() ? null : open.branch();
	}

	/**
	 * 
	 * @param project
	 */
	private void clearProjectAssets(IProject project, boolean release) {
		User user = this.insight.getUser();
		String projectId = project.getProjectId();
		// checked before compiling, so a release the user cannot make leaves no build
		// behind that only this container has
		if (release && !SecurityProjectUtils.userCanEditProject(user, projectId)) {
			throw new IllegalArgumentException(
					"Project '" + projectId + "' does not exist or user does not have edit access to the project.");
		}

		project.clearClassCache();
		project.compileReactors();
		if (release) {
			String projectName = project.getProjectName();
			String projectVersionFolder = AssetUtility.getProjectVersionFolder(projectName, projectId);
			String projectAssetFolder = projectVersionFolder + "/" + Constants.ASSETS_FOLDER;

			// a project without a java folder has no reactors to release, and pushing
			// the missing folder fails in a cluster
			File javaFolder = new File(projectAssetFolder + DIR_SEPARATOR + "java");
			if (javaFolder.isDirectory()) {
				// push the compiled code
				ClusterUtil.pushProjectFolder(project, projectVersionFolder, Constants.ASSETS_FOLDER + "/" + "java");

				// might need to also push the classes folder
				File compiledClasses = new File(projectAssetFolder + DIR_SEPARATOR + "classes");
				if (compiledClasses.exists() && compiledClasses.isDirectory()) {
					ClusterUtil.pushProjectFolder(project, projectVersionFolder,
							Constants.ASSETS_FOLDER + "/" + "classes");
				}

				SecurityProjectUtils.setReactorCompilation(user, projectId);
			}
		}

		// if we are doing reactors on socket side
		boolean executeOnSocket = "SOCKET"
				.equalsIgnoreCase(Utility.getDIHelperProperty(Settings.CUSTOM_REACTOR_EXECUTION));

		if (executeOnSocket && this.insight.getUser() != null
				&& this.insight.getUser().getJavaSocketClient(false) != null) {
			PayloadStruct ps = new PayloadStruct();
			ps.operation = PayloadStruct.OPERATION.PROJECT;
			ps.projectId = insight.getContextProjectId();
			ps.methodName = "clearClassCache";
			ps.hasReturn = false;

			this.insight.getUser().getJavaSocketClient(false).executeCommand(ps);
		}
	}

	/**
	 * 
	 * @param project
	 * @return
	 */
	private String loadCompilerOutput(IProject project) {
		String projectId = project.getProjectId();
		String projectName = project.getProjectName();

		String projectAssetFolder = AssetUtility.getProjectVersionFolder(projectName, projectId) + "/"
				+ Constants.ASSETS_FOLDER;
		File compiledClasses = new File(
				projectAssetFolder + DIR_SEPARATOR + "classes" + DIR_SEPARATOR + "compileerror.out");
		if (!compiledClasses.exists() || !compiledClasses.isFile()) {
			return "No compiler.out for project";
		}

		try {
			return FileUtils.readFileToString(compiledClasses, Charset.forName("UTF-8"));
		} catch (IOException e) {
			classLogger.error("Could not read the compiled classes file {}", compiledClasses, e);
			return e.getMessage();
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Compile the custom reactors associcated with an app").key(
				ReactorKeysEnum.RELEASE,
				"If release=true, the change will be persisted to cloud storage and propagate to other containers");
	}
}
