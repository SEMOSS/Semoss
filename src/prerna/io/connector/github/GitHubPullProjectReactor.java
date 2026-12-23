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
package prerna.io.connector.github;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.project.git.ProjectGitRemote;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;
import prerna.util.git.ProjectSpace;

/**
 * Pulls the latest changes from the GitHub repository linked to a project. Same
 * as {@code ProjectGitPull}.
 */
public class GitHubPullProjectReactor extends AbstractReactor {

	public GitHubPullProjectReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		this.organizeKeys();
		String project = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.PROJECT.getKey()));
		if (project == null) {
			throw new SemossPixelException("Project is required.");
		}
		ProjectSpace space = ProjectSpace.parse(project);
		if (!SecurityProjectUtils.userCanEditProject(this.insight.getUser(), space.projectId())) {
			throw new SemossPixelException("Project does not exist or user does not have access to edit the project.");
		}
		return new NounMetadata(
				ProjectGitRemote.require(space.projectId()).pull(this.insight.getUser(), space),
				PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Pull the latest changes from the GitHub repository linked to a project")
				.key(ReactorKeysEnum.PROJECT, "The project id, or <project id>::<branch> for one branch");
	}
}
