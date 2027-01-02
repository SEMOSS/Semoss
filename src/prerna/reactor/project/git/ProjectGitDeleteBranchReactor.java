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
import java.util.Set;

import org.eclipse.jgit.api.errors.GitAPIException;

import prerna.auth.User;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.GitRemoteSync;
import prerna.util.git.ProjectSpace;

/**
 * Deletes a branch of an app and its folder. The default branch cannot be
 * deleted, and the Git server's copy of a branch stays.
 */
public class ProjectGitDeleteBranchReactor extends AbstractProjectBranchReactor {

	private static final String FORCE = "force";

	public ProjectGitDeleteBranchReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), BRANCH, FORCE };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	protected void run(User user, ProjectSpace branch, File main, String defaultBranch, Map<String, Object> result)
			throws IOException, GitAPIException {
		String name = branch.branch();
		if (!Boolean.parseBoolean(this.keyValue.get(FORCE))) {
			File work = branch.workspace();
			Set<String> files = Set.of();
			if (work.exists()) {
				branch.commitBack();
				files = GitRemoteSync.uncommittedWork(work);
			}
			int commits = GitBranchWorkspace.commitsOnlyOn(main, name);
			if (commits > 0 || !files.isEmpty()) {
				result.put("success", false);
				result.put("commits", commits);
				result.put("files", files);
				result.put("message", "Branch '" + name + "' has work that is nowhere else: " + commits
						+ " commits and " + files.size() + " files that are not committed. Nothing was deleted."
						+ " Delete it with force=true to lose that work.");
				return;
			}
		}
		// first, so that a new branch of the same name never starts from old files
		branch.deleteWorkspace();
		result.put("head", GitBranchWorkspace.deleteBranch(main, name));
	}

	@Override
	protected String verb() {
		return "delete";
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Delete a branch of an app. A branch with work that is nowhere else is only deleted with"
						+ " force. The default branch and the Git server's copy stay")
				.key(ReactorKeysEnum.PROJECT, "The project id").key(BRANCH, "The branch to delete")
				.key(FORCE, "true to delete work that is on no other branch. The default is false");
	}
}
