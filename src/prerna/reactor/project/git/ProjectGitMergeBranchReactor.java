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

import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.lib.PersonIdent;

import prerna.auth.User;
import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.Constants;
import prerna.util.git.GitBranchMerge;
import prerna.util.git.GitRemoteSync;
import prerna.util.git.ProjectSpace;

/**
 * Merges a branch into the app's default one. Its files, Python and Java are used
 * at once, as with any change to the default branch, and its pages after the next
 * publish. An app linked to GitHub merges there, where the team reviews.
 */
public class ProjectGitMergeBranchReactor extends AbstractProjectBranchReactor {

	private static final String USE_BRANCH = "useBranch";
	private static final String PORTALS = Constants.ASSETS_FOLDER + "/" + Constants.PORTALS_FOLDER;

	public ProjectGitMergeBranchReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), BRANCH, USE_BRANCH };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	protected void run(User user, ProjectSpace branch, File main, String defaultBranch, Map<String, Object> result)
			throws IOException, GitAPIException {
		if (SecurityExternalConnectorsUtils.getGitHubProjectLink(branch.projectId()) != null) {
			throw new SemossPixelException("This app is linked to a GitHub repository, so its branches are merged on"
					+ " GitHub and not here.");
		}
		PersonIdent author = GitRemoteSync.author(user);
		String saved = "Saved before merging '" + branch.branch() + "'";
		File work = new File(branch.versionFolder());
		GitRemoteSync.commitWork(work, saved, author);
		branch.commitBack();
		branch.discardPublishChange();
		GitRemoteSync.commitWork(main, saved, author);

		result.put("into", defaultBranch);
		result.put("changed", false);
		// pages built from client source are made again by the next build
		boolean isBuilt = new File(main, Constants.ASSETS_FOLDER + "/client").isDirectory();
		GitBranchMerge.Prepared merge;
		try {
			merge = GitBranchMerge.prepare(main, branch.branch(), isBuilt ? PORTALS : null,
					Boolean.parseBoolean(this.keyValue.get(USE_BRANCH)), author);
		} catch (GitRemoteSync.ConflictException e) {
			result.put("success", false);
			result.put("conflicts", e.files());
			result.put("message", e.getMessage());
			return;
		}
		if (merge == null) {
			return;
		}
		String errors;
		try {
			branch.discardGenerated();
			GitBranchMerge.finish(main, merge);
		} finally {
			errors = ProjectGitTarget.reloadJava(branch.projectId());
		}
		result.put("changed", true);
		result.put("head", merge.commit());
		if (merge.tookGenerated()) {
			result.put("needsBuild", true);
		}
		if (errors != null) {
			result.put("compileErrors", errors);
		}
	}

	@Override
	protected String verb() {
		return "merge";
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Merge a branch of an app into its default branch. Its code is used at once, and its pages"
						+ " after the next publish. Nothing is merged when both changed the same lines")
				.key(ReactorKeysEnum.PROJECT, "The project id")
				.key(BRANCH, "The branch to merge into the default one")
				.key(USE_BRANCH, "true to take the branch's lines where both changed the same ones. The default is false");
	}
}
