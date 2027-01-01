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
package prerna.util.git;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.errors.GitAPIException;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectPortalsHelper;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * A project file space, written {@code <projectId>} or
 * {@code <projectId>::<branch>}. The branch checked out in the project's version
 * folder is its default branch and is served as before. Every other branch has
 * its own folder next to app_root, because everything under app_root is open to
 * viewers.
 */
public record ProjectSpace(String projectId, String branch) {

	private static final Logger classLogger = LogManager.getLogger(ProjectSpace.class);
	private static final String SEPARATOR = "::";
	/** Holds the branch folders, next to app_root. */
	public static final String BRANCHES_FOLDER = "branches";

	public static ProjectSpace parse(String space) {
		int at = space == null ? -1 : space.indexOf(SEPARATOR);
		if (at < 0) {
			return new ProjectSpace(space, null);
		}
		String branch = space.substring(at + SEPARATOR.length()).trim();
		if (!GitBranchUtils.isValidBranchName(branch)) {
			throw new IllegalArgumentException("'" + branch + "' is not a valid branch name");
		}
		return new ProjectSpace(space.substring(0, at), branch);
	}

	/** The space as it is written: the project id, with the branch when it has one. */
	public String id() {
		return this.branch == null ? this.projectId : this.projectId + SEPARATOR + this.branch;
	}

	public static String projectId(String space) {
		return parse(space).projectId();
	}

	/** The folder that stands in for app_root, which holds the version folder. */
	public String appRoot() {
		IProject project = Utility.getProject(this.projectId);
		if (project == null) {
			throw new IllegalArgumentException(
					"Project " + this.projectId + " does not exist or cannot be loaded");
		}
		String name = project.getProjectName();
		String appRoot = AssetUtility.getProjectAppRootFolder(name, this.projectId);
		if (this.branch == null) {
			return appRoot;
		}
		File main = new File(AssetUtility.getProjectVersionFolder(name, this.projectId));
		try {
			if (this.branch.equals(GitBranchWorkspace.currentBranch(main))) {
				return appRoot;
			}
			File root = branchFolder(appRoot);
			GitBranchWorkspace.ensure(main, new File(root, Constants.VERSION_FOLDER), this.branch);
			return root.getPath().replace("\\", "/");
		} catch (IOException | GitAPIException e) {
			throw new IllegalStateException("Could not open branch '" + this.branch + "'", e);
		}
	}

	public String versionFolder() {
		if (this.branch == null) {
			IProject project = Utility.getProject(this.projectId);
			return EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT, this.projectId,
					project.getEngineName());
		}
		return appRoot() + "/" + Constants.VERSION_FOLDER;
	}

	public String assetsFolder() {
		return versionFolder() + "/" + Constants.ASSETS_FOLDER;
	}

	/** Whether this is what viewers get: no branch given, or the default one. */
	public boolean isDefault() {
		if (this.branch == null) {
			return true;
		}
		IProject project = Utility.getProject(this.projectId);
		try {
			return this.branch.equals(GitBranchWorkspace.currentBranch(
					new File(AssetUtility.getProjectVersionFolder(project.getProjectName(), this.projectId))));
		} catch (IOException e) {
			throw new IllegalStateException("Could not read the default branch", e);
		}
	}

	/**
	 * The project id to publish. The user's access must be checked on it.
	 *
	 * @throws IllegalArgumentException when the space is a branch viewers do not get
	 */
	public static String publishableProjectId(User user, String space) {
		ProjectSpace parsed = parse(space);
		if (parsed.branch != null && SecurityProjectUtils.userCanEditProject(user, parsed.projectId)
				&& !parsed.isDefault()) {
			throw new IllegalArgumentException("Branch '" + parsed.branch
					+ "' is not the default branch, so it cannot be published. Its files are saved."
					+ " An author can make it the default branch, then publish.");
		}
		return parsed.projectId;
	}

	/** After a commit in a branch folder, records it in the main repository. */
	public void commitBack() {
		if (this.branch == null) {
			return;
		}
		IProject project = Utility.getProject(this.projectId);
		File main = new File(AssetUtility.getProjectVersionFolder(project.getProjectName(), this.projectId));
		try {
			if (this.branch.equals(GitBranchWorkspace.currentBranch(main))) {
				return;
			}
			GitBranchWorkspace.publishBack(main, new File(versionFolder()), this.branch);
		} catch (IOException | GitAPIException e) {
			throw new IllegalStateException("Could not save the commits of branch '" + this.branch + "'", e);
		}
	}

	/**
	 * Gets the project's folders ready for this branch to move into the main one.
	 */
	public void prepareToBecomeDefault() {
		try {
			if (GitBranchWorkspace.hasUncommittedChanges(workspace())) {
				throw new IllegalArgumentException(
						"Branch '" + this.branch + "' has uncommitted changes. Commit or discard them first.");
			}
			discardGenerated();
		} catch (IOException | GitAPIException e) {
			throw new IllegalStateException("Could not prepare branch '" + this.branch + "'", e);
		}
	}

	/** The folder of the default branch, whose repository holds every branch. */
	public File mainFolder() {
		IProject project = Utility.getProject(this.projectId);
		return new File(AssetUtility.getProjectVersionFolder(project.getProjectName(), this.projectId));
	}

	/** Where this branch is worked on when it is not the default one. It may not exist yet. */
	public File workspace() {
		IProject project = Utility.getProject(this.projectId);
		return new File(branchFolder(AssetUtility.getProjectAppRootFolder(project.getProjectName(), this.projectId)),
				Constants.VERSION_FOLDER);
	}

	/**
	 * Puts back what publishing and compiling changed in the main folder, which would
	 * block new files from coming in when it was committed. The Java has to be
	 * compiled again after this.
	 */
	public void discardGenerated() throws IOException, GitAPIException {
		discardPublishChange();
		File assets = new File(mainFolder(), Constants.ASSETS_FOLDER);
		if (new File(assets, "java").isDirectory() && new File(assets, "classes/compileerror.out").exists()) {
			GitBranchWorkspace.discardFolder(mainFolder(), Constants.ASSETS_FOLDER + "/classes");
		}
	}

	/** Publishing writes into the page it publishes, which is no change to commit. */
	public void discardPublishChange() throws IOException, GitAPIException {
		GitBranchWorkspace.restoreIfOnly(mainFolder(), "assets/portals/index.html",
				ProjectPortalsHelper::differsOnlyByPublish);
	}

	/** Removes the branch folder with everything in it that was not committed. */
	public void deleteWorkspace() throws IOException {
		FileUtils.deleteDirectory(workspace().getParentFile());
	}

	/** Removes the branch folder, when its branch moved into the main folder. */
	public void removeWorkspace() {
		try {
			deleteWorkspace();
		} catch (IOException e) {
			classLogger.warn("Could not remove the folder of branch '{}'", this.branch, e);
		}
	}

	private File branchFolder(String appRoot) {
		return new File(new File(new File(appRoot).getParentFile(), BRANCHES_FOLDER), folderName(this.branch));
	}

	/**
	 * Gives the user's sandbox the folder of this branch, when it is one. The user's
	 * edit permission is checked again there.
	 */
	public void giveToSandbox(User user) {
		if (this.branch != null && user != null
				&& Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
			user.getSandbox().grantFolder(versionFolder());
		}
	}

	/** A folder name that is safe on disk and differs for every branch name. */
	static String folderName(String branch) {
		try {
			byte[] digest = MessageDigest.getInstance("SHA-256").digest(branch.getBytes(StandardCharsets.UTF_8));
			return branch.replaceAll("[^A-Za-z0-9_-]", "_") + "-" + HexFormat.of().formatHex(digest, 0, 4);
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}
}
