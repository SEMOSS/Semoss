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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.Callable;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;

import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.reactor.project.git.ProjectGitTarget;
import prerna.util.Constants;
import prerna.util.FileSystemUtil;
import prerna.util.ProjectSyncUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.GitRemoteSync;
import prerna.util.git.GitRemoteSync.Remote;
import prerna.util.git.GitRemoteSync.Result;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.ProjectSpace;

/**
 * Syncs a project's local git working folder from the GitHub repository it is
 * linked to, authenticating as the configured GitHub App installation.
 * <p>
 * This is the shared orchestration used both by interactive reactors and by the
 * inbound push-webhook handler: it resolves the project's
 * {@code GITHUB_PROJECT_LINK}, mints a short-lived installation access token,
 * and applies the remote state to the project's version folder.
 */
public class GitHubProjectSync {

	private static final Logger classLogger = LogManager.getLogger(GitHubProjectSync.class);

	private static final String STAGING_DIR_PREFIX = "semoss-github-sync-";
	private static final String ADMIN_FOLDER = ".admin";
	private static final String GITHUB_TOKEN_USERNAME = "x-access-token";

	/**
	 * The repository an app is linked to.
	 *
	 * @param name          the repository's full name
	 * @param trackedBranch the branch the server's updates come in on, or null
	 * @param subdir        the folder of a shared repository the app is read from,
	 *                      or null
	 * @param signIn        gets the address and credentials when they are needed
	 */
	record Link(String name, String trackedBranch, String subdir, Callable<Remote> signIn) {
	}

	private GitHubProjectSync() {

	}

	/**
	 * Makes the branch a project tracks what GitHub has. The project's default branch
	 * stays the one its author chose, and work GitHub does not have is kept on a
	 * branch of its own (see {@link GitRemoteSync#mirror}).
	 *
	 * @param projectId    the project to update
	 * @param pushedBranch the branch that was pushed (from the webhook), or
	 *                     {@code null} to update the tracked branch anyway
	 * @return the commit the tracked branch is on, or {@code null} when another
	 *         branch was pushed and nothing was done
	 * @throws Exception if the link is missing, a token cannot be minted, or the git
	 *                   operation fails
	 */
	public static String syncProjectFromGitHub(String projectId, String pushedBranch) throws Exception {
		// serialize syncs per project: GitHub can deliver overlapping or duplicate push
		// webhooks, and concurrent syncs would race on the project's assets folder and
		// local git repo. Reuse the shared project lock so we also serialize against
		// other project sync operations (cloud push/pull, asset edits).
		ReentrantLock projectLock = ProjectSyncUtility.getProjectLock(projectId);
		projectLock.lock();
		try {
			return doSyncProjectFromGitHub(projectId, pushedBranch);
		} finally {
			projectLock.unlock();
		}
	}

	private static String doSyncProjectFromGitHub(String projectId, String pushedBranch) throws Exception {
		Link link = findLink(projectId);
		if (link == null) {
			throw new IllegalArgumentException("Project " + projectId + " is not linked to a GitHub repository");
		}
		ProjectSpace main = new ProjectSpace(projectId, null);
		// links saved before branches were tracked follow the default branch
		String branch = link.trackedBranch() != null ? link.trackedBranch()
				: GitBranchWorkspace.currentBranch(main.mainFolder());
		if (pushedBranch != null && !pushedBranch.isEmpty() && !pushedBranch.equals(branch)) {
			classLogger.info("Push to branch {} does not match project {} tracked branch {}; skipping sync",
					pushedBranch, projectId, branch);
			return null;
		}
		return link.subdir() == null ? syncBranch(projectId, link, branch) : syncSubdir(projectId, link, branch);
	}

	static Link findLink(String projectId) {
		Map<String, Object> link = SecurityExternalConnectorsUtils.getGitHubProjectLink(projectId);
		if (link == null) {
			return null;
		}
		String repo = (String) link.get("repoFullName");
		if (!(link.get("installationId") instanceof Number installation) || ValueUtils.isBlank(repo)) {
			throw new IllegalArgumentException(
					"GitHub link for project " + projectId + " is missing installation or repository details");
		}
		return new Link(repo, ValueUtils.trimToNull((String) link.get("branch")),
				ValueUtils.trimToNull((String) link.get("subdir")),
				() -> new Remote("https://github.com/" + repo + ".git",
						new UsernamePasswordCredentialsProvider(GITHUB_TOKEN_USERNAME,
								GitHubAppClient.getInstallationToken(String.valueOf(installation.longValue())))));
	}

	/** Makes the tracked branch what the server has, see {@link GitRemoteSync#mirror}. */
	private static String syncBranch(String projectId, Link link, String branch) throws Exception {
		ProjectSpace target = new ProjectSpace(projectId, branch);
		File main = target.mainFolder();
		if (branch.equals(GitBranchWorkspace.currentBranch(main))) {
			target.discardPublishChange();
		}
		File workspace = target.workspace();
		Result result = GitRemoteSync.mirror(main, workspace.exists() ? workspace : null, link.signIn().call(), branch,
				GitRemoteSync.author(null));
		if (result.changed() && branch.equals(GitBranchWorkspace.currentBranch(main))) {
			ProjectGitTarget.reloadJava(projectId);
		}
		ClusterUtil.pushProject(projectId);
		classLogger.info("Synced project {} from repo {} branch {} to {}, saved branch {}", projectId, link.name(),
				branch, result.head(), result.savedBranch());
		return result.head();
	}

	/**
	 * Copies a folder of a shared repository into the app's assets and commits it,
	 * naming the commit it came from.
	 */
	private static String syncSubdir(String projectId, Link link, String branch) throws Exception {
		Remote remote = link.signIn().call();
		ProjectSpace space = subdirTarget(projectId, branch);
		File folder = new File(space.versionFolder());
		boolean live = space.isDefault();
		if (live) {
			space.discardPublishChange();
		}
		GitRemoteSync.commitWork(folder, "Saved before an update from the Git server", GitRemoteSync.author(null));
		String newHead;
		File stagingDir = Files.createTempDirectory(STAGING_DIR_PREFIX).toFile();
		try {
			newHead = GitRepoUtils.cloneToDir(stagingDir, remote.url(), branch, remote.credentials());
			File source = Utility.fileInFolder(stagingDir.getPath(), link.subdir());
			if (!source.isDirectory()) {
				throw new IllegalArgumentException(
						"Subdirectory '" + link.subdir() + "' not found in repo " + link.name());
			}
			swapAssets(source, stagingDir, new File(folder, Constants.ASSETS_FOLDER));
			GitRemoteSync.commitWork(folder,
					"sync: " + link.name() + "/" + branch + "/" + link.subdir() + " @ " + newHead,
					GitRemoteSync.author(null));
			space.commitBack();
		} catch (IOException e) {
			throw new IOException("Subdir sync failed for project " + projectId + ": " + e.getMessage(), e);
		} finally {
			FileUtils.deleteDirectory(stagingDir);
		}
		if (live) {
			ProjectGitTarget.reloadJava(projectId);
		}
		ClusterUtil.pushProject(projectId);
		classLogger.info("Synced project {} subdir '{}' to {} from repo {} branch {}", projectId, link.subdir(),
				newHead, link.name(), branch);
		return newHead;
	}

	/** The tracked branch when the app has it, otherwise the default one. */
	private static ProjectSpace subdirTarget(String projectId, String branch) throws IOException {
		ProjectSpace main = new ProjectSpace(projectId, null);
		return GitBranchWorkspace.hasBranch(main.mainFolder(), branch) ? new ProjectSpace(projectId, branch) : main;
	}

	/**
	 * Builds the new assets next to the old ones, then swaps them, so a failure
	 * never leaves the app empty. The app's own settings stay. A link in the
	 * repository can lead to any file of the server, so only what is in the clone
	 * itself is copied.
	 */
	private static void swapAssets(File source, File clone, File assets) throws IOException {
		File staged = new File(assets.getParentFile(), assets.getName() + ".sync-tmp");
		File backup = new File(assets.getParentFile(), assets.getName() + ".sync-bak");
		// left over from an interrupted sync
		FileUtils.deleteDirectory(staged);
		FileUtils.deleteDirectory(backup);
		FileSystemUtil.copyDirectory(source, staged, clone.getPath());
		File settings = new File(assets, ADMIN_FOLDER);
		if (settings.isDirectory()) {
			FileUtils.deleteDirectory(new File(staged, ADMIN_FOLDER));
			FileUtils.copyDirectory(settings, new File(staged, ADMIN_FOLDER));
		}
		boolean hadExisting = assets.exists();
		if (hadExisting) {
			FileUtils.moveDirectory(assets, backup);
		}
		try {
			FileUtils.moveDirectory(staged, assets);
		} catch (IOException e) {
			if (hadExisting && !assets.exists()) {
				FileUtils.moveDirectory(backup, assets);
			}
			throw e;
		}
		FileUtils.deleteDirectory(backup);
	}
}
