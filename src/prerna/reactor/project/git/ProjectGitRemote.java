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
import java.util.concurrent.Callable;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.io.connector.github.GitHubAppClient;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.ProjectSyncUtility;
import prerna.util.ValueUtils;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.GitRemoteSync;
import prerna.util.git.GitRemoteSync.Distance;
import prerna.util.git.GitRemoteSync.Remote;
import prerna.util.git.GitRemoteSync.Result;
import prerna.util.git.ProjectSpace;

/**
 * The Git server repository an app is linked to.
 *
 * @param provider      the kind of server
 * @param name          the repository's name to show
 * @param url           the address to push to and pull from
 * @param trackedBranch the branch the server's updates come in on, or null
 * @param subdir        the folder of a shared repository the app is read from, or
 *                      null. Such an app cannot be pushed
 * @param signIn        gets the credentials when they are needed
 */
public record ProjectGitRemote(String projectId, String provider, String name, String url, String trackedBranch,
		String subdir, Callable<UsernamePasswordCredentialsProvider> signIn) {

	private static final Logger classLogger = LogManager.getLogger(ProjectGitRemote.class);
	private static final String GITHUB_TOKEN_USERNAME = "x-access-token";

	/** @return the app's linked repository, or null */
	public static ProjectGitRemote find(String projectId) {
		Map<String, Object> link = SecurityExternalConnectorsUtils.getGitHubProjectLink(projectId);
		if (link == null) {
			return ProjectGitConnection.find(projectId);
		}
		String repo = (String) link.get("repoFullName");
		if (!(link.get("installationId") instanceof Number installation) || ValueUtils.isBlank(repo)) {
			throw new SemossPixelException(
					"GitHub link for project " + projectId + " is missing installation or repository details.");
		}
		return new ProjectGitRemote(projectId, "GITHUB", repo, "https://github.com/" + repo + ".git",
				ValueUtils.trimToNull((String) link.get("branch")), ValueUtils.trimToNull((String) link.get("subdir")),
				() -> new UsernamePasswordCredentialsProvider(GITHUB_TOKEN_USERNAME,
						GitHubAppClient.getInstallationToken(String.valueOf(installation.longValue()))));
	}

	public static ProjectGitRemote require(String projectId) {
		ProjectGitRemote remote = find(projectId);
		if (remote == null) {
			throw new SemossPixelException("This app is not linked to a Git repository");
		}
		return remote;
	}

	/** Commits what was saved on the branch and sends it to the server. */
	public Map<String, Object> push(User user, ProjectSpace space, String message) {
		if (this.subdir != null) {
			throw new SemossPixelException("This app is read from the folder '" + this.subdir
					+ "' of a shared repository, so it cannot be pushed. Commit to that repository instead.");
		}
		return run(space, "push", (main, branch, result) -> {
			ProjectSpace target = new ProjectSpace(this.projectId, branch);
			boolean live = target.isDefault();
			if (live) {
				target.discardPublishChange();
			}
			File work = live ? main : new File(target.versionFolder());
			return GitRemoteSync.push(main, work, remote(), branch, message, author(user));
		});
	}

	/**
	 * Brings the server's commits into the branch. A branch that is only on the
	 * server is added to the app.
	 */
	public Map<String, Object> pull(User user, ProjectSpace space) {
		if (this.subdir != null) {
			throw new SemossPixelException("This app is read from the folder '" + this.subdir
					+ "' of a shared repository, so it only updates when that repository changes");
		}
		return run(space, "pull", (main, branch, result) -> {
			GitRemoteSync.fetch(main, remote());
			ProjectSpace target = new ProjectSpace(this.projectId, branch);
			boolean live = target.isDefault();
			if (!live && GitRemoteSync.addFromServer(main, branch)) {
				result.put("added", true);
			}
			Distance distance = GitRemoteSync.distance(main, branch);
			File work = live ? main : new File(target.versionFolder());
			if (!live || distance == null || distance.behind() == 0) {
				return merge(main, work, branch, user, result);
			}
			target.discardGenerated();
			try {
				return merge(main, work, branch, user, result);
			} finally {
				addCompileErrors(result);
			}
		});
	}

	/** Both sides changing the same files is an answer to choose from, not an error. */
	private static Result merge(File main, File work, String branch, User user, Map<String, Object> result)
			throws IOException, GitAPIException {
		try {
			return GitRemoteSync.merge(main, work, branch, author(user));
		} catch (GitRemoteSync.ConflictException e) {
			result.put("success", false);
			result.put("conflicts", e.files());
			result.put("message", e.getMessage());
			return new Result(null, false, null);
		}
	}

	/**
	 * Makes the tracked branch what the server has, see {@link GitRemoteSync#mirror}.
	 *
	 * @param user who asked for it, or null when the server did
	 */
	public Map<String, Object> mirror(User user, ProjectSpace space) {
		return run(space, "update", (main, name, result) -> {
			ProjectSpace target = new ProjectSpace(this.projectId, name);
			String before = GitBranchWorkspace.currentBranch(main);
			if (name.equals(before)) {
				target.discardPublishChange();
			}
			File workspace = target.workspace();
			Result mirrored = GitRemoteSync.mirror(main, workspace.exists() ? workspace : null, remote(), name,
					author(user));
			if (mirrored.changed() && name.equals(GitBranchWorkspace.currentBranch(main))) {
				addCompileErrors(result);
			}
			return mirrored;
		});
	}

	/** Reads the server, and says how far the branch and the server are apart. */
	public Map<String, Object> status(ProjectSpace space) {
		Map<String, Object> status = new LinkedHashMap<>();
		status.put("linked", true);
		status.put("provider", this.provider);
		status.put("name", this.name);
		status.put("url", this.url);
		status.put("trackedBranch", this.trackedBranch);
		status.put("subdir", this.subdir);
		if (this.subdir != null) {
			return status;
		}
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(this.projectId);
		lock.lock();
		try {
			File main = space.mainFolder();
			String branch = space.branch() == null ? GitBranchWorkspace.currentBranch(main) : space.branch();
			status.put("branch", branch);
			try {
				GitRemoteSync.fetch(main, remote());
			} catch (IOException | GitAPIException | RuntimeException e) {
				classLogger.warn("Could not read the Git server of project {}", this.projectId, e);
				status.put("error", e.getMessage());
			}
			Distance distance = GitRemoteSync.distance(main, branch);
			status.put("onServer", distance != null);
			status.put("ahead", distance == null ? 0 : distance.ahead());
			status.put("behind", distance == null ? 0 : distance.behind());
			return status;
		} catch (IOException e) {
			throw new SemossPixelException("Could not read the app's Git repository", e);
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Takes the server's version of a branch in place of combining the two. An app
	 * that does not have the branch gets it, and its default branch stays.
	 */
	public Map<String, Object> pullServerVersion(User user, ProjectSpace space) {
		try {
			if (this.subdir != null || space.branch() != null
					&& !GitBranchWorkspace.hasBranch(space.mainFolder(), space.branch())) {
				return pull(user, space);
			}
		} catch (IOException e) {
			throw new SemossPixelException("Could not read the app's Git repository", e);
		}
		return mirror(user, space);
	}

	private interface Work {
		Result run(File main, String branch, Map<String, Object> result) throws IOException, GitAPIException;
	}

	/** One at a time for an app, and shared with the other servers of a cluster. */
	private Map<String, Object> run(ProjectSpace space, String action, Work work) {
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(this.projectId);
		lock.lock();
		try {
			File main = space.mainFolder();
			String branch = space.branch() == null ? GitBranchWorkspace.currentBranch(main) : space.branch();
			Map<String, Object> result = new LinkedHashMap<>();
			result.put("project", this.projectId);
			result.put("repo", this.name);
			result.put("branch", branch);
			Result done = work.run(main, branch, result);
			result.putIfAbsent("success", true);
			result.put("head", done.head());
			result.put("changed", done.changed());
			if (done.savedBranch() != null) {
				result.put("savedBranch", done.savedBranch());
			}
			ClusterUtil.pushProject(this.projectId);
			return result;
		} catch (IllegalArgumentException | IllegalStateException e) {
			throw new SemossPixelException(e.getMessage(), e);
		} catch (IOException | GitAPIException e) {
			classLogger.error("Could not {} project {}", action, this.projectId, e);
			throw new SemossPixelException("Could not " + action + " the app: " + e.getMessage(), e);
		} finally {
			lock.unlock();
		}
	}

	private void addCompileErrors(Map<String, Object> result) {
		String errors = ProjectGitTarget.reloadJava(this.projectId);
		if (errors != null) {
			result.put("compileErrors", errors);
		}
	}

	public Remote remote() throws IOException {
		try {
			return new Remote(this.url, this.signIn.call());
		} catch (IOException | RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IOException("Could not sign in to the Git server: " + e.getMessage(), e);
		}
	}

	/** The person who made the change, not the account that sends it. */
	public static PersonIdent author(User user) {
		AccessToken token = user == null ? null : user.getAccessToken(user.getPrimaryLogin());
		String name = token == null ? null : token.getResolvedUsername();
		String email = token == null ? null : token.getEmail();
		return new PersonIdent(ValueUtils.isBlank(name) ? "SEMOSS" : name,
				ValueUtils.isBlank(email) ? "semoss@semoss.org" : email);
	}
}
