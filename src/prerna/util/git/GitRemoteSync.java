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
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.eclipse.jgit.api.AddCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.ResetCommand.ResetType;
import org.eclipse.jgit.api.RmCommand;
import org.eclipse.jgit.api.Status;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.api.errors.TransportException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.RefSpec;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.util.ValueUtils;

/**
 * Brings a Git server's branches into an app, and commits the files saved in it.
 * The main repository talks to the server and holds every branch. A branch that
 * is not checked out there is worked on in its own folder, see
 * {@link GitBranchWorkspace}.
 *
 * <p>
 * No method here changes which branch is checked out in the main folder, except
 * the first {@link #mirror} of a branch the app does not have yet.
 */
public final class GitRemoteSync {

	/** Where a server is and how to sign in. The credentials are never saved. */
	public record Remote(String url, CredentialsProvider credentials) {
	}

	/**
	 * @param head        the commit the branch is on now
	 * @param changed     whether the branch moved
	 * @param savedBranch the branch that keeps work the server did not have, or null
	 */
	public record Result(String head, boolean changed, String savedBranch) {
	}

	/** Two branches changed the same files. Nothing was changed. */
	public static final class ConflictException extends IllegalStateException {

		private static final long serialVersionUID = 1L;
		private final List<String> files;

		ConflictException(List<String> files, String message) {
			super(message);
			this.files = files;
		}

		public List<String> files() {
			return this.files;
		}
	}

	private static final String REMOTE_REFS = Constants.R_REMOTES + Constants.DEFAULT_REMOTE_NAME + "/";
	/** Settings SEMOSS keeps with the app, which can hold sign in secrets. */
	private static final String ADMIN_FOLDER = "assets/.admin";
	private static final String CLASSES_FOLDER = "assets/classes";
	private static final int TIMEOUT_SECONDS = 60;
	private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

	private GitRemoteSync() {

	}

	/** The person who made the change, not the account that sends it. */
	public static PersonIdent author(User user) {
		AccessToken token = user == null ? null : user.getAccessToken(user.getPrimaryLogin());
		String name = token == null ? null : token.getResolvedUsername();
		String email = token == null ? null : token.getEmail();
		return new PersonIdent(ValueUtils.isBlank(name) ? "SEMOSS" : name,
				ValueUtils.isBlank(email) ? "semoss@semoss.org" : email);
	}

	/** Reads the server's branches. The app's own branches do not change. */
	public static void fetch(File main, Remote remote) throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(main)) {
			pointAt(git, remote);
			git.fetch().setRemote(Constants.DEFAULT_REMOTE_NAME).setRemoveDeletedRefs(true)
					.setCredentialsProvider(remote.credentials()).setTimeout(TIMEOUT_SECONDS)
					.setTransportConfigCallback(transport -> {
						GitRepoGuard.requireNetworkAddress(transport);
						GitRepoGuard.requireAddress(remote.url()).configure(transport);
					}).call();
		} catch (TransportException e) {
			throw unreachable(e);
		}
	}

	/**
	 * Makes a branch what the server has. Work the server does not have is kept on a
	 * branch of its own, so nothing is lost. A branch that is only ahead of the
	 * server stays as it is.
	 *
	 * <p>
	 * A branch the app does not have yet becomes the one checked out in the main
	 * folder, which is how an app starts from a repository. After that an author
	 * chooses the default branch and this never changes it.
	 *
	 * @param workspace the branch's own folder when it has one, or null
	 */
	public static Result mirror(File main, File workspace, Remote remote, String branch, PersonIdent author)
			throws IOException, GitAPIException {
		fetch(main, remote);
		ObjectId incoming = incoming(main, branch);
		if (incoming == null) {
			throw new IOException("Branch '" + branch + "' is not on the Git server");
		}
		String ref = Constants.R_HEADS + branch;
		try (Git git = GitRepoGuard.open(main)) {
			Repository repo = git.getRepository();
			ObjectId tip = repo.resolve(ref);
			boolean checkedOut = branch.equals(repo.getBranch());
			if (tip != null && contains(repo, tip, incoming)) {
				return new Result(tip.name(), false, null);
			}
			String saved = null;
			if (checkedOut || tip == null) {
				commitWork(main, "Saved before an update from the Git server", author);
			} else if (workspace != null) {
				commitWork(workspace, "Saved before an update from the Git server", author);
				GitBranchWorkspace.publishBack(main, workspace, branch);
			}
			if (tip != null) {
				tip = repo.resolve(ref);
				if (!contains(repo, incoming, tip)) {
					saved = "unpushed/" + branch + "-" + LocalDateTime.now().format(STAMP);
					git.branchCreate().setName(saved).setStartPoint(tip.name()).call();
				}
			}
			if (checkedOut || tip == null) {
				removeUntracked(git);
				if (tip == null) {
					git.checkout().setCreateBranch(true).setName(branch).setStartPoint(incoming.name()).setForced(true)
							.call();
				}
				git.reset().setMode(ResetType.HARD).setRef(incoming.name()).call();
			} else {
				RefUpdate update = repo.updateRef(ref);
				update.setNewObjectId(incoming);
				update.setForceUpdate(true);
				update.setRefLogMessage("update from the Git server", false);
				update.forceUpdate();
				if (workspace != null) {
					resetWorkspace(main, workspace, ref, incoming);
				}
			}
			return new Result(incoming.name(), true, saved);
		}
	}

	/**
	 * Commits saved files, leaving out the app's settings and its compiled classes.
	 */
	public static void commitWork(File folder, String message, PersonIdent author) throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(folder)) {
			Status status = git.status().call();
			List<String> changed = new ArrayList<>(status.getUntracked());
			changed.addAll(status.getModified());
			changed = changed.stream().filter(GitRemoteSync::isWork).collect(Collectors.toList());
			List<String> missing = status.getMissing().stream().filter(GitRemoteSync::isWork)
					.collect(Collectors.toList());
			if (!changed.isEmpty()) {
				AddCommand add = git.add();
				changed.forEach(add::addFilepattern);
				add.call();
			}
			if (!missing.isEmpty()) {
				RmCommand remove = git.rm().setCached(true);
				missing.forEach(remove::addFilepattern);
				remove.call();
			}
			Status staged = git.status().call();
			if (staged.getAdded().isEmpty() && staged.getChanged().isEmpty() && staged.getRemoved().isEmpty()) {
				return;
			}
			git.commit().setMessage(message == null || message.isBlank() ? "Changes made in SEMOSS" : message)
					.setAuthor(author).setCommitter(author).setSign(false).call();
		}
	}

	/** What {@link #commitWork} would commit. */
	public static Set<String> uncommittedWork(File folder) throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(folder)) {
			Status status = git.status().call();
			Set<String> files = new TreeSet<>(status.getUncommittedChanges());
			files.addAll(status.getUntracked());
			files.removeIf(path -> !isWork(path));
			return files;
		}
	}

	private static boolean isWork(String path) {
		return !isIn(path, ADMIN_FOLDER) && !isIn(path, CLASSES_FOLDER) && !GitUtils.isIgnore(path);
	}

	private static boolean isIn(String path, String folder) {
		return path.equals(folder) || path.startsWith(folder + "/");
	}

	private static void pointAt(Git git, Remote remote) throws IOException {
		StoredConfig config = git.getRepository().getConfig();
		config.setString("remote", Constants.DEFAULT_REMOTE_NAME, "url", remote.url());
		config.setString("remote", Constants.DEFAULT_REMOTE_NAME, "fetch", "+refs/heads/*:" + REMOTE_REFS + "*");
		// never materialize a symbolic link from the server as a real link on disk
		config.setBoolean("core", null, "symlinks", false);
		config.save();
	}

	private static ObjectId incoming(File main, String branch) throws IOException {
		try (Git git = GitRepoGuard.open(main)) {
			ObjectId incoming = git.getRepository().resolve(REMOTE_REFS + branch);
			if (incoming != null) {
				GitRepoUtils.assertNoSymlinks(git.getRepository(), incoming, branch);
			}
			return incoming;
		}
	}

	/** Whether one commit already includes another. */
	private static boolean contains(Repository repo, ObjectId commit, ObjectId other) throws IOException {
		try (RevWalk walk = new RevWalk(repo)) {
			return walk.isMergedInto(walk.parseCommit(other), walk.parseCommit(commit));
		}
	}

	private static void resetWorkspace(File main, File workspace, String ref, ObjectId incoming)
			throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(workspace)) {
			String address = main.toURI().toString();
			git.fetch().setRemote(address)
					.setRefSpecs(new RefSpec(
							"+" + ref + ":refs/remotes/server/" + ref.substring(Constants.R_HEADS.length())))
					.setTransportConfigCallback(GitRepoGuard.requireAddress(address)).call();
			git.reset().setMode(ResetType.HARD).setRef(incoming.name()).call();
			removeUntracked(git);
		}
	}

	private static void removeUntracked(Git git) throws GitAPIException {
		Set<String> paths = git.clean().setCleanDirectories(true).setDryRun(true).call().stream()
				.filter(path -> !path.equals(Constants.DOT_GIT_IGNORE) && !isIn(path.replaceAll("/$", ""), ADMIN_FOLDER))
				.collect(Collectors.toSet());
		if (!paths.isEmpty()) {
			git.clean().setCleanDirectories(true).setPaths(paths).call();
		}
	}

	private static IllegalStateException unreachable(TransportException e) {
		String message = String.valueOf(e.getMessage());
		if (message.contains("not authorized") || message.contains("authentication") || message.contains("not permitted")) {
			return new IllegalStateException("The Git server did not accept the saved sign in for this app", e);
		}
		return new IllegalStateException("Could not reach the Git server: " + message, e);
	}
}
