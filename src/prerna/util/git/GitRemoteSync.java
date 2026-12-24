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
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.eclipse.jgit.api.AddCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.api.ResetCommand.ResetType;
import org.eclipse.jgit.api.RmCommand;
import org.eclipse.jgit.api.Status;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.api.errors.TransportException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.revwalk.RevWalkUtils;
import org.eclipse.jgit.revwalk.filter.RevFilter;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.PushResult;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.RemoteRefUpdate;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.treewalk.filter.PathFilter;

/**
 * Sends an app's branches to a Git server and brings them back. The main
 * repository talks to the server and holds every branch. A branch that is not
 * checked out there is worked on in its own folder, see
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

	/** Commits on one side only, or null for a branch the server does not have. */
	public record Distance(int ahead, int behind) {
	}

	/** The two sides changed the same files. Nothing was changed. */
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

	/** Signs in and reads the list of branches, to find out whether that works. */
	public static void test(File main, Remote remote) throws IOException, GitAPIException {
		try (Git git = Git.open(main)) {
			StoredConfig config = git.getRepository().getConfig();
			followRedirects(config, remote);
			config.save();
			git.lsRemote().setRemote(remote.url()).setHeads(true).setCredentialsProvider(remote.credentials())
					.setTimeout(TIMEOUT_SECONDS).call();
		} catch (TransportException e) {
			throw unreachable(e);
		}
	}

	/** Reads the server's branches. The app's own branches do not change. */
	public static void fetch(File main, Remote remote) throws IOException, GitAPIException {
		try (Git git = Git.open(main)) {
			pointAt(git, remote);
			git.fetch().setRemote(Constants.DEFAULT_REMOTE_NAME).setRemoveDeletedRefs(true)
					.setCredentialsProvider(remote.credentials()).setTimeout(TIMEOUT_SECONDS).call();
		} catch (TransportException e) {
			throw unreachable(e);
		}
	}

	/**
	 * Commits what was saved but not committed, and sends the branch to the server.
	 *
	 * @param work the folder the branch is checked out in, which may be the main one
	 */
	public static Result push(File main, File work, Remote remote, String branch, String message, PersonIdent author)
			throws IOException, GitAPIException {
		commitWork(work, message, author);
		if (!work.equals(main)) {
			GitBranchWorkspace.publishBack(main, work, branch);
		}
		try (Git git = Git.open(main)) {
			ObjectId tip = git.getRepository().resolve(Constants.R_HEADS + branch);
			if (tip == null) {
				throw new IllegalArgumentException("Branch '" + branch + "' has no commits to push");
			}
			assertNoSettings(git.getRepository(), tip, branch);
			pointAt(git, remote);
			ObjectId before = git.getRepository().resolve(REMOTE_REFS + branch);
			String ref = Constants.R_HEADS + branch;
			for (PushResult result : git.push().setRemote(Constants.DEFAULT_REMOTE_NAME)
					.setRefSpecs(new RefSpec(ref + ":" + ref)).setCredentialsProvider(remote.credentials())
					.setTimeout(TIMEOUT_SECONDS).call()) {
				for (RemoteRefUpdate update : result.getRemoteUpdates()) {
					assertAccepted(update, branch, result.getMessages());
				}
			}
			StoredConfig config = git.getRepository().getConfig();
			config.setString("branch", branch, "remote", Constants.DEFAULT_REMOTE_NAME);
			config.setString("branch", branch, "merge", ref);
			config.save();
			return new Result(tip.name(), !tip.equals(before), null);
		} catch (TransportException e) {
			throw unreachable(e);
		}
	}

	/**
	 * Combines the server's commits, as of the last {@link #fetch}, with the ones made
	 * here. Nothing changes when the two cannot be combined.
	 *
	 * @param work the folder the branch is checked out in, which may be the main one
	 */
	public static Result merge(File main, File work, String branch, PersonIdent author)
			throws IOException, GitAPIException {
		ObjectId incoming = incoming(main, branch);
		if (incoming == null) {
			throw new IllegalArgumentException("Branch '" + branch + "' is not on the Git server yet. Push it first.");
		}
		Result result;
		try (Git git = Git.open(work)) {
			Repository repo = git.getRepository();
			if (!work.equals(main)) {
				git.fetch().setRemote(main.toURI().toString())
						.setRefSpecs(new RefSpec("+" + REMOTE_REFS + branch + ":refs/remotes/server/" + branch)).call();
			}
			ObjectId head = repo.resolve(Constants.HEAD);
			if (contains(repo, head, incoming)) {
				return new Result(head.name(), false, null);
			}
			Set<String> changed = git.status().call().getUncommittedChanges();
			if (!changed.isEmpty()) {
				throw new IllegalArgumentException("Branch '" + branch + "' has changes that are not committed: "
						+ String.join(", ", new TreeSet<>(changed)) + ". Commit or discard them, then pull again.");
			}
			MergeResult merge = git.merge().include(incoming).setCommit(false).call();
			switch (merge.getMergeStatus()) {
			case FAST_FORWARD, FAST_FORWARD_SQUASHED, ALREADY_UP_TO_DATE, MERGED -> {
			}
			case MERGED_NOT_COMMITTED -> git.commit().setMessage("Merge '" + branch + "' from the Git server")
					.setAuthor(author).setCommitter(author).setSign(false).call();
			case CONFLICTING -> {
				Set<String> files = new TreeSet<>(merge.getConflicts().keySet());
				git.reset().setMode(ResetType.HARD).call();
				throw new ConflictException(List.copyOf(files), "The Git server and this app both changed: "
						+ String.join(", ", files) + ". Nothing was pulled. Create a branch from '" + branch
						+ "', push it, and combine the two on the Git server. Or pull the server's version, which"
						+ " keeps yours on a branch of its own.");
			}
			default -> throw new IllegalStateException("Could not pull '" + branch + "': " + merge.getMergeStatus()
					+ (merge.getFailingPaths() == null ? "" : " in " + merge.getFailingPaths().keySet()));
			}
			result = new Result(repo.resolve(Constants.HEAD).name(), true, null);
		}
		if (!work.equals(main)) {
			GitBranchWorkspace.publishBack(main, work, branch);
		}
		return result;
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
		try (Git git = Git.open(main)) {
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
	 * Adds a branch that is only on the server, as of the last {@link #fetch}. It is
	 * not checked out.
	 *
	 * @return whether it was added
	 */
	public static boolean addFromServer(File main, String branch) throws IOException, GitAPIException {
		ObjectId incoming = incoming(main, branch);
		try (Git git = Git.open(main)) {
			if (incoming == null || git.getRepository().resolve(Constants.R_HEADS + branch) != null) {
				return false;
			}
		}
		GitBranchWorkspace.createBranch(main, branch, incoming.name());
		return true;
	}

	/** How far a branch and the server's copy are apart, as of the last fetch. */
	public static Distance distance(File main, String branch) throws IOException {
		try (Git git = Git.open(main); RevWalk walk = new RevWalk(git.getRepository())) {
			ObjectId here = git.getRepository().resolve(Constants.R_HEADS + branch);
			ObjectId there = git.getRepository().resolve(REMOTE_REFS + branch);
			if (here == null || there == null) {
				return null;
			}
			RevCommit local = walk.parseCommit(here);
			RevCommit server = walk.parseCommit(there);
			walk.setRevFilter(RevFilter.MERGE_BASE);
			walk.markStart(local);
			walk.markStart(server);
			RevCommit base = walk.next();
			walk.reset();
			walk.setRevFilter(RevFilter.ALL);
			return new Distance(RevWalkUtils.count(walk, local, base), RevWalkUtils.count(walk, server, base));
		}
	}

	/**
	 * Commits saved files, leaving out the app's settings and its compiled classes.
	 */
	public static void commitWork(File folder, String message, PersonIdent author) throws IOException, GitAPIException {
		try (Git git = Git.open(folder)) {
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
		try (Git git = Git.open(folder)) {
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
		followRedirects(config, remote);
		// never materialize a symbolic link from the server as a real link on disk
		config.setBoolean("core", null, "symlinks", false);
		config.save();
	}

	/**
	 * A redirect could lead to a server no admin allowed. GitHub redirects a renamed
	 * repository.
	 */
	private static void followRedirects(StoredConfig config, Remote remote) {
		config.setString("http", null, "followRedirects",
				remote.url().startsWith("https://github.com/") ? "initial" : "false");
	}

	private static ObjectId incoming(File main, String branch) throws IOException {
		try (Git git = Git.open(main)) {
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
		try (Git git = Git.open(workspace)) {
			git.fetch().setRemote(main.toURI().toString()).setRefSpecs(new RefSpec("+" + ref + ":refs/remotes/server/"
					+ ref.substring(Constants.R_HEADS.length()))).call();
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

	/**
	 * Refuses to send the app's own settings to a server other people can read.
	 * Checks every commit the server does not have, because a file that was removed
	 * again is still in the history.
	 */
	private static void assertNoSettings(Repository repo, ObjectId tip, String branch) throws IOException {
		try (RevWalk walk = new RevWalk(repo)) {
			walk.markStart(walk.parseCommit(tip));
			for (Ref ref : repo.getRefDatabase().getRefsByPrefix(REMOTE_REFS)) {
				walk.markUninteresting(walk.parseCommit(ref.getObjectId()));
			}
			Set<ObjectId> checked = new HashSet<>();
			for (RevCommit commit : walk) {
				try (TreeWalk tree = new TreeWalk(repo)) {
					tree.addTree(commit.getTree());
					tree.setFilter(PathFilter.create(ADMIN_FOLDER));
					tree.setRecursive(true);
					while (tree.next()) {
						ObjectId file = tree.getObjectId(0);
						if (checked.add(file) && hasSettings(new String(repo.open(file).getBytes(), StandardCharsets.UTF_8))) {
							throw new IllegalStateException("Branch '" + branch + "' has " + tree.getPathString()
									+ " in commit " + commit.name().substring(0, 7)
									+ ", which can hold sign in secrets, so it was not pushed. Start a branch from an"
									+ " earlier commit and leave that file out.");
						}
					}
				}
			}
		}
	}

	/** Every app starts with a settings file in which all lines are comments. */
	private static boolean hasSettings(String text) {
		return text.lines().map(String::trim).anyMatch(line -> !line.isEmpty() && !line.startsWith("#"));
	}

	/**
	 * @param messages what the server printed, which says why for a protected branch
	 */
	private static void assertAccepted(RemoteRefUpdate update, String branch, String messages) {
		switch (update.getStatus()) {
		case OK, UP_TO_DATE -> {
		}
		case REJECTED_NONFASTFORWARD, REJECTED_REMOTE_CHANGED -> throw new IllegalStateException(
				"The Git server has newer commits on '" + branch + "'. Pull them first, then push again.");
		default -> {
			String reason = messages != null && !messages.isBlank() ? messages.strip()
					: String.valueOf(update.getMessage() == null ? update.getStatus() : update.getMessage());
			throw new IllegalStateException("The Git server did not accept '" + branch + "': " + reason);
		}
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
