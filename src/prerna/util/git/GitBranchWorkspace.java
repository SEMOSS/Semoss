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
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.lib.Repository;
import java.util.function.BiPredicate;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.apache.commons.io.FileUtils;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.MergeCommand.FastForwardMode;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.FetchResult;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.TrackingRefUpdate;

/**
 * A separate working folder for one branch of a repository, so a branch can be
 * edited while another stays checked out in the main folder. The folder is a
 * local clone; its commits are copied back to the main repository, which stays
 * the record of every branch.
 */
public final class GitBranchWorkspace {

	private static final String HEAD_OF_BRANCH = "ref: " + Constants.R_HEADS;

	private GitBranchWorkspace() {

	}

	/**
	 * Puts a modified file back to its committed text when the change passes the
	 * test.
	 */
	public static void restoreIfOnly(File folder, String path, BiPredicate<String, String> committedAndCurrent)
			throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(folder)) {
			if (!git.status().addPath(path).call().getModified().contains(path)) {
				return;
			}
			Repository repo = git.getRepository();
			try (TreeWalk walk = TreeWalk.forPath(repo, path, repo.parseCommit(repo.resolve(Constants.HEAD)).getTree())) {
				if (walk == null) {
					return;
				}
				String committed = new String(repo.open(walk.getObjectId(0)).getBytes(), StandardCharsets.UTF_8);
				String current = Files.readString(new File(folder, path).toPath());
				if (committedAndCurrent.test(committed, current)) {
					git.checkout().addPath(path).call();
				}
			}
		}
	}

	/** Puts a folder back to what was last committed, which may be nothing. */
	public static void discardFolder(File folder, String path) throws IOException, GitAPIException {
		FileUtils.deleteDirectory(new File(folder, path));
		try (Git git = GitRepoGuard.open(folder)) {
			git.checkout().setStartPoint(Constants.HEAD).addPath(path).call();
		}
	}

	/** Whether a workspace holds changes that were never committed. */
	public static boolean hasUncommittedChanges(File workspace) throws IOException, GitAPIException {
		if (!new File(workspace, Constants.DOT_GIT).exists()) {
			return false;
		}
		try (Git git = GitRepoGuard.open(workspace)) {
			return !git.status().call().isClean();
		}
	}

	/** The branch checked out in a folder. */
	public static String currentBranch(File folder) throws IOException {
		Path head = new File(folder, Constants.DOT_GIT + "/" + Constants.HEAD).toPath();
		if (Files.isRegularFile(head)) {
			String ref = Files.readString(head).trim();
			if (ref.startsWith(HEAD_OF_BRANCH)) {
				return ref.substring(HEAD_OF_BRANCH.length());
			}
		}
		try (Git git = GitRepoGuard.open(folder)) {
			return git.getRepository().getBranch();
		}
	}

	public static boolean hasBranch(File mainFolder, String branch) throws IOException {
		try (Git git = GitRepoGuard.open(mainFolder)) {
			return git.getRepository().exactRef(Constants.R_HEADS + branch) != null;
		}
	}

	/**
	 * Creates a branch without checking it out, so the main folder does not change.
	 */
	public static void createBranch(File mainFolder, String branch, String startPoint)
			throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(mainFolder)) {
			git.branchCreate().setName(branch).setStartPoint(startPoint).call();
		}
	}

	/**
	 * How many commits are on this branch and nowhere else, neither on another branch
	 * nor on the Git server as of the last fetch.
	 */
	public static int commitsOnlyOn(File mainFolder, String branch) throws IOException {
		String name = Constants.R_HEADS + branch;
		try (Git git = GitRepoGuard.open(mainFolder); RevWalk walk = new RevWalk(git.getRepository())) {
			Repository repo = git.getRepository();
			walk.markStart(walk.parseCommit(repo.exactRef(name).getObjectId()));
			for (Ref ref : repo.getRefDatabase().getRefsByPrefix(Constants.R_HEADS, Constants.R_REMOTES)) {
				if (!ref.getName().equals(name) && ref.getObjectId() != null) {
					walk.markUninteresting(walk.parseCommit(ref.getObjectId()));
				}
			}
			int count = 0;
			while (walk.next() != null) {
				count++;
			}
			return count;
		}
	}

	/**
	 * Deletes a branch of the main repository, but not the Git server's copy of it.
	 *
	 * @return the commit it was on, which a new branch can start from to get it back
	 */
	public static String deleteBranch(File mainFolder, String branch) throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(mainFolder)) {
			ObjectId tip = git.getRepository().resolve(Constants.R_HEADS + branch);
			git.branchDelete().setBranchNames(branch).setForce(true).call();
			return tip.name();
		}
	}

	/**
	 * Makes sure the workspace holds the branch, cloning it on first use and fast
	 * forwarding it when the main repository has moved ahead.
	 */
	public static synchronized void ensure(File mainFolder, File workspace, String branch)
			throws IOException, GitAPIException {
		ObjectId tip;
		try (Git main = GitRepoGuard.open(mainFolder)) {
			tip = main.getRepository().resolve(Constants.R_HEADS + branch);
			if (tip == null) {
				throw new IllegalArgumentException("Branch '" + branch + "' does not exist");
			}
			GitRepoUtils.assertNoSymlinks(main.getRepository(), tip, branch);
		}
		if (!new File(workspace, Constants.DOT_GIT).exists()) {
			try (Git ignored = Git.cloneRepository().setURI(mainFolder.toURI().toString()).setDirectory(workspace)
					.setBranch(Constants.R_HEADS + branch).call()) {
				return;
			}
		}
		try (Git git = GitRepoGuard.open(workspace)) {
			if (tip.equals(git.getRepository().resolve(Constants.HEAD))) {
				return;
			}
			// not the remote of the settings, which an editor can point at another folder
			String address = mainFolder.toURI().toString();
			git.fetch().setRemote(address)
					.setRefSpecs(new RefSpec("+" + Constants.R_HEADS + "*:" + Constants.R_REMOTES
							+ Constants.DEFAULT_REMOTE_NAME + "/*"))
					.setTransportConfigCallback(GitRepoGuard.requireAddress(address)).call();
			ObjectId fetched = git.getRepository().resolve(tip.name() + "^{commit}");
			if (fetched != null) {
				git.merge().include(fetched).setFastForward(FastForwardMode.FF_ONLY).call();
			}
		}
	}

	/**
	 * Copies the workspace's commits to the same branch of the main repository. The
	 * checked out branch of the main folder is never written this way.
	 */
	public static synchronized void publishBack(File mainFolder, File workspace, String branch)
			throws IOException, GitAPIException {
		try (Git main = GitRepoGuard.open(mainFolder)) {
			if (branch.equals(main.getRepository().getBranch())) {
				throw new IllegalStateException("Branch '" + branch + "' is checked out in the main folder");
			}
			// refuses a folder whose repository points outside of it
			GitRepoGuard.open(workspace).close();
			String ref = Constants.R_HEADS + branch;
			String address = workspace.toURI().toString();
			FetchResult result = main.fetch().setRemote(address).setRefSpecs(List.of(new RefSpec(ref + ":" + ref)))
					.setTransportConfigCallback(GitRepoGuard.requireAddress(address)).call();
			for (TrackingRefUpdate update : result.getTrackingRefUpdates()) {
				switch (update.getResult()) {
				case NEW, FAST_FORWARD, NO_CHANGE -> {
				}
				default -> throw new IllegalStateException(
						"Could not save the commits of branch '" + branch + "': " + update.getResult());
				}
			}
		}
	}
}
