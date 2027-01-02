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
import java.nio.file.Files;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.commons.io.FileUtils;
import org.eclipse.jgit.api.CheckoutCommand.Stage;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.MergeCommand.FastForwardMode;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.api.errors.CheckoutConflictException;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.merge.ContentMergeStrategy;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.treewalk.TreeWalk;

/**
 * Merges a branch into the one checked out in the main folder. That folder is
 * live, so the two are combined in a copy first and the main folder only moves to
 * a finished commit. It never holds a half done merge.
 */
public final class GitBranchMerge {

	/**
	 * @param commit         the finished merge, which the main repository has but is
	 *                       not on yet
	 * @param tookGenerated  whether both sides had their own generated files, so the
	 *                       branch's were taken and they need to be made again
	 */
	public record Prepared(String commit, boolean tookGenerated) {
	}

	private GitBranchMerge() {

	}

	/**
	 * Combines the two in a copy. Nothing the app uses changes.
	 *
	 * @param generatedFolder a folder whose files are made from others, so a clash in
	 *                        it does not need an answer, or null
	 * @param useBranch       where both changed the same lines, take the branch's
	 * @return the merge, or null when the branch has nothing new
	 * @throws GitRemoteSync.ConflictException when both changed the same lines
	 */
	public static Prepared prepare(File main, String branch, String generatedFolder, boolean useBranch,
			PersonIdent author) throws IOException, GitAPIException {
		String target;
		try (Git git = GitRepoGuard.open(main); RevWalk walk = new RevWalk(git.getRepository())) {
			Repository repo = git.getRepository();
			ObjectId tip = repo.resolve(Constants.R_HEADS + branch);
			if (tip == null) {
				throw new IllegalArgumentException("Branch '" + branch + "' does not exist");
			}
			GitRepoUtils.assertNoSymlinks(repo, tip, branch);
			if (walk.isMergedInto(walk.parseCommit(tip), walk.parseCommit(repo.resolve(Constants.HEAD)))) {
				return null;
			}
			target = repo.getBranch();
		}
		File copy = Files.createTempDirectory("semoss-merge").toFile();
		try {
			Prepared prepared;
			try (Git git = Git.cloneRepository().setURI(main.toURI().toString()).setDirectory(copy)
					.setBranch(Constants.R_HEADS + target).call()) {
				prepared = merge(git, branch, target, generatedFolder, useBranch, author);
			}
			try (Git git = GitRepoGuard.open(main)) {
				String address = copy.toURI().toString();
				git.fetch().setRemote(address).setRefSpecs(new RefSpec(Constants.R_HEADS + target))
						.setTransportConfigCallback(GitRepoGuard.requireAddress(address)).call();
			}
			return prepared;
		} finally {
			FileUtils.deleteQuietly(copy);
		}
	}

	/** Moves the main folder to a merge from {@link #prepare}. */
	public static void finish(File main, Prepared merge) throws IOException, GitAPIException {
		try (Git git = GitRepoGuard.open(main)) {
			MergeResult result = git.merge().include(ObjectId.fromString(merge.commit()))
					.setFastForward(FastForwardMode.FF_ONLY).call();
			if (!result.getMergeStatus().isSuccessful()) {
				throw new IllegalStateException(
						"The default branch changed during the merge, so nothing was merged. Try again.");
			}
		} catch (CheckoutConflictException e) {
			throw new IllegalStateException("The default branch has changes that are not committed: "
					+ String.join(", ", new TreeSet<>(e.getConflictingPaths()))
					+ ". Commit or discard them, then merge again.", e);
		}
	}

	private static Prepared merge(Git git, String branch, String target, String generatedFolder, boolean useBranch,
			PersonIdent author) throws IOException, GitAPIException {
		Repository repo = git.getRepository();
		ObjectId incoming = repo.resolve(Constants.R_REMOTES + Constants.DEFAULT_REMOTE_NAME + "/" + branch);
		MergeResult result = git.merge().include(incoming).setCommit(false).setFastForward(FastForwardMode.NO_FF)
				.setContentMergeStrategy(useBranch ? ContentMergeStrategy.THEIRS : ContentMergeStrategy.CONFLICT).call();
		boolean tookGenerated = false;
		switch (result.getMergeStatus()) {
		case MERGED_NOT_COMMITTED -> {
		}
		case CONFLICTING -> {
			Set<String> source = new TreeSet<>();
			for (String path : new TreeSet<>(result.getConflicts().keySet())) {
				boolean generated = generatedFolder != null && path.startsWith(generatedFolder + "/");
				if (generated || useBranch) {
					takeIncoming(git, incoming, path);
					tookGenerated |= generated;
				} else {
					source.add(path);
				}
			}
			if (!source.isEmpty()) {
				throw new GitRemoteSync.ConflictException(List.copyOf(source),
						"Both '" + branch + "' and '" + target + "' changed the same lines in: "
								+ String.join(", ", source) + ". Nothing was merged. Merge again with useBranch=true to"
								+ " take the lines of '" + branch + "'. The other version stays in the history.");
			}
			Set<String> left = git.status().call().getConflicting();
			if (!left.isEmpty()) {
				throw new IllegalStateException("Could not combine: " + String.join(", ", new TreeSet<>(left)));
			}
		}
		default -> throw new IllegalStateException("Could not merge '" + branch + "': " + result.getMergeStatus());
		}
		ObjectId commit = git.commit().setMessage("Merge branch '" + branch + "' into " + target).setAuthor(author)
				.setCommitter(author).setSign(false).setAllowEmpty(true).call();
		return new Prepared(commit.name(), tookGenerated);
	}

	/** Takes the branch's whole file, which may be that it was deleted. */
	private static void takeIncoming(Git git, ObjectId incoming, String path) throws IOException, GitAPIException {
		Repository repo = git.getRepository();
		boolean exists;
		try (RevWalk walk = new RevWalk(repo);
				TreeWalk tree = TreeWalk.forPath(repo, path, walk.parseCommit(incoming).getTree())) {
			exists = tree != null;
		}
		if (exists) {
			git.checkout().setStage(Stage.THEIRS).addPath(path).call();
			git.add().addFilepattern(path).call();
		} else {
			git.rm().addFilepattern(path).call();
		}
	}
}
