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
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.CloneCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.api.PullCommand;
import org.eclipse.jgit.api.PullResult;
import org.eclipse.jgit.api.PushCommand;
import org.eclipse.jgit.api.errors.CheckoutConflictException;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.api.errors.JGitInternalException;
import org.eclipse.jgit.lib.Config;
import org.eclipse.jgit.lib.ConfigConstants;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.SubmoduleConfig.FetchRecurseSubmodulesMode;
import org.eclipse.jgit.transport.CredentialItem;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.PushResult;
import org.eclipse.jgit.transport.RemoteRefUpdate;
import org.eclipse.jgit.transport.RemoteRefUpdate.Status;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;

import prerna.auth.AuthProvider;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Pushes, pulls and clones on the server with a user's git login. The other
 * repository has to be on the network, and a GitHub login goes only to GitHub.
 * Each method returns the outcome to show to the user: a failure is logged and
 * returned as an {@link PixelDataType#ERROR} noun with the reason.
 */
public class GitPushUtils {

	private static final Logger classLogger = LogManager.getLogger(GitPushUtils.class);

	private static final String FILE_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();

	private GitPushUtils() {

	}

	/**
	 * Pushes a branch of a local repository with a git login, and says whether the
	 * remote took it.
	 *
	 * @param repository path to the local Git repository to push from
	 * @param remote     name or address of the remote to push to
	 * @param branch     branch to push; {@code null} or empty for the current one
	 * @param token      credential token used to authenticate with the remote
	 * @param prov       authentication provider that determines how credentials are
	 *                   constructed
	 * @return the outcome to show, which is an {@link PixelDataType#ERROR} noun
	 *         with the reason when the remote did not take the branch
	 */
	public static NounMetadata push(String repository, String remote, String branch, String token, AuthProvider prov) {
		try (Git git = GitRepoGuard.open(new File(Utility.normalizePath(repository)))) {
			Repository local = git.getRepository();
			String source = ValueUtils.isBlank(branch) ? Objects.requireNonNullElse(local.getFullBranch(), "HEAD")
					: branch;
			// git would push another branch in place of one that is not there
			if (!source.contains(":") && local.findRef(source) == null) {
				return new NounMetadata("Git push error: there is no branch " + Repository.shortenRefName(source)
						+ " with commits to push", PixelDataType.ERROR, PixelOperationType.HELP);
			}

			PushCommand push = git.push();
			push.setRemote(remote);
			push.add(source);
			push.setCredentialsProvider(createLogin(token, prov));
			push.setTransportConfigCallback(GitRepoGuard::requireNetworkAddress);

			StringBuilder serverMessages = new StringBuilder();
			for (PushResult result : push.call()) {
				for (RemoteRefUpdate update : result.getRemoteUpdates()) {
					if (update.getStatus() != Status.OK && update.getStatus() != Status.UP_TO_DATE) {
						String reason = describeRefusedPush(update, result.getMessages());
						classLogger.warn("The remote {} did not take {} from {}: {}", remote, source, repository,
								Utility.cleanLogString(reason));
						return new NounMetadata("Git push error: " + reason, PixelDataType.ERROR,
								PixelOperationType.HELP);
					}
				}
				serverMessages.append(result.getMessages());
			}
			// what the server adds, such as where to open a pull request
			String outcome = "Git push success: " + Repository.shortenRefName(source) + "\n" + serverMessages;
			return new NounMetadata(outcome.trim(), PixelDataType.CONST_STRING, PixelOperationType.HELP);
		} catch (IOException | GitAPIException | JGitInternalException | IllegalArgumentException e) {
			classLogger.error("Failed to push to remote {} for repo {}", remote, repository, e);
			return new NounMetadata("Git push error: " + getReason(e), PixelDataType.ERROR, PixelOperationType.HELP);
		}
	}

	/**
	 * Pushes a branch for a caller that goes on whether or not the remote takes it.
	 * A push that does not work is logged.
	 *
	 * @param repository   path to the local Git repository to push from
	 * @param remoteToPush name or address of the remote to push to
	 * @param branch       branch to push; {@code null} or empty for the current one
	 * @param token        credential token used to authenticate with the remote
	 * @param prov         authentication provider that determines how credentials
	 *                     are constructed
	 * @param attempt      current attempt number; the push runs only when this is
	 *                     less than {@code 3}
	 */
	public static void push(String repository, String remoteToPush, String branch, String token, AuthProvider prov,
			int attempt) {
		if (attempt < 3) {
			push(repository, remoteToPush, branch, token, prov);
		}
	}

	/** Says why a remote did not take a branch. */
	private static String describeRefusedPush(RemoteRefUpdate update, String serverMessages) {
		String branch = Repository.shortenRefName(update.getRemoteName());
		if (update.getStatus() == Status.REJECTED_NONFASTFORWARD
				|| update.getStatus() == Status.REJECTED_REMOTE_CHANGED) {
			return "the remote has commits in " + branch + " that are not here. Run git pull, then push again";
		}
		String reason = ValueUtils.isBlank(update.getMessage()) ? update.getStatus().toString() : update.getMessage();
		return ("the remote refused " + branch + ": " + reason + "\n" + serverMessages).trim();
	}

	/** The reason of a failure, without JGit's own wrapper around it. */
	private static String getReason(Exception e) {
		return e instanceof JGitInternalException && e.getCause() != null ? e.getCause().getMessage() : e.getMessage();
	}

	/**
	 * Pulls into a local repository with a git login, and merges what it gets. A
	 * merge commit is made under the given name and email.
	 *
	 * @param repository path to the local Git repository to pull into
	 * @param remote     name of the remote to pull from; {@code null} for the one
	 *                   the current branch tracks, or else {@code origin}
	 * @param branch     branch of the remote to pull; {@code null} for the one the
	 *                   current branch tracks, or else the one with its name
	 * @param token      credential token used to authenticate with the remote
	 * @param prov       authentication provider that determines how credentials are
	 *                   constructed
	 * @param author     the name for a merge commit
	 * @param email      the email for a merge commit
	 * @return the outcome to show, which is an {@link PixelDataType#ERROR} noun
	 *         with the reason when the pull did not finish
	 */
	public static NounMetadata pull(String repository, String remote, String branch, String token, AuthProvider prov,
			String author, String email) {
		try (Git git = GitRepoGuard.open(new File(Utility.normalizePath(repository)))) {
			// a merge commit takes its name from the settings, which are not saved here
			Config settings = git.getRepository().getConfig();
			settings.setString(ConfigConstants.CONFIG_USER_SECTION, null, ConfigConstants.CONFIG_KEY_NAME, author);
			settings.setString(ConfigConstants.CONFIG_USER_SECTION, null, ConfigConstants.CONFIG_KEY_EMAIL, email);

			PullCommand pull = git.pull();
			pull.setRemote(remote);
			pull.setRemoteBranchName(branch);
			pull.setCredentialsProvider(createLogin(token, prov));
			pull.setTransportConfigCallback(GitRepoGuard::requireNetworkAddress);
			pull.setRecurseSubmodules(FetchRecurseSubmodulesMode.NO);

			PullResult result = pull.call();
			if (!result.isSuccessful()) {
				return new NounMetadata("Git pull error: " + describeStoppedPull(result), PixelDataType.ERROR,
						PixelOperationType.HELP);
			}
			return new NounMetadata("Git pull success: " + getPullStatus(result), PixelDataType.CONST_STRING,
					PixelOperationType.HELP);
		} catch (CheckoutConflictException e) {
			classLogger.warn("The pull into {} would overwrite changes", repository, e);
			return new NounMetadata("Git pull error: " + describeChangedFiles(e.getConflictingPaths()),
					PixelDataType.ERROR, PixelOperationType.HELP);
		} catch (IOException | GitAPIException | JGitInternalException | IllegalArgumentException e) {
			classLogger.error("Failed to pull into the repository {}", repository, e);
			return new NounMetadata("Git pull error: " + getReason(e), PixelDataType.ERROR, PixelOperationType.HELP);
		}
	}

	/** How a pull ended, such as Fast-forward or Conflicting. */
	private static String getPullStatus(PullResult result) {
		return String.valueOf(result.getMergeResult() != null ? result.getMergeResult().getMergeStatus()
				: result.getRebaseResult().getStatus());
	}

	/** Says what to do about a pull that stopped, with the files it is about. */
	private static String describeStoppedPull(PullResult result) {
		MergeResult merge = result.getMergeResult();
		if (merge != null && merge.getConflicts() != null) {
			return "Resolve the conflicts in these files and commit them: "
					+ String.join(", ", new TreeSet<>(merge.getConflicts().keySet()));
		}
		if (merge != null && merge.getFailingPaths() != null) {
			return describeChangedFiles(merge.getFailingPaths().keySet());
		}
		return "it stopped with the status " + getPullStatus(result);
	}

	/** Says what to do about changes that a pull would overwrite. */
	private static String describeChangedFiles(Collection<String> files) {
		return "Commit or undo your changes to these files, then pull again: "
				+ String.join(", ", new TreeSet<>(files));
	}

	/**
	 * Clones a remote repository into {@code workingDir}, appending the derived
	 * repository folder name to the destination. Delegates to
	 * {@link #clone(String, String, String, String, AuthProvider, boolean)} with
	 * {@code appendFolderName} set to {@code true}.
	 *
	 * @param workingDir base directory into which the repository is cloned
	 * @param repo       URI of the remote repository to clone
	 * @param branch     branch the clone starts on; {@code null} for the default
	 *                   one
	 * @param token      credential token used to authenticate; may be {@code null}
	 *                   to clone without credentials
	 * @param prov       authentication provider that determines how credentials are
	 *                   constructed
	 * @return a {@link NounMetadata} describing the clone outcome (success or
	 *         error)
	 */
	public static NounMetadata clone(String workingDir, String repo, String branch, String token, AuthProvider prov) {
		return clone(workingDir, repo, branch, token, prov, true);
	}

	/**
	 * The name of the folder a repository is cloned into: the last part of its
	 * address, up to the first {@code .}.
	 *
	 * @param repo URI of the remote repository, such as
	 *             {@code https://host/team/tools.git}
	 * @return the folder's name, such as {@code tools}
	 */
	public static String getCloneFolderName(String repo) {
		return Utility.getInstanceName(repo).split(Pattern.quote("."))[0];
	}

	/**
	 * Clones a remote repository into the given working directory. When
	 * {@code appendFolderName} is {@code true} the destination is
	 * {@code workingDir/<instanceName>} where the instance name is derived from
	 * {@code repo} (the portion before the first {@code .}); otherwise the
	 * repository is cloned directly into {@code workingDir}. If the
	 * {@link Constants#GIT_TRUSTED_REPO} property is configured, the clone is
	 * rejected with an error noun unless {@code repo} is that address or below it.
	 * Without a {@code branch}, the clone starts on the one in the
	 * {@link Constants#GIT_DEFAULT_BRANCH} property, or on the repository's own
	 * default branch when it does not have that one. Credentials are applied only
	 * when {@code token} is non-{@code null} ({@code oauth2}/token for
	 * {@link AuthProvider#GITLAB}, otherwise token/empty-secret). Clone failures
	 * are logged and returned as an error noun.
	 *
	 * @param workingDir       base directory into which the repository is cloned
	 * @param repo             URI of the remote repository to clone
	 * @param branch           branch the clone starts on; {@code null} for the
	 *                         default one
	 * @param token            credential token used to authenticate; may be
	 *                         {@code null} to clone without credentials
	 * @param prov             authentication provider that determines how
	 *                         credentials are constructed
	 * @param appendFolderName when {@code true}, append the derived repository
	 *                         folder name to {@code workingDir}; when
	 *                         {@code false}, clone directly into {@code workingDir}
	 * @return a {@link NounMetadata} describing the outcome: a success message
	 *         naming the repo, an {@link PixelDataType#ERROR} noun if cloning from
	 *         an unapproved registry, or an {@link PixelDataType#ERROR} noun
	 *         carrying the exception text if the clone throws
	 */
	public static NounMetadata clone(String workingDir, String repo, String branch, String token, AuthProvider prov,
			boolean appendFolderName) {
		workingDir = Utility.normalizePath(workingDir);

		File dirFile = null;
		if (appendFolderName) {
			String dirName = getCloneFolderName(repo);
			dirFile = new File(workingDir + FILE_SEPARATOR + dirName);
			if (Files.isSymbolicLink(dirFile.toPath())) {
				return new NounMetadata("Git clone error: " + dirName + " is a link to another folder",
						PixelDataType.ERROR, PixelOperationType.HELP);
			}
		} else {
			dirFile = new File(workingDir);
		}

		String trustedRepo = Utility.getDIHelperProperty(Constants.GIT_TRUSTED_REPO);
		if (!ValueUtils.isBlank(trustedRepo)) {
			if (!isAtOrBelow(repo, trustedRepo)) {
				return new NounMetadata("Git clone Error: Cloning from unapproved git registry", PixelDataType.ERROR,
						PixelOperationType.HELP);
			}
		}

		CredentialsProvider cp = null;
		if (token != null) {
			cp = createLogin(token, prov);
			classLogger.info("Cloning project {} with {} credentials", repo, prov);
		} else {
			classLogger.info("Cloning project {} without any credentials", repo);
		}

		CloneCommand clone = Git.cloneRepository();
		clone.setURI(repo);
		clone.setDirectory(dirFile);
		clone.setTransportConfigCallback(GitRepoGuard::requireNetworkAddress);
		if (cp != null) {
			clone.setCredentialsProvider(cp);
		}

		try {
			// without a branch, the clone starts on the repository's own default one
			clone.setBranch(branch == null ? findDefaultBranch(repo, cp) : branch);
			clone.call();
			return new NounMetadata("Git clone success: " + repo, PixelDataType.CONST_STRING, PixelOperationType.HELP);
		} catch (GitAPIException | IllegalArgumentException e) {
			classLogger.error("Failed to clone repo {} to {}", repo, dirFile, e);
			return new NounMetadata("Git clone error: " + getReason(e), PixelDataType.ERROR, PixelOperationType.HELP);
		}

	}

	/**
	 * Finds the branch a clone starts on when none is named: the one in the
	 * {@link Constants#GIT_DEFAULT_BRANCH} property, in a repository that has it.
	 *
	 * @param repo  the address of the repository
	 * @param login the login to read its branches with, or null for none
	 * @return the branch, or null for the repository's own default one
	 * @throws GitAPIException if the branches of the repository cannot be read
	 */
	private static String findDefaultBranch(String repo, CredentialsProvider login) throws GitAPIException {
		String branch = ValueUtils.trimToNull(Utility.getDIHelperProperty(Constants.GIT_DEFAULT_BRANCH));
		if (branch == null) {
			return null;
		}
		boolean hasBranch = Git.lsRemoteRepository().setRemote(repo).setHeads(true).setCredentialsProvider(login)
				.setTransportConfigCallback(GitRepoGuard::requireNetworkAddress).call().stream()
				.anyMatch(ref -> ref.getName().equals("refs/heads/" + branch));
		return hasBranch ? branch : null;
	}

	/**
	 * Whether a repository is at an address or anywhere below it. Names count as a
	 * whole: {@code https://host/team} has {@code https://host/team/sub/tools.git}
	 * below it, and not {@code https://host/team-two/tools.git}.
	 *
	 * @param repo    the address of the repository
	 * @param address the address it has to be at or below
	 * @return whether it is; an address with {@code ..} in its path never is
	 */
	private static boolean isAtOrBelow(String repo, String address) {
		String folder = address.endsWith("/") ? address : address + "/";
		if (!repo.startsWith(folder)) {
			return repo.equals(address) || repo.equals(address + ".git");
		}
		try {
			// the path is decoded, as the git server reads it
			return !List.of(new URIish(repo).getPath().split("/")).contains("..");
		} catch (URISyntaxException e) {
			return false;
		}
	}

	/**
	 * Makes the login for a git server out of a user's access token, in the form
	 * the provider expects.
	 *
	 * @param token    the access token of the user
	 * @param provider the provider the token is from
	 * @return the login
	 */
	private static CredentialsProvider createLogin(String token, AuthProvider provider) {
		if (provider == AuthProvider.GITLAB) {
			return new UsernamePasswordCredentialsProvider("oauth2", token);
		}
		if (provider == AuthProvider.GITHUB) {
			return new GitHubLogin(token);
		}
		return new UsernamePasswordCredentialsProvider(token, "");
	}

	/**
	 * A user's GitHub login, which only GitHub itself gets. The address of a remote
	 * is a setting of the project, and git can also be told to use another one in
	 * its place, so the address checked is the one that asks for the login.
	 */
	static final class GitHubLogin extends UsernamePasswordCredentialsProvider {

		GitHubLogin(String token) {
			super(token, "");
		}

		@Override
		public boolean get(URIish address, CredentialItem... items) {
			return GitRepoGuard.isGitHubAddress(address) && super.get(address, items);
		}
	}

}
