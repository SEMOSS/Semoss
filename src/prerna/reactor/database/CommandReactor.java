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
package prerna.reactor.database;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Map;
import java.util.StringTokenizer;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.CmdExecUtil;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.git.GitPushUtils;
import prerna.util.git.GitRepoGuard;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.reactors.GitBaseReactor;
import prerna.util.sandbox.SandboxEnv;

/**
 * Runs a shell command in the working folder of the insight's context and
 * returns what it prints. Chroot must be enabled and a context set.
 *
 * <p>
 * The command runs in the user's sandbox as it was typed, and so does git. The
 * server runs only the git commands that need the user's git login, which stays
 * out of the sandbox: push and pull, and with GitLab also clone.
 *
 * <p>
 * A version folder is a git repository of its own, and git does not save the
 * files of a repository inside another one. So what is cloned in there does not
 * stay a repository: its files become files of the project.
 */
public class CommandReactor extends GitBaseReactor {

	private static final Logger classLogger = LogManager.getLogger(CommandReactor.class);

	/** The name of a remote or a branch, typed without quotes or options. */
	private static final Pattern REMOTE_OR_BRANCH = Pattern.compile("\\w[\\w./-]*");

	/** Shown when a GitLab clone has no address, or an option it does not take. */
	private static final String CLONE_USAGE = "Give the url of the repository to clone, and a branch when it is not the default one, such as git clone <url> or git clone -b <branch> <url>";

	/** Shown after a clone in a version folder. */
	private static final String CLONED_INTO_PROJECT = "The cloned files are now part of this project. To connect the project itself to a repository, use git remote add origin <url>";

	/**
	 * What git says when it cannot make a repository in a folder that the sandbox
	 * shows through a link, as fakechroot does with every project and insight.
	 */
	private static final String FOLDER_IS_A_LINK = "nested symlinks";

	/**
	 * Runs a typed clone, shows what it prints, and removes the {@code .git} of
	 * each folder it made. Git names those folders itself, as in
	 * {@code Cloning into 'tools'...}. It is one command line because a sandbox can
	 * work on a copy of the files: the server then gets only the result. A sandbox
	 * has few programs, so besides {@code rm} it uses only the shell itself. The
	 * two values are the typed command and the message to show, both quoted.
	 */
	private static final String CLONE_INTO_PROJECT = """
			{ export LC_ALL=C; printed=$(eval %s 2>&1); result=$?; echo "$printed"; \
			echo "$printed" | while IFS= read -r line; do \
			folder=${line#"Cloning into '"}; folder=${folder%%"'..."}; \
			if [ "$line" = "Cloning into '$folder'..." ] && [ -e "$folder/.git" ]; then \
			rm -rf -- "$folder/.git" && echo %s; fi; done; \
			exit $result; }""";

	public CommandReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.COMMAND.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		// a command runs only in the user's sandbox
		if (!Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
			return NounMetadata.getErrorNounMessage(
					"Terminal/Shell operations are not allowed if chroot is not enabled on the instance");
		}

		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_TERMINAL))) {
			throw new IllegalArgumentException("Terminal/Shell and user code execution has been disabled.");
		}

		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_GIT_TERMINAL))) {
			throw new IllegalArgumentException("Terminal/Shell has been disabled.");
		}

		organizeKeys();
		String command = this.keyValue.get(keysToGet[0]);
		CmdExecUtil cmdUtil = this.insight.getCmdUtil();

		if (cmdUtil == null) {
			return getError("No context is set - please use LoadApp(project='<project id>') to set context");
		}

		// the program, and for git its command, such as push
		StringTokenizer words = new StringTokenizer(command);
		String program = words.hasMoreTokens() ? words.nextToken() : "";
		String gitCommand = "";
		if (program.equalsIgnoreCase("git") && words.hasMoreTokens()) {
			gitCommand = ValueUtils.lowerCaseTrimToEmpty(words.nextToken());
		}

		// folders are made in the version folder, not at the app root above it
		if (program.equalsIgnoreCase("mkdir") && cmdUtil.getWorkingDir().endsWith("app_root")) {
			return NounMetadata.getErrorNounMessage("You cannot make directory in app root folder");
		}

		if (!gitCommand.isEmpty()) {
			NounMetadata answer = runGitOnServer(gitCommand, words, cmdUtil);
			if (answer != null) {
				return answer;
			}
		}

		boolean isClone = gitCommand.equals("clone");
		if (isClone && isInVersionFolder(cmdUtil.getWorkingDir())) {
			command = CLONE_INTO_PROJECT.formatted(CmdExecUtil.quoteArgument(command),
					CmdExecUtil.quoteArgument(CLONED_INTO_PROJECT));
		}
		String output = cmdUtil.executeCommand(command);
		if (isClone && output.contains(FOLDER_IS_A_LINK)) {
			output += "\n" + describeCloneElsewhere(cmdUtil.getWorkingDir());
		} else if (isClone) {
			output += "\nIf this is a java project, please make sure to adjust the target directory (XML Element build/directory) to ${classesDir}";
		}
		return new NounMetadata(output, PixelDataType.CONST_STRING);
	}

	/**
	 * Runs a git command on the server when it needs the user's git login.
	 *
	 * @param gitCommand the git command in lower case, such as push
	 * @param arguments  what was typed after it
	 * @param cmdUtil    the terminal
	 * @return the answer to show, or null when the command is the sandbox's
	 */
	private NounMetadata runGitOnServer(String gitCommand, StringTokenizer arguments, CmdExecUtil cmdUtil) {
		if (gitCommand.equals("push")) {
			return push(arguments, findServerFolder(cmdUtil));
		}
		if (gitCommand.equals("pull")) {
			return pull(arguments, findServerFolder(cmdUtil));
		}
		if (gitCommand.equals("clone") && isGitLabInstance()) {
			return cloneFromGitLab(arguments, findServerFolder(cmdUtil));
		}
		return null;
	}

	/** Whether the git server of this instance is a GitLab server. */
	private static boolean isGitLabInstance() {
		return AuthProvider.GITLAB.toString().equalsIgnoreCase(Utility.getDIHelperProperty(Constants.GIT_PROVIDER));
	}

	/**
	 * Finds whose login a remote takes. GitHub is known by its address. Any other
	 * git server can have any address, so the instance names the one it uses.
	 *
	 * @param address the address of the remote, or null when it is not known
	 * @return the provider of the login, or null when the remote gets no login
	 */
	private static AuthProvider findLoginProvider(String address) {
		if (GitRepoGuard.isGitHubAddress(address)) {
			return AuthProvider.GITHUB;
		}
		return isGitLabInstance() ? AuthProvider.GITLAB : null;
	}

	/**
	 * Says how to clone in the sandbox's own folder for temporary files and move
	 * the result to where it was wanted. {@code mv} does not replace a folder that
	 * has files. In a version folder only the files are moved, because a repository
	 * in there is not saved with the project.
	 *
	 * @param folder the folder the clone was typed in
	 * @return the sentence and the command line to show
	 */
	private static String describeCloneElsewhere(String folder) {
		String removeRepository = isInVersionFolder(folder) ? "rm -rf <name>/.git && " : "";
		return "Git cannot clone into this folder. Clone in /tmp and move the files here instead, with your own <url> and <name>:\n"
				+ "cd /tmp && git clone <url> <name> && " + removeRepository + "mv <name> "
				+ CmdExecUtil.quoteArgument(folder);
	}

	/** Whether a folder is a version folder or inside one. */
	private static boolean isInVersionFolder(String folder) {
		return (Utility.normalizePath(folder) + "/")
				.contains("/" + Constants.APP_ROOT_FOLDER + "/" + Constants.VERSION_FOLDER + "/");
	}

	/**
	 * Finds the terminal's working folder among the server's own files.
	 *
	 * @param cmdUtil the terminal
	 * @return the folder, or null when the user may not change it on the server
	 */
	private Path findServerFolder(CmdExecUtil cmdUtil) {
		return cmdUtil.findEditableServerFolder(this.insight.getUser(), this.insight.getInsightFolder());
	}

	/**
	 * Pushes with the user's git login, when the server can do that for the working
	 * folder.
	 *
	 * @param arguments    the remote, origin when it is not typed, and the branch,
	 *                     the current one when it is not typed
	 * @param serverFolder the working folder on the server, or null when the user
	 *                     may not change it there
	 * @return the outcome to show, or null when the push is the sandbox's
	 */
	private NounMetadata push(StringTokenizer arguments, Path serverFolder) {
		if (serverFolder == null) {
			return null;
		}

		// TODO Kunal - This is where I can add the limitations on where you can push to
		// check should be if its not master, its probably okay
		String remoteName = arguments.hasMoreTokens() ? arguments.nextToken() : "origin";
		String branch = arguments.hasMoreTokens() ? arguments.nextToken() : null;

		// the login is only for a remote on the network; a remote that is a folder is
		// the sandbox's
		String folder = serverFolder.toString();
		String address = GitRepoUtils.getConfigRemoteURL(folder, remoteName);
		AuthProvider provider = findLoginProvider(address);
		if (provider == null || !GitRepoGuard.isNetworkAddress(address)) {
			return null;
		}
		return GitPushUtils.push(folder, remoteName, branch, getToken(provider), provider);
	}

	/**
	 * Pulls with the user's git login, when the remote takes one. From GitHub that
	 * is a pull without options, by a user who has a GitHub login; GitHub lets
	 * everyone read a public repository, so the sandbox runs the others.
	 *
	 * @param arguments    the remote and its branch; git uses the ones the current
	 *                     branch tracks when they are not typed
	 * @param serverFolder the working folder on the server, or null when the user
	 *                     may not change it there
	 * @return the outcome to show, or null when the pull is the sandbox's
	 */
	private NounMetadata pull(StringTokenizer arguments, Path serverFolder) {
		String remote = arguments.hasMoreTokens() ? arguments.nextToken() : null;
		String branch = arguments.hasMoreTokens() ? arguments.nextToken() : null;
		boolean hasOnlyNames = !arguments.hasMoreTokens() && isRemoteOrBranch(remote) && isRemoteOrBranch(branch);
		// a GitLab pull with options is a plain pull
		if (!hasOnlyNames) {
			remote = null;
			branch = null;
		}

		User user = this.insight.getUser();
		String address = serverFolder == null ? null : GitRepoUtils.getConfigRemoteURL(serverFolder.toString(), remote);
		AuthProvider provider = findLoginProvider(address);
		if (provider == null) {
			return null;
		}
		if (provider == AuthProvider.GITHUB && (!hasOnlyNames || user.getAccessToken(provider) == null)) {
			return null;
		}
		if (serverFolder == null) {
			return needsServerFolder("pull");
		}

		// a merge commit gets the name of the user
		Map<String, String> identity = SandboxEnv.gitIdentity(user);
		return GitPushUtils.pull(serverFolder.toString(), remote, branch, getToken(provider), provider,
				identity.get("GIT_COMMITTER_NAME"), identity.get("GIT_COMMITTER_EMAIL"));
	}

	/** Whether what was typed is a plain name, or was not typed. */
	private static boolean isRemoteOrBranch(String typed) {
		return typed == null || REMOTE_OR_BRANCH.matcher(typed).matches();
	}

	/** The error for a git command in a folder the user may not change. */
	private static NounMetadata needsServerFolder(String gitCommand) {
		return NounMetadata.getErrorNounMessage(
				"git " + gitCommand + " only works in a folder of a project you can edit, or of this insight");
	}

	/**
	 * Clones with the user's GitLab login.
	 *
	 * @param arguments    the address of the repository, and the branch to start on
	 *                     as {@code -b dev}, {@code --branch dev} or
	 *                     {@code --branch=dev}
	 * @param serverFolder the working folder on the server, or null when the user
	 *                     may not change it there
	 * @return the outcome to show
	 */
	private NounMetadata cloneFromGitLab(StringTokenizer arguments, Path serverFolder) {
		if (serverFolder == null) {
			return needsServerFolder("clone");
		}
		String address = null;
		String branch = null;
		while (arguments.hasMoreTokens()) {
			String argument = arguments.nextToken();
			if (argument.equals("-b") || argument.equals("--branch")) {
				// a missing name is refused like one that is not a name
				branch = arguments.hasMoreTokens() ? arguments.nextToken() : "";
			} else if (argument.startsWith("--branch=")) {
				branch = argument.substring("--branch=".length());
			} else if (argument.startsWith("-")) {
				return NounMetadata.getErrorNounMessage(CLONE_USAGE);
			} else if (address == null) {
				address = argument;
			}
		}
		if (address == null || !isRemoteOrBranch(branch)) {
			return NounMetadata.getErrorNounMessage(CLONE_USAGE);
		}
		NounMetadata answer = GitPushUtils.clone(serverFolder.toString(), address, branch,
				getToken(AuthProvider.GITLAB), AuthProvider.GITLAB);
		if (answer.getNounType() == PixelDataType.ERROR || !isInVersionFolder(serverFolder.toString())) {
			return answer;
		}

		String folderName = GitPushUtils.getCloneFolderName(address);
		try {
			removeRepository(serverFolder.resolve(folderName));
		} catch (IOException e) {
			classLogger.error("Unable to remove the .git folder of the clone {}", Utility.cleanLogString(folderName),
					e);
			return NounMetadata
					.getErrorNounMessage("The clone is made, but its .git folder could not be removed. Delete "
							+ folderName + "/.git so that the project can save the cloned files");
		}
		return new NounMetadata(answer.getValue() + "\n" + CLONED_INTO_PROJECT, PixelDataType.CONST_STRING,
				PixelOperationType.HELP);
	}

	/** Removes the .git folder of a clone. A link is not followed. */
	private static void removeRepository(Path clone) throws IOException {
		Path gitFolder = clone.resolve(".git");
		if (!Files.isSymbolicLink(clone) && Files.isDirectory(gitFolder, LinkOption.NOFOLLOW_LINKS)) {
			FileUtils.deleteDirectory(gitFolder.toFile());
		}
	}

}
