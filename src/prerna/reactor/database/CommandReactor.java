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

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.StringTokenizer;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.CmdExecUtil;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.git.GitPushUtils;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.reactors.GitBaseReactor;

/**
 * Runs a shell command in the working folder of the insight's context and
 * returns what it prints. Chroot must be enabled and a context set. Git
 * commands get extra steps: a commit has the user's name and email, and push,
 * and with GitLab pull, checkout and clone, use the user's token. A repository
 * cloned into a project is added to the project's list of repositories, and is
 * cloned again when the user changes into its folder while that is missing.
 */
public class CommandReactor extends GitBaseReactor {

	private static final Logger classLogger = LogManager.getLogger(CommandReactor.class);

	private static final Set<String> APPROVED_PROD_COMMANDS = new HashSet<String>(
			Arrays.asList("PULL", "CLONE", "RESET", "STATUS"));

	public CommandReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.COMMAND.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		/*
		 * Due to security, we are only allowing this when there is chroot
		 */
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

		String gitProvider = Utility.getDIHelperProperty(Constants.GIT_PROVIDER);
		if (gitProvider == null) {
			gitProvider = "";
		}

		organizeKeys();
		String command = this.keyValue.get(keysToGet[0]);
		User user = this.insight.getUser();
		CmdExecUtil cmdUtil = this.insight.getCmdUtil();

		if (cmdUtil == null) {
			return getError("No context is set - please use LoadApp(project='<project id>') to set context");
		}

		String git = "";
		String gitCommand = null;
		String preCloneMessage = null;
		String postCloneMessage = null;

		StringTokenizer commands = new StringTokenizer(command);
		if (commands.countTokens() >= 2) {
			git = commands.nextToken().trim();
			gitCommand = commands.nextToken().trim();
		}

		////////////////////////////////////////// PRE PROCESSING
		////////////////////////////////////////// //////////////////////////////////////////////

		// process push
		// try to see if this is a push
		if (git != null && git.equalsIgnoreCase("git") && gitCommand != null && gitCommand.equalsIgnoreCase("push")) {
			NounMetadata pushOutput = processPush(command, cmdUtil.getWorkingDir());
			if (pushOutput != null) {
				return pushOutput;
			}
		}

		// pre processing for clone
		Boolean isCloneAllowed = null;
		if (git != null && git.equalsIgnoreCase("git") && gitCommand != null && gitCommand.equalsIgnoreCase("clone")) {
			isCloneAllowed = preProcessClone(command, cmdUtil.getWorkingDir());

			// allow it but basically say we will blow your git folder away
			if (isCloneAllowed != null && !isCloneAllowed) {
				preCloneMessage = "You are cloning into a folder that is already part of git. Tracking at this level will be disabled";
			}
		}

		// pre-processing for cd
		// basically we try to see if the cd dir being done exists
		// if so no issue, otherwise it is cloned when it is a listed repository
		if (git != null && git.equalsIgnoreCase("cd") && gitCommand != null) {
			File file = new File(Utility.normalizePath(cmdUtil.getWorkingDir()) + "/" + gitCommand);
			if (!file.exists()) {
				// clone the git repository
				cloneRepo(gitCommand, cmdUtil.getWorkingDir());
			}
		}

		// pre-process mkdir to say you cannot create folders at main level
		if (git.equalsIgnoreCase("mkdir") && cmdUtil.getWorkingDir().endsWith("app_root")) {
			return NounMetadata.getErrorNounMessage("You cannot make directory in app root folder");
		}

		// pre process commit
		// add user name and email
		if (git != null && git.equalsIgnoreCase("git") && gitCommand.equalsIgnoreCase("commit")) {
			// git config user.name
			// git config user.email
			String[] userEmail = user.getUserCredential(AuthProvider.GITHUB);
			if (userEmail[0] == null) {
				// get it from the email
				userEmail[0] = userEmail[1].substring(0, userEmail[1].indexOf("@"));
			}
			cmdUtil.executeCommand("git config user.name " + CmdExecUtil.quoteArgument(userEmail[0]));
			cmdUtil.executeCommand("git config user.email " + CmdExecUtil.quoteArgument(userEmail[1]));
		}

		// with GitLab, a trusted repository and a default branch set, only the
		// approved git commands run
		if (git != null && git.equalsIgnoreCase("git")
				&& gitProvider.equalsIgnoreCase(AuthProvider.GITLAB.toString())) {
			String trustedRepo = Utility.getDIHelperProperty(Constants.GIT_TRUSTED_REPO);
			String defaultBranch = Utility.getDIHelperProperty(Constants.GIT_DEFAULT_BRANCH);

			if (trustedRepo != null && !trustedRepo.isEmpty()) {
				if (defaultBranch != null && !defaultBranch.isEmpty()) {
					if (!APPROVED_PROD_COMMANDS.contains(gitCommand.toUpperCase())) {
						return NounMetadata.getErrorNounMessage(
								"Only git clone, pull, status, reset are allowed in this environment");
					}
				}
			}
		}

		if (git != null && git.equalsIgnoreCase("git") && gitCommand.equalsIgnoreCase("pull")
				&& gitProvider.equalsIgnoreCase(AuthProvider.GITLAB.toString())) {
			String token = getToken();
			return GitPushUtils.pull(cmdUtil.getWorkingDir(), token, AuthProvider.GITLAB);
		}

		if (git != null && git.equalsIgnoreCase("git") && gitCommand.equalsIgnoreCase("checkout")
				&& gitProvider.equalsIgnoreCase(AuthProvider.GITLAB.toString())) {
			if (!commands.hasMoreTokens()) {
				return NounMetadata.getErrorNounMessage("Name the branch to check out, such as git checkout main");
			}
			String token = getToken();
			String branch = commands.nextToken();

			return GitPushUtils.checkout(cmdUtil.getWorkingDir(), branch, token, AuthProvider.GITLAB);
		}

		if (git != null && git.equalsIgnoreCase("git") && gitCommand.equalsIgnoreCase("clone")
				&& gitProvider.equalsIgnoreCase(AuthProvider.GITLAB.toString())) {
			if (!commands.hasMoreTokens()) {
				return NounMetadata
						.getErrorNounMessage("Give the url of the repository to clone, such as git clone <url>");
			}
			String token = getToken();
			String repo = commands.nextToken();

			return GitPushUtils.clone(cmdUtil.getWorkingDir(), repo, token, AuthProvider.GITLAB);
		}

		String output = cmdUtil.executeCommand(command);

		//////////////////////////////////////////
		// POST PROCESSING
		//////////////////////////////////////////

		// post processing
		if (git != null && git.equalsIgnoreCase("git") && gitCommand != null && gitCommand.equalsIgnoreCase("clone")) {
			// try to see if this is a clone if so add it to the clone properties
			postProcessClone(command, cmdUtil.getWorkingDir(), isCloneAllowed);
			postCloneMessage = "If this is a java project, please make sure to adjust the target directory (XML Element build/directory) to ${classesDir}";
		}

		if ((command.startsWith("dir") || command.startsWith("ls"))) {
			// the repositories are those of the working folder, since the word after the
			// command can be a flag, such as in ls -l
			String dir = cmdUtil.getWorkingDir();
			output = postProcessDir(dir, output);
		}
		if (preCloneMessage != null) {
			output = preCloneMessage + "\n" + output;
		}

		if (postCloneMessage != null) {
			output = output + "\n" + postCloneMessage;
		}

		return new NounMetadata(output, PixelDataType.CONST_STRING);
	}

	/**
	 * Pushes with the user's token when the command is a {@code git push}. The
	 * remote is origin and the branch master unless the command names them.
	 *
	 * @param command    the command that is about to run
	 * @param workingDir the folder it runs in
	 * @return the answer for the user, or null when the command is no push or the
	 *         repository has no such remote
	 */
	private NounMetadata processPush(String command, String workingDir) {
		StringTokenizer commands = new StringTokenizer(command);
		if (commands.countTokens() >= 2) {
			String gitCommand = commands.nextToken().trim();
			String push = commands.nextToken().trim();

			if (gitCommand.equalsIgnoreCase("git") && push.equalsIgnoreCase("push")) {

				// TODO Kunal - This is where I can add the limitations on where you can push to
				// check should be if its not master, its probably okay

				String remoteName = "origin";
				if (commands.hasMoreTokens()) {
					remoteName = commands.nextToken();
				}

				String branch = "master";
				if (commands.hasMoreTokens()) {
					branch = commands.nextToken();
				}

				// need to process this further
				// typically git push origin master

				// get the oauth token
				String token = getToken();

				// do a quick check to see if the remote is set up
				String url = GitRepoUtils.getConfigRemoteURL(workingDir, remoteName);
				if (url != null) {
					GitPushUtils.push(workingDir, remoteName, branch, token);
					return new NounMetadata("Pushing Git", PixelDataType.CONST_STRING, PixelOperationType.HELP);
				}
			}
		}
		return null;
	}

	/**
	 * Finishes a {@code git clone} command. A clone into the main folder of a
	 * project is added to the list of its repositories. A clone somewhere it is not
	 * allowed loses its {@code .git} folder, so only the files stay. Any other
	 * command is left alone.
	 *
	 * @param command      the command that ran
	 * @param workingDir   the folder it ran in
	 * @param cloneAllowed whether a repository can be kept in that folder
	 */
	private void postProcessClone(String command, String workingDir, boolean cloneAllowed) {
		StringTokenizer commands = new StringTokenizer(command);
		if (commands.countTokens() >= 2) {
			String gitCommand = commands.nextToken().trim();
			String gitOperation = commands.nextToken().trim();

			if (gitCommand.equalsIgnoreCase("git") && gitOperation.equalsIgnoreCase("clone")) {
				String repoURL = null;
				if (commands.hasMoreTokens()) {
					repoURL = commands.nextToken();
				}

				String dirName = Utility.getInstanceName(repoURL);

				// see if this directory exists in base folder
				String appBaseFolder = Utility.normalizePath(workingDir);
				if (cloneAllowed && appBaseFolder.endsWith("app_root") && new File(appBaseFolder + "/version").exists()
						&& new File(appBaseFolder + "/" + dirName).exists()) {
					// the list keeps the address of each repository, to clone it again elsewhere
					File repoFile = new File(appBaseFolder + "/version/repoList.txt");
					if (!repoFile.exists()) {
						try {
							repoFile.createNewFile();
						} catch (IOException e) {
							classLogger.error("Failed to create the repository list {}", repoFile, e);
						}
					}
					Properties prop = Utility.loadProperties(repoFile);
					try (FileOutputStream fos = new FileOutputStream(repoFile)) {
						prop.put(dirName, repoURL);
						prop.store(fos, "Updating");

						// the list is part of the version folder, so it is committed there
						this.insight.getCmdUtil().executeCommand("cd version");
						this.insight.getCmdUtil().executeCommand("git add *");
						// git refuses the commit when no author is configured for the repository
						this.insight.getCmdUtil().executeCommand("git commit -m \"adding repos\" ");
					} catch (IOException e) {
						classLogger.error("Failed to add the cloned repository {} to the list {}",
								Utility.cleanLogString(dirName), repoFile, e);
					}
				} else if (!cloneAllowed) {
					File gitFolder = Utility.fileInFolder(workingDir, dirName + "/.git");
					if (gitFolder.exists()) {
						try {
							FileUtils.deleteDirectory(gitFolder);
						} catch (IOException e) {
							classLogger.error("Failed to delete the git folder {} of a clone that is not allowed",
									gitFolder, e);
						}
					}
				}
			}
		}
	}

	/**
	 * Checks whether a command is a {@code git clone} and can keep its repository.
	 * The version folder of a project is a repository of its own, so a clone in
	 * there cannot.
	 *
	 * @param command    the command that is about to run
	 * @param workingDir the folder it runs in
	 * @return whether the clone can keep its repository, or null when the command
	 *         is no clone
	 */
	private Boolean preProcessClone(String command, String workingDir) {
		StringTokenizer commands = new StringTokenizer(command);
		if (commands.countTokens() >= 2) {
			String gitCommand = commands.nextToken().trim();
			String gitOperation = commands.nextToken().trim();
			if (gitCommand.equalsIgnoreCase("git") && gitOperation.equalsIgnoreCase("clone")) {
				// are you part of a version folder ?
				if (workingDir.startsWith(EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT))
						&& Arrays.asList(workingDir.split("/")).contains("version")) {
					return false;
				}
				return true;
			}
		}
		return null;
	}

	/**
	 * Clones a repository that is listed for a folder but not there yet. The
	 * address comes from the list the folder keeps in {@code version/repoList.txt},
	 * and nothing happens when the repository is not in it.
	 *
	 * @param repoName   the name of the repository in the list
	 * @param workingDir the folder that keeps the list
	 */
	private void cloneRepo(String repoName, String workingDir) {
		File repoFile = new File(Utility.normalizePath(workingDir) + "/version/repoList.txt");
		if (repoFile.exists()) {
			Properties prop = Utility.loadProperties(repoFile);
			String url = prop.getProperty(repoName);
			if (url != null) {
				insight.getCmdUtil().executeCommand("git clone -- " + CmdExecUtil.quoteArgument(url));
			}
		}
	}

	/**
	 * Adds the repositories listed for a folder in {@code version/repoList.txt} to
	 * the output of a directory listing.
	 *
	 * @param workingDir the folder that keeps the list
	 * @param output     the output of the command
	 * @return the output with the repositories after it, or as it was when the
	 *         folder keeps no list
	 */
	private String postProcessDir(String workingDir, String output) {
		String newOutput = output;
		File repoFile = new File(Utility.normalizePath(workingDir) + "/version/repoList.txt");
		if (repoFile.exists()) {
			Properties prop = Utility.loadProperties(repoFile);
			String repos = "While the directories are not shown, Following Repos are available:";
			Enumeration<Object> keys = prop.keys();
			while (keys.hasMoreElements()) {
				repos = repos + "   " + keys.nextElement();
			}

			repos = repos + "\n"
					+ "You can cd into any of these dirs and when you do the git clone will be invoked at this level automatically ";
			repos = repos + "\n\n" + "Version is SEMOSS's default git repository.";
			newOutput = newOutput + "\n" + repos;
		}
		return newOutput;
	}

}
