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
package prerna.util;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.SymlinkHelper.ProjectFolder;
import prerna.util.sandbox.ExecResult;
import prerna.util.sandbox.ISandbox;
import prerna.util.sandbox.SandboxFactory;
import prerna.util.sandbox.SandboxSettings;

/**
 * Runs shell commands for a user in the user's sandbox and keeps track of the
 * folder the next command runs in. Without a user, or when chroot is off, the
 * commands run on the host.
 */
public class CmdExecUtil {

	private static final Logger classLogger = LogManager.getLogger(CmdExecUtil.class);
	private static final int EXEC_TIMEOUT_SECONDS = 20;

	/** What joins several commands in one line. */
	private static final Pattern COMMAND_SEPARATOR = Pattern.compile("&&|[;|\n]");

	/** An argument without any character that means something to a shell. */
	private static final Pattern PLAIN_ARGUMENT = Pattern.compile("[A-Za-z0-9_@+=:,./-]+");

	private String insightId = null;
	private String chrootFolderPath = null;
	private String workingDir = null;
	private String contextDir = null;
	/** Where commands run: the host, or the user's sandbox. */
	private ISandbox sandbox = SandboxFactory.host();

	/**
	 * Writes a value as one argument of a command line, so a space or a character
	 * that means something to the shell stays part of the value. A value without
	 * any is written as it is.
	 *
	 * <p>
	 * The program itself still reads an argument that starts with a dash as one of
	 * its options, which {@code --} in front of the arguments prevents.
	 * </p>
	 *
	 * @param value the value
	 * @return the argument
	 */
	public static String quoteArgument(String value) {
		if (PLAIN_ARGUMENT.matcher(value).matches()) {
			return value;
		}
		return "'" + value.replace("'", "'\\''") + "'";
	}

	/**
	 * Prepares commands for a user, starting in a given folder.
	 *
	 * @param user       the user whose sandbox the commands run in, or null for the
	 *                   host
	 * @param insightId  the id of the insight or project, for the log
	 * @param contextDir the folder to start in, which {@code reset} goes back to,
	 *                   or null for the root folder
	 */
	public CmdExecUtil(User user, String insightId, String contextDir) {
		if (user != null && SandboxSettings.chrootEnabled()) {
			SymlinkHelper chrootHelper = user.getUserSymlinkHelper();
			this.chrootFolderPath = chrootHelper.getUserChrootFolder();
			this.sandbox = SandboxFactory.of(chrootHelper, user);
		}
		this.insightId = insightId;
		if (contextDir == null) {
			contextDir = "/";
		}
		this.contextDir = contextDir.replace("\\", "/");
		this.workingDir = this.contextDir;
		classLogger.info("Insight id / Project {} set at working directory {}", insightId,
				Utility.cleanLogString(workingDir));
	}

	/**
	 * Converts a path inside the chroot to the path on the server, for file
	 * operations. Without a chroot the path is given back as it is.
	 *
	 * @param chrootRelativePath Path as it appears inside the chroot
	 * @return Actual system path for file operations
	 */
	private String chrootToSystemPath(String chrootRelativePath) {
		if (this.chrootFolderPath == null || this.chrootFolderPath.isEmpty()) {
			return chrootRelativePath;
		}

		// Ensure the path starts with /
		if (!chrootRelativePath.startsWith("/")) {
			chrootRelativePath = "/" + chrootRelativePath;
		}

		// Remove duplicate slashes and normalize
		String systemPath = this.chrootFolderPath + chrootRelativePath;
		systemPath = systemPath.replaceAll("/+", "/");
		return Utility.normalizePath(systemPath);
	}

	/**
	 * Tells whether a path inside the chroot is a directory that exists.
	 *
	 * @param chrootRelativePath Path relative to chroot
	 * @return whether the directory exists
	 */
	private boolean directoryExists(String chrootRelativePath) {
		String systemPath = chrootToSystemPath(chrootRelativePath);
		File dir = new File(systemPath);
		boolean exists = dir.exists() && dir.isDirectory();

		classLogger.debug("Directory check - chroot path: '{}', system path: '{}', exists: {}",
				Utility.cleanLogString(chrootRelativePath), Utility.cleanLogString(systemPath), exists);

		return exists;
	}

	/**
	 * Runs a command line in the working directory. {@code cd}, {@code pwd} and
	 * {@code reset} are answered here, without a shell, unless the sandbox keeps
	 * track of the directory itself. A line that joins several commands goes to the
	 * shell as a whole, and a {@code cd} in it counts for that line only.
	 *
	 * @param command the command line
	 * @return the output of the command or a sentence when it has none, the working
	 *         directory after {@code cd}, {@code pwd} and {@code reset}, or a
	 *         sentence that says the command failed when it could not be run
	 */
	public String executeCommand(String command) {
		if (this.sandbox.capabilities().ownsShellState()) {
			// The sandbox is the boundary and tracks the working
			// directory itself, so it gets the whole line, including
			// cd/pwd/reset, rather than the host-path logic below.
			ExecResult result = this.sandbox.exec(this.workingDir, command, EXEC_TIMEOUT_SECONDS);
			if (result.workingDir() != null) {
				this.workingDir = result.workingDir();
			}
			return result.output();
		}
		String output = null;
		try {
			if (command.equalsIgnoreCase("reset")) {
				this.workingDir = this.contextDir;
				output = this.workingDir;
			} else if (isSingleCommand(command, "cd")) {
				// remove the cd and then add to working dir
				String originalCommand = command;
				command = command.substring(2);
				command = command.trim();
				classLogger.debug("CD command processing: original='{}', after cd removal='{}'",
						Utility.cleanLogString(originalCommand), Utility.cleanLogString(command));

				// Remove quotes if present
				command = removeQuotes(command);
				classLogger.debug("CD command after quote removal: '{}'", Utility.cleanLogString(command));

				output = adjustWorkingDir(command);
			} else if (isSingleCommand(command, "pwd")) {
				output = this.workingDir;
			} else {
				// every other command goes to the shell
				String[] foutput = runCommand(command);
				String success = foutput[0];
				output = foutput[1];

				// If command succeeded but has no output, that's normal for many commands
				// (mkdir, rm, etc.)
				if (Boolean.parseBoolean(success) && (output == null || output.trim().isEmpty())) {
					output = "Command executed successfully";
				} else if (!Boolean.parseBoolean(success) && (output == null || output.trim().isEmpty())) {
					output = "Command failed with no output";
				}

				// Clean up output formatting if we have output
				if (output != null) {
					output = output.trim();
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to run a command in the working directory {}",
					Utility.cleanLogString(this.workingDir), e);
			output = "The command failed to run";
		}
		return output;
	}

	/**
	 * Tells whether a line is one command on its own, with or without arguments.
	 *
	 * @param command the command line
	 * @param name    the name of the command
	 * @return whether the line starts with that command and holds no other
	 */
	private static boolean isSingleCommand(String command, String name) {
		if (!command.startsWith(name)) {
			return false;
		}
		String arguments = command.substring(name.length());
		return (arguments.isEmpty() || Character.isWhitespace(arguments.charAt(0)))
				&& !COMMAND_SEPARATOR.matcher(arguments.trim()).find();
	}

	/**
	 * Takes the quotes around a text off, also when there are several pairs. Quotes
	 * inside the text stay.
	 *
	 * @param input the text, or null
	 * @return the text without the quotes around it
	 */
	private String removeQuotes(String input) {
		if (input == null || input.length() < 2) {
			return input;
		}

		String result = input.trim();

		// Keep removing outer quotes until no more are found
		boolean quotesRemoved;
		do {
			quotesRemoved = false;
			// Check for single quotes
			if (result.length() >= 2 && result.startsWith("'") && result.endsWith("'")) {
				result = result.substring(1, result.length() - 1);
				quotesRemoved = true;
			}
			// Check for double quotes
			if (result.length() >= 2 && result.startsWith("\"") && result.endsWith("\"")) {
				result = result.substring(1, result.length() - 1);
				quotesRemoved = true;
			}
		} while (quotesRemoved);

		return result;
	}

	/**
	 * Runs a shell command and tells whether it succeeded apart from what it wrote.
	 *
	 * @param command the command line
	 * @return whether the command succeeded, as {@code "true"} or {@code "false"},
	 *         and then its output
	 */
	public String[] executeCommandWithStatus(String command) {
		return runCommand(command);
	}

	/**
	 * Runs a command line in the sandbox, for at most {@link #EXEC_TIMEOUT_SECONDS}
	 * seconds, and takes over the working directory when the sandbox reports one.
	 *
	 * @param command the command line
	 * @return whether the command succeeded, as {@code "true"} or {@code "false"},
	 *         and then its output
	 */
	private String[] runCommand(String command) {
		ExecResult result = this.sandbox.exec(this.workingDir, command, EXEC_TIMEOUT_SECONDS);
		if (result.workingDir() != null) {
			this.workingDir = result.workingDir();
		}
		return new String[] { String.valueOf(result.success()), result.output() };
	}

	/**
	 * Changes the working directory for a {@code cd} command. When a directory on
	 * the way does not exist, the working directory stays as it was.
	 *
	 * @param command the path after {@code cd}, which starts with a slash for a
	 *                path from the root of the chroot
	 * @return the new working directory, or a sentence that says why it did not
	 *         change
	 */
	private String adjustWorkingDir(String command) {
		String currentWorkingDir = this.workingDir;

		classLogger.debug("Adjusting working dir - current: '{}', command: '{}', chroot: '{}'",
				Utility.cleanLogString(currentWorkingDir), Utility.cleanLogString(command), this.chrootFolderPath);

		// Handle absolute paths
		if (command.startsWith("/")) {
			if (directoryExists(command)) {
				this.workingDir = command;
				classLogger.debug("Set working dir to absolute path: {}", Utility.cleanLogString(this.workingDir));
				return this.workingDir;
			} else {
				this.workingDir = currentWorkingDir;
				return "Directory doesn't exist: " + command;
			}
		}

		// Handle relative paths
		String[] cdTokens = command.split("/");
		for (int tokenIndex = 0; tokenIndex < cdTokens.length; tokenIndex++) {
			String curToken = cdTokens[tokenIndex];

			// Skip empty tokens (from double slashes)
			if (curToken.isEmpty()) {
				continue;
			}

			if (curToken.equalsIgnoreCase("..")) {
				String[] workdirTokens = this.workingDir.split("/");
				// take out the last one
				int wdTokenLength = workdirTokens.length;
				if (wdTokenLength > 1) {
					String lastToken = workdirTokens[workdirTokens.length - 1];
					int lastIndex = workingDir.lastIndexOf("/" + lastToken);

					String newDir;
					if (lastIndex == 0 || workingDir.equals("/")) {
						// we are at or going to the root
						newDir = "/";
					} else {
						newDir = Utility.normalizePath(workingDir.substring(0, lastIndex));
					}

					if (directoryExists(newDir)) {
						this.workingDir = newDir;
						classLogger.debug("Moved up to directory: {}", Utility.cleanLogString(this.workingDir));
					} else {
						classLogger.debug("Cannot move up - directory doesn't exist: {}",
								Utility.cleanLogString(newDir));
					}
				} else {
					this.workingDir = currentWorkingDir;
					return "Directory levels doesn't match navigation. Cannot go up from root.";
				}
			} else if (curToken.equals(".")) {
				// Current directory, do nothing
				continue;
			} else {
				String newDir = null;
				if (!this.workingDir.endsWith("/")) {
					newDir = this.workingDir + "/" + curToken;
				} else {
					newDir = this.workingDir + curToken;
				}

				newDir = Utility.normalizePath(newDir);

				if (directoryExists(newDir)) {
					this.workingDir = newDir;
					classLogger.debug("Changed to directory: {}", Utility.cleanLogString(this.workingDir));
				} else {
					this.workingDir = currentWorkingDir;
					return "Directory doesn't exist: " + newDir;
				}
			}
		}

		classLogger.debug("Final working directory: {}", Utility.cleanLogString(this.workingDir));
		return this.workingDir;
	}

	public String getWorkingDir() {
		return this.workingDir;
	}

	public void setWorkingDir(String workingDir) {
		this.workingDir = workingDir;
	}

	/**
	 * Finds the working folder among the server's own files, for the work the
	 * server does itself on behalf of a typed command. The working folder is a path
	 * in the user's sandbox, so it counts only when the user may also change that
	 * folder on the server: it is in the app root of a project the user can edit,
	 * or in the insight's folder.
	 *
	 * @param user          the user who typed the command
	 * @param insightFolder the folder of the insight the command was typed in
	 * @return the folder with its links followed, or null when the server leaves
	 *         the command to the sandbox
	 */
	public Path findEditableServerFolder(User user, String insightFolder) {
		try {
			Path folder = Path.of(Utility.normalizePath(this.workingDir));
			ProjectFolder project = ProjectFolder.of(folder, Path.of(Utility.getBaseFolder()));
			Path root;
			if (project == null) {
				root = Path.of(Utility.normalizePath(insightFolder));
			} else if (SecurityProjectUtils.userCanEditProject(user, project.projectId())) {
				root = project.appRoot();
			} else {
				return null;
			}
			// a folder can be a link, so where it leads is what has to be in the root
			Path realFolder = folder.toRealPath();
			return realFolder.startsWith(root.toRealPath()) && Files.isDirectory(realFolder) ? realFolder : null;
		} catch (IOException e) {
			// a folder only the sandbox has
			classLogger.debug("The working folder {} is not on the server", Utility.cleanLogString(this.workingDir));
			return null;
		}
	}

}
