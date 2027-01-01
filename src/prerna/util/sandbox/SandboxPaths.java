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
package prerna.util.sandbox;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.util.SymlinkHelper;

/**
 * Maps host paths for the user's sandboxed Python worker. Under a sandbox with
 * its own file system (nono) the worker cannot open a raw host path: the file
 * has to be deposited first and the script has to use the deposited path.
 * Everywhere else both methods return the host path unchanged.
 */
public final class SandboxPaths {

	private static final Logger classLogger = LogManager.getLogger(SandboxPaths.class);

	private SandboxPaths() {
		// static utility
	}

	/**
	 * The path to put in a script the user's Python worker runs.
	 *
	 * @param user     the user whose worker runs the script; null leaves the path
	 *                 as it is
	 * @param hostPath absolute host path of a file or folder, which may not exist
	 *                 yet (an output file)
	 * @param grant    true to deposit the folder (the file's parent) when the
	 *                 sandbox does not hold it yet
	 * @return the path the worker sees, or the host path when there is no sandbox
	 *         file system
	 */
	public static String toWorkerPath(User user, String hostPath, boolean grant) {
		if (hostPath == null || hostPath.isBlank()) {
			return hostPath;
		}
		ISandbox sandbox = syncingSandbox(user);
		if (sandbox == null) {
			return hostPath;
		}
		String path = hostPath.replace('\\', '/');
		// grants made before the worker exists are only deposited when it starts, so
		// start it first
		user.getPythonSocketClient(true);
		// files that are newer on the host go in first
		SandboxTransporter transporter = transporterOf(user);
		if (transporter != null) {
			transporter.refreshFromHost();
		}
		String resolved = sandbox.resolvePath(path).replace('\\', '/');
		if (grant && resolved.equals(path)) {
			File file = new File(path);
			File folder = file.isDirectory() ? file : file.getAbsoluteFile().getParentFile();
			if (folder != null && folder.isDirectory() && sandbox.grantFolder(folder.getAbsolutePath())) {
				resolved = sandbox.resolvePath(path).replace('\\', '/');
			}
		}
		return resolved;
	}

	/**
	 * Makes the host file hold what the worker wrote, for Java code that reads it
	 * afterwards. A file outside the synced project, room and user folders (such as
	 * the insight cache) exists only in the sandbox copy until it is copied here.
	 *
	 * <p>
	 * A symbolic link the worker left in place of the file is deleted rather than
	 * followed.
	 * </p>
	 *
	 * @param user     the user whose worker wrote the file
	 * @param hostPath the host path the script was given through
	 *                 {@link #toWorkerPath}
	 * @return the host file; it may still not exist when the worker did not write
	 *         it
	 */
	public static File pullFromWorker(User user, String hostPath) {
		File host = new File(hostPath);
		try {
			if (Files.isSymbolicLink(host.toPath())) {
				classLogger.warn("Deleted the link a worker left in place of the file {}", host);
				Files.delete(host.toPath());
			}
			SandboxTransporter transporter = syncingSandbox(user) == null ? null : transporterOf(user);
			if (transporter != null) {
				transporter.fetchFile(hostPath);
			}
		} catch (IOException e) {
			classLogger.warn("Could not take the file {} from the worker", host, e);
		}
		return host;
	}

	/** The user's sandbox when it keeps its own copies of files, else null. */
	private static ISandbox syncingSandbox(User user) {
		if (user == null || !SandboxSettings.chrootEnabled() || user.getUserSymlinkHelper() == null) {
			return null;
		}
		ISandbox sandbox = user.getSandbox();
		return sandbox != null && sandbox.capabilities().needsSync() ? sandbox : null;
	}

	/** The transporter of the user's worker, or null when none is running yet. */
	private static SandboxTransporter transporterOf(User user) {
		SymlinkHelper helper = user.getUserSymlinkHelper();
		return helper == null ? null : helper.getTransporter();
	}

}
