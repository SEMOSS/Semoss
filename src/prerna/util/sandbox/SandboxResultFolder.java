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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.om.ThreadStore;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.insight.InsightUtility;

/**
 * The folder where Java and a sandboxed worker hand each other files, such as a query's results.
 * With a sandbox on, the worker reaches only folders it was granted, and a user who can only view a
 * project gets a read-only snapshot of it, so a file written into the project after the snapshot is
 * never seen in the jail. This folder is under the insight cache, outside every project, and is
 * granted read-write to the user's sandbox, so a file written in it is seen at once and the worker
 * can delete it.
 */
public final class SandboxResultFolder {

	private static final Logger classLogger = LogManager.getLogger(SandboxResultFolder.class);

	/** Name of the folder, in a session's cache folder, that holds the handed-over files. */
	public static final String FOLDER_NAME = "_export";

	private SandboxResultFolder() {
	}

	/**
	 * Returns the folder for the user and insight, created and granted to the user's sandbox, or
	 * null when there is no sandbox ({@code CHROOT_ENABLE} is false) or no user, so the caller keeps
	 * the folder it always used.
	 *
	 * <p>The folder is the session's {@code <cache>/<session>/_export}. A request with no session on
	 * its thread, such as the JDBC CSV endpoint or a query from the Python worker, must not fall back
	 * to one folder every user shares, so it gets {@code <cache>/no-session-<insightId>/_export}.
	 *
	 * @param user      the user whose sandbox reads the file
	 * @param insightId the insight the request is for
	 * @return the folder, or null when the caller should use its own
	 */
	public static File forUser(User user, String insightId) {
		if (user == null || !Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE) + "")) {
			return null;
		}
		String sessionId = ThreadStore.getSessionId();
		String owner = sessionId != null ? InsightUtility.getFolderDirSessionId(sessionId)
				: "no-session-" + insightId;
		File folder = new File(
				Utility.normalizePath(Utility.getInsightCacheDir() + "/" + owner + "/" + FOLDER_NAME));
		folder.mkdirs();
		// asking again for a folder already granted does nothing
		if (!user.getSandbox().grantFolder(folder.getAbsolutePath())) {
			classLogger.warn("Could not give the user's sandbox the result folder {}", folder);
		}
		return folder;
	}
}
