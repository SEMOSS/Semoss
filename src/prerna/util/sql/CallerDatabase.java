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
package prerna.util.sql;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;

/**
 * A database that a caller connects to for the length of one call, such as to
 * list its tables. It is a database server, or a file in the folder of the
 * insight.
 * <p>
 * An H2 file is opened from a copy that only the server can reach. The copy is
 * checked by {@link H2FileCheck}, and the user cannot change it between the
 * check and the connection. Closing this deletes the copy, so close the
 * connection first.
 * </p>
 */
public final class CallerDatabase implements AutoCloseable {

	private static final Logger classLogger = LogManager.getLogger(CallerDatabase.class);

	private final String url;
	private final File copyFolder;

	/**
	 * Checks the URL that a caller wrote, and makes the copy of an H2 file.
	 *
	 * @param user          the signed in user
	 * @param folder        the folder of the insight
	 * @param connectionUrl the full JDBC URL
	 * @throws IllegalArgumentException when the user cannot open the connection
	 */
	public CallerDatabase(User user, String folder, String connectionUrl) {
		CallerJdbcUrl.requireDatabaseServerOrFileIn(connectionUrl, folder);
		if (!CallerJdbcUrl.opensFileThatCanHoldCode(connectionUrl) || SecurityAdminUtils.userIsAdmin(user)) {
			this.url = connectionUrl;
			this.copyFolder = null;
			return;
		}

		File copies = null;
		String copyUrl = null;
		try {
			File newFolder = Files.createTempDirectory("caller-database-").toFile();
			copies = newFolder;
			copyUrl = CallerJdbcUrl.withFile(connectionUrl, file -> copyToOpen(user, file, newFolder));
		} catch (IOException e) {
			classLogger.error("Could not make a folder for the copy of a database file", e);
			throw new IllegalStateException("The database file could not be opened", e);
		} finally {
			if (copyUrl == null) {
				FileUtils.deleteQuietly(copies);
			}
		}
		this.url = copyUrl;
		this.copyFolder = copies;
	}

	/**
	 * Copies a database file and checks the copy.
	 *
	 * @param user   the signed in user
	 * @param file   the path of the file
	 * @param folder the folder for the copy
	 * @return the path of the copy
	 * @throws IllegalArgumentException when the user cannot open the file
	 */
	private static String copyToOpen(User user, String file, File folder) {
		// a Derby database is a folder, which cannot be checked for code
		if (!Strings.CS.endsWith(file, CallerJdbcUrl.H2_FILE_SUFFIX)) {
			throw new IllegalArgumentException(
					"Only an admin can open a Derby database, since it can run code on the server");
		}
		Path original = Path.of(file);
		if (!Files.isRegularFile(original)) {
			throw new IllegalArgumentException("The connection does not name a database file in the insight folder");
		}
		File copy = new File(folder, "database" + CallerJdbcUrl.H2_FILE_SUFFIX);
		try {
			Files.copy(original, copy.toPath());
		} catch (IOException e) {
			classLogger.error("Could not copy a database file", e);
			throw new IllegalStateException("The database file could not be opened", e);
		}
		H2FileCheck.requireUserCanOpen(user, copy);
		return copy.getPath().replace('\\', '/');
	}

	/**
	 * Gives the URL to connect to.
	 *
	 * @return the URL of the caller, which names the copy when there is one
	 */
	public String url() {
		return this.url;
	}

	/**
	 * Deletes the copy of the file.
	 */
	@Override
	public void close() {
		FileUtils.deleteQuietly(this.copyFolder);
	}
}
