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
package prerna.engine.impl;

import java.io.File;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IEngine;
import prerna.engine.impl.json.JsonAPIEngine;
import prerna.engine.impl.rdbms.MultiRDBMSNativeEngine;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.storage.GoogleCloudStorageEngine;
import prerna.engine.impl.storage.LocalFileSystemStorageEngine;
import prerna.io.connector.secrets.SecretsUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.sql.CallerJdbcUrl;
import prerna.util.sql.H2FileCheck;

/**
 * The rule for the settings of an engine that name a file of the server, such
 * as the URL of an H2 database or the file of a graph: the file is in the
 * folder of the engine, whoever saves the settings. That folder is the one that
 * goes to the cloud storage, so the engine opens with the same file on every
 * server. A project is held to the same rule for the database of its insights.
 * <p>
 * An admin can also save settings that run code when the engine connects, or
 * that use other files of the server by design, which are the folder of a local
 * storage and the key of a service account. An H2 file can hold code that runs
 * as soon as it opens, so a user who is not an admin can only bring one that
 * holds nothing but data.
 * </p>
 */
public final class SmssFileSettingsGuard {

	/** The start of an address that names a file */
	private static final String FILE_ADDRESS = "file:";

	/**
	 * The result of going through the settings. The two maps go from the name of a
	 * setting to the file or URL in it, such as {@code TINKER_FILE} to
	 * {@code /data/sales.tg}. A setting that everyone can save is in neither.
	 *
	 * @param refused        the settings that no one can save, since they open a
	 *                       file outside the folder of the engine or project, or an
	 *                       H2 database in its assets
	 * @param adminOnly      the settings that only an admin can save, such as a URL
	 *                       that runs SQL when it connects
	 * @param h2FilesToCheck the H2 databases in the right folder, which still have
	 *                       to be checked for code
	 */
	private record CheckResult(Map<String, String> refused, Map<String, String> adminOnly, Set<File> h2FilesToCheck) {
	}

	private SmssFileSettingsGuard() {
	}

	/**
	 * Refuses the settings of a new engine or project when they have it open a file
	 * outside its folder, or when only an admin can save them and the user is not
	 * one. Call it before it opens. An upload also needs
	 * {@link #requireUserCanOpenUpload}.
	 *
	 * @param user        the signed in user
	 * @param type        the type of the engine, or the type of a project
	 * @param newSettings the settings in its smss file
	 * @throws IllegalArgumentException when the user cannot create it
	 */
	public static void requireUserCanCreate(User user, IEngine.CATALOG_TYPE type, Properties newSettings) {
		requireOneValueForEachSetting(newSettings);
		throwIfRefused(user, type, checkSettings(type, withSecretStore(type, newSettings)));
	}

	/**
	 * Refuses an uploaded engine or project that brings an H2 file with code in it,
	 * unless the user is an admin. Call it when its files are in its folder, where
	 * the user cannot change them, and before it opens.
	 *
	 * @param user            the signed in user
	 * @param type            the type of the engine, or the type of a project
	 * @param checkedSettings the settings that {@link #requireUserCanCreate}
	 *                        accepted
	 * @param smssFile        the smss file that it opens with
	 * @throws IllegalArgumentException when the user cannot open it, or the smss
	 *                                  file holds other settings
	 */
	public static void requireUserCanOpenUpload(User user, IEngine.CATALOG_TYPE type, Properties checkedSettings,
			File smssFile) {
		// a zip can hold several smss files, and a user can change an unzipped one
		if (!checkedSettings.equals(Utility.loadProperties(smssFile))) {
			throw new IllegalArgumentException(
					"The smss file " + smssFile.getName() + " is not the one that was checked for this upload");
		}
		requireOnlyData(user, checkSettings(type, withSecretStore(type, checkedSettings)).h2FilesToCheck());
	}

	/**
	 * Refuses new settings for an engine or project when they have it open another
	 * file outside its folder than it does now. A user who is not an admin also
	 * cannot add what only an admin can save, or move it to another file with code
	 * in it.
	 *
	 * @param user        the signed in user
	 * @param engine      the engine or project, with its settings as they are now
	 * @param newSettings the settings to save
	 * @throws IllegalArgumentException when the user cannot save the settings
	 */
	public static void requireUserCanSave(User user, IEngine engine, Properties newSettings) {
		requireOneValueForEachSetting(newSettings);
		CheckResult next = checkSettings(engine.getCatalogType(), newSettings);
		CheckResult now = checkSettings(engine.getCatalogType(), engine.getSmssProp());
		// compared without the names, since an engine can keep the value of one setting
		// under another name once it is open
		next.refused().values().removeAll(now.refused().values());
		next.adminOnly().values().removeAll(now.adminOnly().values());
		throwIfRefused(user, engine.getCatalogType(), next);
		// a file that the engine has open stays as it is, and cannot be read here
		next.h2FilesToCheck().removeAll(now.h2FilesToCheck());
		requireOnlyData(user, next.h2FilesToCheck());
	}

	/**
	 * Adds the settings in the secret store, which an engine reads next to the ones
	 * in its file.
	 *
	 * @param type     the type of the engine, or the type of a project
	 * @param settings the settings in the file, which are not changed
	 * @return all the settings, which for a project are the ones in the file
	 */
	private static Properties withSecretStore(IEngine.CATALOG_TYPE type, Properties settings) {
		if (type == IEngine.CATALOG_TYPE.PROJECT) {
			return settings;
		}
		Properties all = new CaseInsensitiveProperties(settings);
		all.putAll(SecretsUtility.getEngineSettings(type, all.getProperty(Constants.ENGINE),
				all.getProperty(Constants.ENGINE_ALIAS)));
		return all;
	}

	/**
	 * Refuses H2 files that can run code when they are opened, unless the user is
	 * an admin.
	 *
	 * @param user    the signed in user
	 * @param h2Files the files, where H2 makes each one that does not exist
	 * @throws IllegalArgumentException when the user cannot open one of them
	 */
	private static void requireOnlyData(User user, Set<File> h2Files) {
		for (File file : h2Files) {
			if (file.exists()) {
				H2FileCheck.requireUserCanOpen(user, file);
			}
		}
	}

	/**
	 * Refuses settings that hold two values for one name, written in a different
	 * case. An engine reads a name in any case, so only one of the values would be
	 * checked and the engine could open with the other.
	 *
	 * @param settings the settings to save
	 * @throws IllegalArgumentException when a name has two values
	 */
	private static void requireOneValueForEachSetting(Properties settings) {
		CaseInsensitiveProperties byName = new CaseInsensitiveProperties(settings);
		for (String name : settings.stringPropertyNames()) {
			if (!settings.getProperty(name).equals(byName.getProperty(name))) {
				throw new IllegalArgumentException("The setting " + name + " can have only one value");
			}
		}
	}

	/**
	 * Stops the save when a setting is one that no one can save, or one that only
	 * an admin can save and the user is not an admin.
	 *
	 * @param user   the signed in user
	 * @param type   the type of the engine, or the type of a project
	 * @param result what the check of the settings found
	 * @throws IllegalArgumentException with the names of the settings that cannot
	 *                                  be saved
	 */
	private static void throwIfRefused(User user, IEngine.CATALOG_TYPE type, CheckResult result) {
		if (!result.refused().isEmpty()) {
			String what = type == IEngine.CATALOG_TYPE.PROJECT ? "A project" : "An engine";
			throw new IllegalArgumentException(
					what + " can only open files in its own folder, and no H2 database in its assets, "
							+ "so these settings cannot be saved: " + String.join(", ", result.refused().keySet()));
		}
		if (!result.adminOnly().isEmpty() && !SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException(
					"Only an admin can have an engine run code when it connects or use other files of the server, "
							+ "so these settings cannot be saved: " + String.join(", ", result.adminOnly().keySet()));
		}
	}

	/**
	 * Goes through the settings of an engine or project that name a file or a
	 * database, and sorts out the ones that not everyone can save.
	 *
	 * @param type           the type of the engine, or the type of a project
	 * @param engineSettings the settings, which are not changed
	 * @return the result, in collections that the caller can change
	 */
	private static CheckResult checkSettings(IEngine.CATALOG_TYPE type, Properties engineSettings) {
		Map<String, String> refused = new TreeMap<>();
		CheckResult result = new CheckResult(refused, new TreeMap<>(), new HashSet<>());
		if (type == IEngine.CATALOG_TYPE.PROJECT) {
			String folder = EngineUtility.getSpecificEngineBaseFolder(type,
					engineSettings.getProperty(Constants.PROJECT), engineSettings.getProperty(Constants.PROJECT_ALIAS));
			File insights = SmssUtilities.getInsightsRdbmsFile(engineSettings);
			addFile(refused, folder, Constants.RDBMS_INSIGHTS, insights);
			if (insights != null && insights.getName().endsWith(CallerJdbcUrl.H2_FILE_SUFFIX)) {
				addH2File(result, folder, Constants.RDBMS_INSIGHTS, insights.getPath(), insights);
			}
			return result;
		}
		CaseInsensitiveProperties settings = new CaseInsensitiveProperties(engineSettings);
		String folder = EngineUtility.getSpecificEngineBaseFolder(type, settings.getProperty(Constants.ENGINE),
				settings.getProperty(Constants.ENGINE_ALIAS));

		addDatabase(result, folder, "", settings);
		// the settings of several databases in one engine, told apart by a prefix
		if (settings.getProperty(MultiRDBMSNativeEngine.CONNECTIONS_TO_FILL) != null) {
			addDatabase(result, folder, MultiRDBMSNativeEngine.SETUP_PREFIX,
					MultiRDBMSNativeEngine.getSettingsWithPrefix(settings, MultiRDBMSNativeEngine.SETUP_PREFIX));
			MultiRDBMSNativeEngine.getContextSettings(settings)
					.forEach((prefix, context) -> addDatabase(result, folder, prefix + "_", context));
		}

		addFile(refused, folder, Constants.TINKER_FILE, SmssUtilities.getTinkerFile(settings));
		addFile(refused, folder, AbstractDatabaseEngine.DATA_FILE, SmssUtilities.getDataFile(settings));
		addFile(refused, folder, Constants.RDF_FILE_PATH, toFile(settings.getProperty(Constants.RDF_FILE_PATH)));
		// one kind of RDF engine looks the name up in the folder, and another opens a
		// full path or an address as it is
		addFile(refused, folder, Constants.RDF_FILE_NAME, SmssUtilities.getRdfFile(settings));
		String rdfFile = settings.getProperty(Constants.RDF_FILE_NAME);
		if (rdfFile != null && (new File(rdfFile).isAbsolute() || isFileAddress(rdfFile))) {
			addFile(refused, folder, Constants.RDF_FILE_NAME, toFile(rdfFile));
		}
		String jsonFile = settings.getProperty(JsonAPIEngine.INPUT_URL);
		if (jsonFile != null && "file".equalsIgnoreCase(settings.getProperty(JsonAPIEngine.INPUT_TYPE))) {
			addFile(refused, folder, JsonAPIEngine.INPUT_URL,
					new File(Utility.getBaseFolder(), Utility.normalizePath(jsonFile)));
		}
		// the key of a service account can be a file that is mounted for the server
		for (String setting : List.of(GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_FILE_KEY,
				GoogleCloudStorageEngine.GCP_SERVICE_ACCOUNT_FILE_KEY)) {
			addFile(result.adminOnly(), folder, setting, toFile(StringUtils.trimToNull(settings.getProperty(setting))));
		}
		// a local storage is for a folder of the server. For any other storage the
		// prefix is a path in that storage
		if (LocalFileSystemStorageEngine.class.getName().equals(settings.getProperty(Constants.ENGINE_TYPE))) {
			addFile(result.adminOnly(), folder, LocalFileSystemStorageEngine.PATH_PREFIX,
					toFile(settings.getProperty(LocalFileSystemStorageEngine.PATH_PREFIX)));
			addFile(result.adminOnly(), folder, LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX,
					toFile(settings.getProperty(LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX)));
		}
		return result;
	}

	/**
	 * Sorts the URL of a relational database: no one can save it, only an admin
	 * can, or its H2 file still has to be checked. The URL is the one the engine
	 * works out from the settings, which can hold it whole or in parts.
	 *
	 * @param result   what was found so far, which this adds to
	 * @param folder   the folder of the engine
	 * @param prefix   what the names of the settings of this database start with
	 * @param settings the settings of this database, without the prefix
	 */
	private static void addDatabase(CheckResult result, String folder, String prefix, Properties settings) {
		String setting = prefix + Constants.CONNECTION_URL;
		String url = RDBMSNativeEngine.getConnectionUrl(settings, settings.getProperty(Constants.ENGINE),
				settings.getProperty(Constants.ENGINE_ALIAS));
		if (CallerJdbcUrl.opensFileOutside(url, folder)) {
			result.refused().put(setting, url);
			return;
		}
		File h2File = CallerJdbcUrl.getH2File(url);
		if (h2File != null) {
			addH2File(result, folder, setting, url, h2File);
		}
		try {
			CallerJdbcUrl.requireDatabaseServerOrFileIn(url, folder);
			if (h2File == null && CallerJdbcUrl.opensFileThatCanHoldCode(url)) {
				// a Derby database, which cannot be checked for code
				result.adminOnly().put(setting, url);
			}
		} catch (IllegalArgumentException e) {
			// the database is in memory, or a setting runs code or uses other files
			result.adminOnly().put(setting, url);
		}
	}

	/**
	 * Adds the H2 file that a setting opens to the ones to check. No one can save a
	 * setting with a file in the assets, since users can change it at any time.
	 *
	 * @param result  what was found so far, which this adds to
	 * @param folder  the folder of the engine or project
	 * @param setting the name of the setting
	 * @param value   the file or URL in the setting
	 * @param file    the file on the disk
	 */
	private static void addH2File(CheckResult result, String folder, String setting, String value, File file) {
		if (Utility.isFullPathInFolder(folder + "/" + Constants.APP_ROOT_FOLDER, file.getPath())) {
			result.refused().put(setting, value);
		} else {
			result.h2FilesToCheck().add(file);
		}
	}

	/**
	 * Adds a setting when its file is outside the folder.
	 *
	 * @param outside the settings found so far, which this adds to
	 * @param folder  the folder of the engine or project
	 * @param setting the name of the setting
	 * @param file    the file the setting opens, or null when it names none
	 */
	private static void addFile(Map<String, String> outside, String folder, String setting, File file) {
		if (file != null && !Utility.isFullPathInFolder(folder, file.getPath())) {
			outside.put(setting, file.getPath());
		}
	}

	/**
	 * Checks whether a setting names its file as a {@code file:} address and not as
	 * a path.
	 *
	 * @param path the value of the setting
	 * @return whether it starts like such an address, in any case
	 */
	private static boolean isFileAddress(String path) {
		return Strings.CI.startsWith(path, FILE_ADDRESS);
	}

	/**
	 * Turns the value of a setting into the file it opens.
	 *
	 * @param path a path or a {@code file:} address, or null
	 * @return the file, or null for none
	 */
	private static File toFile(String path) {
		if (path == null) {
			return null;
		}
		return new File(isFileAddress(path) ? path.substring(FILE_ADDRESS.length()) : path);
	}
}
