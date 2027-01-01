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
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import org.apache.commons.lang3.StringUtils;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IEngine;
import prerna.engine.impl.json.JsonAPIEngine;
import prerna.engine.impl.storage.GoogleCloudStorageEngine;
import prerna.engine.impl.storage.LocalFileSystemStorageEngine;
import prerna.io.connector.secrets.SecretsUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * The rule for the settings of an engine that name a file of the server, such
 * as the file of a graph: the file is in the folder of the engine. Only an
 * admin can have an engine open any other file, since everyone with access to
 * the engine can read it. A project is held to the same rule for the database
 * of its insights.
 */
public final class SmssFileSettingsGuard {

	/** The start of an address that names a file */
	private static final String FILE_ADDRESS = "file:";

	private SmssFileSettingsGuard() {
	}

	/**
	 * Refuses the settings of a new engine or project when they have it open a file
	 * outside its folder and the user is not an admin. Call it before it opens.
	 *
	 * @param user        the signed in user
	 * @param type        the type of the engine, or the type of a project
	 * @param newSettings the settings in its smss file
	 * @throws IllegalArgumentException when the user cannot create it
	 */
	public static void requireUserCanCreate(User user, IEngine.CATALOG_TYPE type, Properties newSettings) {
		if (SecurityAdminUtils.userIsAdmin(user)) {
			return;
		}
		requireOneValueForEachSetting(newSettings);
		Properties settings = newSettings;
		// an engine adds the settings in the secret store to the ones in its file
		if (type != IEngine.CATALOG_TYPE.PROJECT) {
			settings = new CaseInsensitiveProperties(newSettings);
			settings.putAll(SecretsUtility.getEngineSettings(type, settings.getProperty(Constants.ENGINE),
					settings.getProperty(Constants.ENGINE_ALIAS)));
		}
		refuse(type, filesOutsideFolder(type, settings));
	}

	/**
	 * Refuses new settings for an engine or project when they have it open another
	 * file outside its folder than it does now, and the user is not an admin.
	 *
	 * @param user        the signed in user
	 * @param engine      the engine or project, with its settings as they are now
	 * @param newSettings the settings to save
	 * @throws IllegalArgumentException when the user cannot save the settings
	 */
	public static void requireUserCanSave(User user, IEngine engine, Properties newSettings) {
		if (SecurityAdminUtils.userIsAdmin(user)) {
			return;
		}
		requireOneValueForEachSetting(newSettings);
		Map<String, String> outside = filesOutsideFolder(engine.getCatalogType(), newSettings);
		// compared without the names, since an engine can keep the value of one setting
		// under another name once it is open
		outside.values().removeAll(filesOutsideFolder(engine.getCatalogType(), engine.getSmssProp()).values());
		refuse(engine.getCatalogType(), outside);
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
	 * Stops a save when any setting leads outside. Does nothing when there is none.
	 *
	 * @param type    the type of the engine, or the type of a project
	 * @param outside what each refused setting opens, by the name of the setting
	 * @throws IllegalArgumentException with the names of the settings, when there
	 *                                  is at least one
	 */
	private static void refuse(IEngine.CATALOG_TYPE type, Map<String, String> outside) {
		if (!outside.isEmpty()) {
			String what = type == IEngine.CATALOG_TYPE.PROJECT ? "a project" : "an engine";
			throw new IllegalArgumentException(
					"Only an admin can have " + what + " open a file outside its own folder, "
							+ "so these settings cannot be saved: " + String.join(", ", outside.keySet()));
		}
	}

	/**
	 * Finds the settings that have an engine or project open a file outside its
	 * folder.
	 *
	 * @param type           the type of the engine, or the type of a project
	 * @param engineSettings the settings, which are not changed
	 * @return the file of each such setting, by the name of the setting
	 */
	private static Map<String, String> filesOutsideFolder(IEngine.CATALOG_TYPE type, Properties engineSettings) {
		Map<String, String> outside = new TreeMap<>();
		if (type == IEngine.CATALOG_TYPE.PROJECT) {
			addFile(outside,
					EngineUtility.getSpecificEngineBaseFolder(type, engineSettings.getProperty(Constants.PROJECT),
							engineSettings.getProperty(Constants.PROJECT_ALIAS)),
					Constants.RDBMS_INSIGHTS, SmssUtilities.getInsightsRdbmsFile(engineSettings));
			return outside;
		}
		CaseInsensitiveProperties settings = new CaseInsensitiveProperties(engineSettings);
		String folder = EngineUtility.getSpecificEngineBaseFolder(type, settings.getProperty(Constants.ENGINE),
				settings.getProperty(Constants.ENGINE_ALIAS));

		addFile(outside, folder, Constants.TINKER_FILE, SmssUtilities.getTinkerFile(settings));
		addFile(outside, folder, AbstractDatabaseEngine.DATA_FILE, SmssUtilities.getDataFile(settings));
		addFile(outside, folder, Constants.RDF_FILE_PATH, toFile(settings.getProperty(Constants.RDF_FILE_PATH)));
		// one kind of RDF engine looks the name up in the folder, and another opens a
		// full path or an address as it is
		addFile(outside, folder, Constants.RDF_FILE_NAME, SmssUtilities.getRdfFile(settings));
		String rdfFile = settings.getProperty(Constants.RDF_FILE_NAME);
		if (rdfFile != null && (new File(rdfFile).isAbsolute() || isFileAddress(rdfFile))) {
			addFile(outside, folder, Constants.RDF_FILE_NAME, toFile(rdfFile));
		}
		String jsonFile = settings.getProperty(JsonAPIEngine.INPUT_URL);
		if (jsonFile != null && "file".equalsIgnoreCase(settings.getProperty(JsonAPIEngine.INPUT_TYPE))) {
			addFile(outside, folder, JsonAPIEngine.INPUT_URL,
					new File(Utility.getBaseFolder(), Utility.normalizePath(jsonFile)));
		}
		// the key of a service account is read from any file of the server
		for (String setting : List.of(GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_FILE_KEY,
				GoogleCloudStorageEngine.GCP_SERVICE_ACCOUNT_FILE_KEY)) {
			addFile(outside, folder, setting, toFile(StringUtils.trimToNull(settings.getProperty(setting))));
		}
		// for any other storage the prefix is a path in that storage
		if (LocalFileSystemStorageEngine.class.getName().equals(settings.getProperty(Constants.ENGINE_TYPE))) {
			addFile(outside, folder, LocalFileSystemStorageEngine.PATH_PREFIX,
					toFile(settings.getProperty(LocalFileSystemStorageEngine.PATH_PREFIX)));
			addFile(outside, folder, LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX,
					toFile(settings.getProperty(LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX)));
		}
		return outside;
	}

	/**
	 * Adds a setting when its file is outside the folder.
	 *
	 * @param outside the settings found so far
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
		return StringUtils.startsWithIgnoreCase(path, FILE_ADDRESS);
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
