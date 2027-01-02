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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;

import prerna.auth.AccessPermissionEnum;
import prerna.engine.api.IEngine;
import prerna.engine.impl.pipeline.EngineAccessGuard;
import prerna.om.FileReference;
import prerna.om.Insight;
import prerna.poi.main.helper.CSVFileHelper;
import prerna.project.api.IProject;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.git.ProjectSpace;

/**
 * Reads the inputs that the upload reactors share, such as the file, the table,
 * the metamodel and the type of each column, and turns the path of a file into
 * the one on disk.
 */
public final class UploadInputUtility {

	private static final Logger classLogger = LogManager.getLogger(UploadInputUtility.class);

	/** The start of a path that names the root of the space itself. */
	private static final Pattern INSIGHT_FOLDER_PREFIX = Pattern.compile("^/*INSIGHT_FOLDER(?=/|$)");

	public static final String ENGINE = ReactorKeysEnum.ENGINE.getKey();
	public static final String CATALOG_NAME = ReactorKeysEnum.CATALOG_NAME.getKey();
	public static final String DATABASE = ReactorKeysEnum.DATABASE.getKey();
	public static final String PROJECT = ReactorKeysEnum.PROJECT.getKey();
	public static final String FILE_PATH = ReactorKeysEnum.FILE_PATH.getKey();
	public static final String SPACE = ReactorKeysEnum.SPACE.getKey();
	public static final String TABLE_NAME = ReactorKeysEnum.TABLE.getKey();
	public static final String TABLE_NAMES = ReactorKeysEnum.TABLES.getKey();
	public static final String UNIQUE_COLUMN = ReactorKeysEnum.UNIQUE_COLUMN.getKey();
	public static final String ADD_TO_EXISTING = ReactorKeysEnum.EXISTING.getKey();
	public static final String CLEAN_STRING_VALUES = ReactorKeysEnum.CLEAN.getKey();
	public static final String REMOVE_DUPLICATE_ROWS = ReactorKeysEnum.DEDUPLICATE.getKey();
	public static final String REPLACE_EXISTING = ReactorKeysEnum.REPLACE.getKey();
	/**
	 * The metamodel with the tables, their properties and the relations.
	 *
	 * @deprecated use {@link #METAMODEL_ADDITIONS}, which also has the types of the
	 *             columns
	 */
	@Deprecated
	public static final String METAMODEL = ReactorKeysEnum.METAMODEL.getKey();
	/** The tables to make, as {@code {tableName:{columnName:columnType}}} */
	public static final String METAMODEL_ADDITIONS = ReactorKeysEnum.METAMODEL_ADDITIONS.getKey();
	public static final String END_ROW = ReactorKeysEnum.END_ROW.getKey();
	public static final String START_ROW = ReactorKeysEnum.START_ROW.getKey();
	public static final String PROP_FILE = "propFile";
	public static final String CUSTOM_BASE_URI = "customBaseURI";
	public static final String CREATE_INDEX = ReactorKeysEnum.CREATE_INDEX.getKey();
	public static final String ROW_COUNT = ReactorKeysEnum.ROW_COUNT.getKey();
	/** Whether to make a project together with the database */
	public static final String CREATE_PROJECT = "createProject";
	// these three have one format for a text file and another for an Excel file
	public static final String DATA_TYPE_MAP = ReactorKeysEnum.DATA_TYPE_MAP.getKey();
	public static final String ADDITIONAL_DATA_TYPES = ReactorKeysEnum.ADDITIONAL_DATA_TYPES.getKey();
	public static final String NEW_HEADERS = ReactorKeysEnum.NEW_HEADER_NAMES.getKey();

	// additional metadata fields on OWL
	public static final String DESCRIPTION_MAP = "descriptionMap";
	public static final String LOGICAL_NAMES_MAP = "logicalNamesMap";

	// defaults
	public static final int START_ROW_INT = 2;
	public static final int END_ROW_INT = 2_000_000_000;
	public static final String SEMOSS_URI = DIHelper.getInstance().getProperty(Constants.SEMOSS_URI);

	// only applies for "csv" uploading - doesn't need to be ","
	public static final String DELIMITER = ReactorKeysEnum.DELIMITER.getKey();

	/**
	 * Finds the id or name of the engine an upload is for, from the engine input or
	 * else the database input. The result of an earlier upload can be passed as
	 * well, and its id is used then.
	 *
	 * @param store        the inputs of the reactor
	 * @param defaultValue what to return when neither input is there
	 * @return the id or name, or the default
	 */
	public static String getEngineNameOrId(NounStore store, String defaultValue) {
		String[] keysToTest = new String[] { ENGINE, DATABASE };
		for (String key : keysToTest) {
			GenRowStruct grs = store.getGenRowStruct(key);
			if (grs != null && !grs.isEmpty()) {
				NounMetadata noun = grs.getNoun(0);
				if (noun.getNounType() == PixelDataType.UPLOAD_RETURN_MAP) {
					Map<String, Object> uploadMap = (Map<String, Object>) noun.getValue();
					if (uploadMap.get("engine_id") != null) {
						return uploadMap.get("engine_id").toString();
					}
					// the result of a database upload names the id this way
					else if (uploadMap.get("database_id") != null) {
						return uploadMap.get("database_id").toString();
					}
				}
				return noun.getValue().toString();
			}
		}
		return defaultValue;
	}

	/**
	 * Finds the id or name of the project an upload is for. The result of an
	 * earlier upload can be passed as well, and its project id is used then.
	 *
	 * @param store the inputs of the reactor
	 * @return the id or name
	 * @throws IllegalArgumentException when no project was sent, or the result of
	 *                                  the earlier upload names none
	 */
	public static String getProjectNameOrId(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(PROJECT);
		if (grs == null || grs.isEmpty()) {
			throw new IllegalArgumentException("Must define the new project id or name using key " + PROJECT);
		}

		NounMetadata noun = grs.getNoun(0);
		if (noun.getNounType() == PixelDataType.UPLOAD_RETURN_MAP) {
			Map<String, Object> uploadMap = (Map<String, Object>) noun.getValue();
			if (uploadMap.get("project_id") == null) {
				throw new IllegalArgumentException("Must define the new project id or name using key " + PROJECT);
			}
			return uploadMap.get("project_id").toString();
		}
		return noun.getValue().toString();
	}

	/**
	 * Finds the file to read, from a file download or a file reference that another
	 * reactor passed on, or else from the file path input.
	 *
	 * @param store   the inputs of the reactor
	 * @param insight the insight the caller works in
	 * @return the path of the file, which may not exist
	 * @throws IllegalArgumentException when no path was sent, the user may not use
	 *                                  the space, or the path leads out of it
	 */
	public static String getExtendedFilePath(NounStore store, Insight insight) {
		// did a file download get piped into this reactor?
		{
			GenRowStruct grs = store.getGenRowStruct(PixelDataType.CONST_STRING.toString());
			if (grs != null) {
				for (int i = 0; i < grs.size(); i++) {
					NounMetadata noun = grs.getNoun(i);
					if (noun.getOpType().contains(PixelOperationType.FILE_DOWNLOAD)) {
						return insight.getExportFileLocation((String) noun.getValue());
					}
				}
			}
		}
		// did a file reference get piped into this reactor?
		{
			GenRowStruct grs = store.getGenRowStruct(PixelDataType.FILE_REFERENCE.toString());
			if (grs != null) {
				FileReference fileRef = (FileReference) grs.getNoun(0).getValue();
				return UploadInputUtility.getFilePath(insight, fileRef);
			}
		}

		// TODO: should look at adding the above into this method in general
		return UploadInputUtility.getFilePath(store, insight);
	}

	/**
	 * Finds the file or folder that the file path input names for a reactor to
	 * read, as {@link #getFilePath(Insight, String, String)} does.
	 *
	 * @param store   the inputs, which can name the space with {@link #SPACE}
	 * @param insight the insight the caller works in
	 * @return the path of the file or folder, which may not exist
	 * @throws IllegalArgumentException when no path was sent, the user may not use
	 *                                  the space, or the path leads out of it
	 */
	public static String getFilePath(NounStore store, Insight insight) {
		return getFilePath(store, insight, FILE_PATH);
	}

	/**
	 * Finds the file or folder the inputs of a reactor name for it to read, as
	 * {@link #getFilePath(Insight, String, String)} does.
	 *
	 * @param store     the inputs, which can name the space with {@link #SPACE}
	 * @param insight   the insight the caller works in
	 * @param keyToGrab the input that holds the path
	 * @return the path of the file or folder, which may not exist
	 * @throws IllegalArgumentException when no path was sent, the user may not use
	 *                                  the space, or the path leads out of it
	 */
	public static String getFilePath(NounStore store, Insight insight, String keyToGrab) {
		return getFilePath(store, insight, keyToGrab, false);
	}

	/**
	 * Finds the file or folder the inputs of a reactor name for it to read or
	 * write, as {@link #getFilePath(Insight, String, String, boolean)} does.
	 *
	 * @param store         the inputs, which can name the space with {@link #SPACE}
	 * @param insight       the insight the caller works in
	 * @param keyToGrab     the input that holds the path
	 * @param writesToSpace whether the reactor writes at the path
	 * @return the path of the file or folder, which may not exist
	 * @throws IllegalArgumentException when no path was sent, the user may not use
	 *                                  the space, or the path leads out of it
	 */
	public static String getFilePath(NounStore store, Insight insight, String keyToGrab, boolean writesToSpace) {
		GenRowStruct fileGrs = store.getGenRowStruct(keyToGrab);
		if (fileGrs == null || fileGrs.isEmpty()) {
			throw new IllegalArgumentException(
					"Must pass in the relative file path as " + keyToGrab + "=[\"input_path\"]");
		}
		String fileLocation = fileGrs.get(0).toString();

		String space = null;
		GenRowStruct spaceGrs = store.getGenRowStruct(SPACE);
		// grabbing the space
		// and using the asset utility to get the location
		if (spaceGrs != null && !spaceGrs.isEmpty()) {
			space = spaceGrs.get(0).toString();
		}

		return getFilePath(insight, fileLocation, space, writesToSpace);
	}

	/**
	 * Finds the file a file reference names, as
	 * {@link #getFilePath(Insight, String, String)} does.
	 *
	 * @param in      the insight the caller works in
	 * @param fileRef the file and the space it is in
	 * @return the path of the file, which may not exist
	 * @throws IllegalArgumentException when the user may not use the space, or the
	 *                                  path leads out of it
	 */
	public static String getFilePath(Insight in, FileReference fileRef) {
		return getFilePath(in, fileRef.getFilePath(), fileRef.getSpace());
	}

	/**
	 * Finds the file or folder a caller names, to read it, as
	 * {@link #getFilePath(Insight, String, String, boolean)} does.
	 *
	 * @param in           the insight the caller works in
	 * @param fileLocation the path in the space
	 * @param space        the space, or null or blank for the insight
	 * @return the path of the file or folder, which may not exist
	 * @throws IllegalArgumentException when the user may not use the space, or the
	 *                                  path leads out of it
	 */
	public static String getFilePath(Insight in, String fileLocation, String space) {
		return getFilePath(in, fileLocation, space, false);
	}

	/**
	 * Finds the file or folder a caller names in the space the caller names. A
	 * leading slash is the root of the space. In a project the path is read from
	 * its assets folder when it exists there, and otherwise from its app root.
	 *
	 * <p>
	 * Reading a project needs view permission on it, and writing needs edit
	 * permission. The user can have it, or the project can give it to the app whose
	 * custom code is calling or the agent that is running. The insight takes files
	 * from anyone who can run it, as it takes their exports.
	 * </p>
	 *
	 * @param in            the insight the caller works in
	 * @param fileLocation  the path in the space, which can start with
	 *                      {@code INSIGHT_FOLDER} for the space itself
	 * @param space         the insight, the assets of the user or a project id, or
	 *                      null or blank for the insight
	 * @param writesToSpace whether the caller writes at the path
	 * @return the path of the file or folder, which may not exist
	 * @throws IllegalArgumentException when the user may not use the space, or the
	 *                                  path leads out of it, also through a
	 *                                  symbolic link
	 */
	public static String getFilePath(Insight in, String fileLocation, String space, boolean writesToSpace) {
		String relative = INSIGHT_FOLDER_PREFIX.matcher(fileLocation.trim().replace("\\", "/")).replaceFirst("");
		// viewers can read a space, and its git data holds every branch
		AssetUtility.checkReadPath(relative);

		String spaceFolder;
		if (AssetUtility.isProject(space) && ProjectSpace.parse(space).branch() != null) {
			// also checks that the user can edit the project, as only editors reach a
			// branch
			spaceFolder = AssetUtility.getRootFolderPath(in, space, true);
			File asset = Utility.fileInFolder(
					spaceFolder + "/" + Constants.VERSION_FOLDER + "/" + Constants.ASSETS_FOLDER, relative);
			if (asset.exists()) {
				return asset.getPath().replace("\\", "/");
			}
		} else if (AssetUtility.isProject(space)) {
			// the permission comes before a look at what is in the project
			EngineAccessGuard.requireProjectPermission(space,
					writesToSpace ? AccessPermissionEnum.EDIT : AccessPermissionEnum.READ_ONLY);
			IProject project = Utility.getProject(space);
			spaceFolder = AssetUtility.getProjectAppRootFolder(project.getProjectName(), space);
			// a path in a project can leave out the folders above its assets
			String assetsFolder = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
					project.getProjectId(), project.getProjectName());
			File asset = Utility.fileInFolder(assetsFolder, relative);
			if (asset.exists()) {
				return asset.getPath().replace("\\", "/");
			}
		} else {
			spaceFolder = AssetUtility.getRootFolderPath(in, space, false);
		}
		return Utility.fileInFolder(spaceFolder, relative).getPath().replace("\\", "/");
	}

	/**
	 * Finds the database file in the insight folder that a connection names as its
	 * host. Other hosts are the name of a server.
	 *
	 * @param in   the insight the caller works in
	 * @param host the host of the connection, or null
	 * @return the file, or null when the host is not a path
	 * @throws IllegalArgumentException when the host is a path to anything other
	 *                                  than a file in the insight folder, since a
	 *                                  driver such as the one of SQLite would open
	 *                                  it on the server
	 */
	public static File getDatabaseFile(Insight in, String host) {
		if (ValueUtils.isBlank(host)) {
			return null;
		}
		try {
			File file = new File(getFilePath(in, host, null));
			if (file.isFile()) {
				return file;
			}
		} catch (IllegalArgumentException e) {
			// it can still be the name of a server, which the check below decides
			classLogger.debug("The host is not a path in the insight folder", e);
		}

		// the name of a server can hold a slash, such as before the name of an
		// instance, or start with two, so a slash alone does not make it a path
		String slashed = host.trim().replace('\\', '/');
		if (slashed.contains("../") || (slashed.contains("/") && new File(slashed).exists())
				|| (!slashed.startsWith("//") && (slashed.startsWith("/") || new File(slashed).isAbsolute()))) {
			throw new IllegalArgumentException("The host does not name a file in the insight folder");
		}
		return null;
	}

	/**
	 * Tells whether the upload adds to an engine that exists.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or false when it was not sent
	 */
	public static boolean getExisting(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(ADD_TO_EXISTING);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}

	/**
	 * Tells whether text values are cleaned up before they are stored.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or true when it was not sent
	 */
	public static boolean getClean(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(CLEAN_STRING_VALUES);
		if (grs == null || grs.isEmpty()) {
			return true;
		}
		return (boolean) grs.get(0);
	}

	/**
	 * Tells whether the upload replaces what is there.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or false when it was not sent
	 */
	public static boolean getReplace(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(REPLACE_EXISTING);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}

	/**
	 * Tells whether rows that are the same are stored once.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or false when it was not sent
	 */
	public static boolean getDeduplicateRows(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(REMOVE_DUPLICATE_ROWS);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}

	/**
	 * Finds the start of the URIs of an RDF upload.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or the one of the platform when it was not sent
	 */
	public static String getCustomBaseURI(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(CUSTOM_BASE_URI);
		if (grs == null || grs.isEmpty()) {
			return SEMOSS_URI;
		}
		return grs.get(0).toString();
	}

	//////////////////////////////////////////////////////////
	// CSV methods
	//////////////////////////////////////////////////////////

	/**
	 * Finds the character between the values of a text file.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or a comma when it was not sent
	 */
	public static String getDelimiter(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DELIMITER);
		if (grs == null || grs.isEmpty()) {
			return ",";
		}
		return grs.get(0).toString();
	}

	/**
	 * Finds the extra format of columns, such as the pattern of a date. A format
	 * that is sent as a map is turned into JSON text.
	 *
	 * @param store the inputs of the reactor
	 * @return the format by column, or null when it was not sent
	 */
	public static Map<String, String> getAdditionalCsvDataTypes(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(ADDITIONAL_DATA_TYPES);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		Gson gson = null;
		Map<String, Object> values = (Map<String, Object>) grs.get(0);
		Map<String, String> strValues = new HashMap<String, String>();
		// the UI sends a custom format as a map, which is kept as JSON text
		for (String k : values.keySet()) {
			if (values.get(k) instanceof String) {
				strValues.put(k, values.get(k) + "");
			} else {
				if (gson == null) {
					gson = new Gson();
				}
				strValues.put(k, gson.toJson(values.get(k)));
			}
		}
		return strValues;
	}

	/**
	 * Finds the new names for columns of a text file.
	 *
	 * @param store the inputs of the reactor
	 * @return the names, or null when they were not sent
	 */
	public static Map<String, String> getNewCsvHeaders(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(NEW_HEADERS);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	/**
	 * Finds the types of the columns of a text file.
	 *
	 * @param store the inputs of the reactor
	 * @return the type by column, or null when it was not sent
	 */
	public static Map<String, String> getCsvDataTypeMap(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DATA_TYPE_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	/**
	 * Finds the descriptions to store with the tables and columns.
	 *
	 * @param store the inputs of the reactor
	 * @return the descriptions, or null when they were not sent
	 */
	public static Map<String, String> getCsvDescriptions(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DESCRIPTION_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	/**
	 * Finds the other names to store with the tables and columns.
	 *
	 * @param store the inputs of the reactor
	 * @return the list of names for each, or null when they were not sent
	 */
	public static Map<String, List<String>> getCsvLogicalNames(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(LOGICAL_NAMES_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, List<String>>) grs.get(0);
	}

	/**
	 * Finds the name of the table to load the file into.
	 *
	 * @param store the inputs of the reactor
	 * @param in    not used
	 * @return the input, or null when it was not sent
	 */
	public static String getTableName(NounStore store, Insight in) {
		GenRowStruct tableName = store.getGenRowStruct(TABLE_NAME);

		if (tableName == null || tableName.isEmpty()) {
			return null;
		}
		return tableName.get(0).toString();
	}

	/**
	 * Finds the name of the column with a unique value for each row.
	 *
	 * @param store the inputs of the reactor
	 * @param in    not used
	 * @return the input, or the text {@code true} when it was not sent, which asks
	 *         for a generated name
	 */
	public static String getUniqueColumn(NounStore store, Insight in) {
		GenRowStruct uniqueColumn = store.getGenRowStruct(UNIQUE_COLUMN);

		if (uniqueColumn == null || uniqueColumn.isEmpty()) {
			return "true";
		}
		return uniqueColumn.get(0).toString();
	}

	/**
	 * Tells whether the caller asks for the number of rows in the file.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or false when it was not sent
	 * @throws IllegalArgumentException when the input is not true or false
	 */
	public static boolean getRowCount(NounStore store) {
		GenRowStruct boolGrs = store.getGenRowStruct(ROW_COUNT);
		if (boolGrs != null) {
			if (boolGrs.size() > 0) {
				List<Object> val = boolGrs.getValuesOfType(PixelDataType.BOOLEAN);
				if (val.isEmpty()) {
					throw new IllegalArgumentException("The " + ROW_COUNT + " must be true or false, without quotes");
				}
				return (boolean) val.get(0);
			}
		}
		return false;
	}

	/**
	 * Finds the descriptions to store with the tables and columns.
	 *
	 * @param store the inputs of the reactor
	 * @return the descriptions, or null when they were not sent
	 */
	public Map<String, String> getDescriptionMap(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DESCRIPTION_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	/**
	 * Finds the other names to store with the tables and columns.
	 *
	 * @param store the inputs of the reactor
	 * @return the list of names for each, or null when they were not sent
	 */
	public Map<String, List<String>> getLogicalNamesMap(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(LOGICAL_NAMES_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, List<String>>) grs.get(0);
	}

	//////////////////////////////////////////////////////////
	// Metamodel methods
	//////////////////////////////////////////////////////////

	/**
	 * Collects the metamodel with everything an upload needs to read the file. When
	 * the metamodel is sent, the types, new headers, extra formats and rows are
	 * added from the other inputs. Otherwise the metamodel file is read, which has
	 * them itself, and the rows are read from row 2 when it names no first row.
	 *
	 * @param store the inputs of the reactor, with the metamodel or the name of a
	 *              metamodel file
	 * @param in    the insight the caller works in
	 * @return the metamodel
	 * @throws IllegalArgumentException when neither the metamodel nor a metamodel
	 *                                  file was sent, or the file cannot be used
	 */
	public static Map<String, Object> getMetamodelProps(NounStore store, Insight in) {
		// get metamodel from pixel input or prop file
		Map<String, Object> metamodel = UploadInputUtility.getMetamodel(store);
		if (metamodel == null) {
			metamodel = UploadInputUtility.getMetamodelFromPropFile(store, in);
			if (metamodel == null) {
				throw new IllegalArgumentException("Must pass in the metamodel using key " + METAMODEL
						+ " or the name of a metamodel file using key " + PROP_FILE);
			}
			metamodel.putIfAbsent(Constants.START_ROW, START_ROW_INT);
		} else {
			// if we get the metamodel from the pixel input
			// the types of the columns
			Map<String, String> dataTypesMap = UploadInputUtility.getCsvDataTypeMap(store);
			metamodel.put(Constants.DATA_TYPES, dataTypesMap);
			// the new names of the columns
			Map<String, String> newHeaders = UploadInputUtility.getNewCsvHeaders(store);
			metamodel.put(NEW_HEADERS, newHeaders);
			// the extra formats of the columns
			Map<String, String> additionalDataTypes = UploadInputUtility.getAdditionalCsvDataTypes(store);
			metamodel.put(ADDITIONAL_DATA_TYPES, additionalDataTypes);
			// the first row to read
			int startRow = UploadInputUtility.getStartRow(store);
			metamodel.put(Constants.START_ROW, startRow);
			// the last row to read
			Integer endRow = UploadInputUtility.getEndRow(store);
			if (endRow != null) {
				metamodel.put(Constants.END_ROW, endRow);
			}
		}
		return metamodel;
	}

	/**
	 * Finds the metamodel with the tables, their properties and the relations.
	 *
	 * @param store the inputs of the reactor
	 * @return the metamodel, or null when it was not sent
	 */
	public static Map<String, Object> getMetamodel(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(METAMODEL);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, Object>) grs.get(0);
	}

	/**
	 * Finds the tables to make.
	 *
	 * @param store the inputs of the reactor
	 * @return the type by column for each table, or null when they were not sent
	 */
	public static Map<String, Map<String, String>> getMetamodelAdditions(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(METAMODEL_ADDITIONS);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, Map<String, String>>) grs.get(0);
	}

	/**
	 * Reads the metamodel from the file in the insight folder that the caller
	 * names, which is a {@code .prop} file or a JSON file.
	 *
	 * @param store the inputs of the reactor
	 * @param in    the insight the caller works in
	 * @return the metamodel, or null when no file is named
	 * @throws IllegalArgumentException when the path leads out of the insight
	 *                                  folder, or the file cannot be read
	 */
	public static Map<String, Object> getMetamodelFromPropFile(NounStore store, Insight in) {
		GenRowStruct grs = store.getGenRowStruct(PROP_FILE);
		if (!(grs == null || grs.isEmpty())) {
			String propFile = grs.get(0).toString();
			String metamodelPath = getFilePath(in, propFile, null);
			if (!new File(metamodelPath).isFile()) {
				throw new IllegalArgumentException("Could not find the metamodel file " + propFile);
			}
			if (metamodelPath.toLowerCase().endsWith(".prop")) {
				// a properties file has another layout, so it is converted
				return convertPropFile(metamodelPath, store, in);
			}
			try {
				Map<String, Object> result = new ObjectMapper().readValue(new File(metamodelPath), Map.class);
				return result;
			} catch (IOException e) {
				classLogger.error("Could not read the metamodel file {}", metamodelPath, e);
				throw new IllegalArgumentException("Unable to read the metamodel file " + propFile, e);
			}
		}
		return null;
	}

	/**
	 * Turns a metamodel that is kept as a properties file into the map that uploads
	 * work with. The file names the type of a column by its position, so the
	 * headers of the data file are read to find the names.
	 *
	 * @param oldMetamodelPath the full path of the properties file
	 * @param store            the inputs of the reactor, with the data file and its
	 *                         delimiter
	 * @param in               the insight of the caller
	 * @return the properties of each table, the relations, the rows to read, and
	 *         the type of each column
	 * @throws IllegalArgumentException when a row to read is not a whole number, or
	 *                                  the data file cannot be found
	 */
	private static Map<String, Object> convertPropFile(String oldMetamodelPath, NounStore store, Insight in) {
		Properties oldMetamodel = Utility.loadProperties(oldMetamodelPath);
		Map<String, Object> newMetamodel = new HashMap<>();
		// the properties of the tables, as Table%Property;Table%Property
		String nodePropStr = oldMetamodel.getProperty("NODE_PROP", "");
		Map<String, List<String>> nodePropMap = new HashMap<>();
		String[] nodeProps = nodePropStr.split(";");
		for (String nodeStr : nodeProps) {
			String[] propSplit = nodeStr.split("%");
			if (propSplit.length > 1) {
				String node = propSplit[0];
				String prop = propSplit[1];
				List<String> properties = new ArrayList<>();
				if (nodePropMap.containsKey(node)) {
					properties = nodePropMap.get(node);
				}
				properties.add(prop);
				nodePropMap.put(node, properties);
			}
		}
		newMetamodel.put(Constants.NODE_PROP, nodePropMap);
		// the relations, as Table@Name@Table;Table@Name@Table
		String relationStr = oldMetamodel.getProperty("RELATION", "");
		String[] relations = relationStr.split(";");
		List<Map<String, String>> relationships = new ArrayList<>();
		for (String relStr : relations) {
			if (relStr.contains("@")) {
				String[] rel = relStr.split("@");
				Map<String, String> relMap = new HashMap<>();
				String fromTable = rel[0];
				String toTable = rel[2];
				// check if tables are defined in node props if not add them
				// with no properties
				if (!nodePropMap.containsKey(fromTable)) {
					nodePropMap.put(fromTable, new ArrayList<String>());
				}
				if (!nodePropMap.containsKey(toTable)) {
					nodePropMap.put(toTable, new ArrayList<String>());
				}
				relMap.put(Constants.FROM_TABLE, fromTable);
				relMap.put(Constants.REL_NAME, rel[1]);
				relMap.put(Constants.TO_TABLE, toTable);
				relationships.add(relMap);
			}
		}
		newMetamodel.put(Constants.RELATION, relationships);
		// add start row, end row
		Integer startRow = ValueUtils.parseNonNegativeWholeNumber(oldMetamodel.getProperty("START_ROW"),
				"START_ROW of the metamodel file");
		if (startRow != null) {
			newMetamodel.put(Constants.START_ROW, startRow);
		}
		Integer endRow = ValueUtils.parseNonNegativeWholeNumber(oldMetamodel.getProperty("END_ROW"),
				"END_ROW of the metamodel file");
		if (endRow != null) {
			newMetamodel.put(Constants.END_ROW, endRow);
		}
		// the types are kept by the position of their column, so the headers are needed
		// to know which column is which
		String csvFilePath = UploadInputUtility.getFilePath(store, in);
		String delimiter = UploadInputUtility.getDelimiter(store);
		char delim = delimiter.charAt(0);
		CSVFileHelper helper = new CSVFileHelper();
		String[] headers;
		try {
			helper.setDelimiter(delim);
			helper.parse(csvFilePath);
			headers = helper.getHeaders();
		} finally {
			helper.clear();
		}
		Map<String, Object> dataTypes = new HashMap<>();
		for (int i = 0; i < headers.length; i++) {
			// the positions in the file start at 1
			String columnHeaderIndex = i + 1 + "";
			if (oldMetamodel.containsKey(columnHeaderIndex)) {
				dataTypes.put(headers[i], oldMetamodel.get(columnHeaderIndex));
			}
		}
		newMetamodel.put(Constants.DATA_TYPES, dataTypes);
		return newMetamodel;
	}

	/**
	 * Finds the first row of the file to read, counted with the header as row 1.
	 *
	 * @param store the inputs of the reactor
	 * @return the input, or 2 when it was not sent
	 */
	private static int getStartRow(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(START_ROW);
		if (grs == null || grs.isEmpty()) {
			return START_ROW_INT;
		}
		return (int) grs.get(0);
	}

	/**
	 * Finds the last row of the file to read, counted with the header as row 1.
	 *
	 * @param store the inputs of the reactor
	 * @return the row, or null for the end of the file
	 */
	private static Integer getEndRow(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(END_ROW);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (int) grs.get(0);
	}

}
