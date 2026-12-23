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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;

import prerna.util.git.ProjectSpace;
import prerna.engine.api.IEngine;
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

public final class UploadInputUtility {

	private static final Logger classLogger = LogManager.getLogger(UploadInputUtility.class);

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
	// this is really a dumb format... not sure why we have this
	@Deprecated
	public static final String METAMODEL = ReactorKeysEnum.METAMODEL.getKey();
	// basic {tablename:{columnname:columntype}}
	public static final String METAMODEL_ADDITIONS = ReactorKeysEnum.METAMODEL_ADDITIONS.getKey();
	public static final String END_ROW = ReactorKeysEnum.END_ROW.getKey();
	public static final String START_ROW = ReactorKeysEnum.START_ROW.getKey();
	public static final String PROP_FILE = "propFile";
	public static final String CUSTOM_BASE_URI = "customBaseURI";
	public static final String CREATE_INDEX = ReactorKeysEnum.CREATE_INDEX.getKey();
	public static final String ROW_COUNT = ReactorKeysEnum.ROW_COUNT.getKey();
	// do we want to generate a project with this database
	public static final String CREATE_PROJECT = "createProject";
	// these will have different formats if it is a
	// text-based file vs. if it is an excel file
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
	 * 
	 * @param store
	 * @param defaultValue
	 * @return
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
					// support legacy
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
	 * 
	 * @param store
	 * @return
	 */
	public static String getProjectNameOrId(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(PROJECT);
		if (grs == null || grs.isEmpty()) {
			throw new IllegalArgumentException("Must define the new project id or name using key " + PROJECT);
		}

		NounMetadata noun = grs.getNoun(0);
		if (noun.getNounType() == PixelDataType.UPLOAD_RETURN_MAP) {
			Map<String, Object> uploadMap = (Map<String, Object>) noun.getValue();
			return uploadMap.get("project_id").toString();
		}
		return noun.getValue().toString();
	}

	/**
	 * 
	 * @param store
	 * @param insight
	 * @return
	 */
	public static String getExtendedFilePath(NounStore store, Insight insight) {
		// did a file download get piped into this reactor?
		{
			GenRowStruct grs = store.getGenRowStruct(PixelDataType.CONST_STRING.toString());
			if (grs != null) {
				for (int i = 0; i < grs.size(); i++) {
					NounMetadata noun = grs.getNoun(i);
					if (noun.getOpType().contains(PixelOperationType.FILE_DOWNLOAD)) {
						return insight.getExportFileLocation((String) grs.getNoun(0).getValue());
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
	 * 
	 * @param store
	 * @param insight
	 * @return
	 */
	public static String getFilePath(NounStore store, Insight insight) {
		return getFilePath(store, insight, FILE_PATH);
	}

	/**
	 * 
	 * @param store
	 * @param insight
	 * @param keyToGrab
	 * @return
	 */
	public static String getFilePath(NounStore store, Insight insight, String keyToGrab) {
		GenRowStruct fileGrs = store.getGenRowStruct(keyToGrab);
		if (fileGrs == null || fileGrs.isEmpty()) {
			throw new IllegalArgumentException(
					"Must pass in the relative file path as " + keyToGrab + "=[\"input_path\"]");
		}
		String fileLocation = fileGrs.get(0).toString();
		// normalize
		fileLocation = Utility.normalizePath(fileLocation);

		String space = null;
		GenRowStruct spaceGrs = store.getGenRowStruct(SPACE);
		// grabbing the space
		// and using the asset utility to get the location
		if (spaceGrs != null && !spaceGrs.isEmpty()) {
			space = spaceGrs.get(0).toString();
		}

		return getFilePath(insight, fileLocation, space);
	}

	/**
	 * 
	 * @param store
	 * @param in
	 * @return
	 */
	public static String getFilePath(Insight in, FileReference fileRef) {
		return getFilePath(in, fileRef.getFilePath(), fileRef.getSpace());
	}

	/**
	 * 
	 * @param fileLocation
	 * @param filePrefix
	 * @return
	 */
	public static String getFilePath(Insight in, String fileLocation, String space) {
		String filePrefix = null;
		// grabbing the space
		// and using the asset utility to get the location
		if (space != null && !space.isEmpty()) {
			// will first try to assume the fileLocation does not include the
			// /version/assets in the path
			AssetUtility.checkReadPath(fileLocation);
			String newPath = getFilePathForSpaceAssets(in, fileLocation, space);
			if (newPath != null) {
				// new format returned a valid file ... will assume this is accurate
				return newPath;
			}
			// fallback to old logic for legacy insights
			filePrefix = AssetUtility.getRootFolderPath(in, space, false);
		} else {
			filePrefix = AssetUtility.getRootFolderPath(in, null, false);
		}

		// this is for legacy recipes
		fileLocation = fileLocation.replace("\\", "/").replace("INSIGHT_FOLDER", "");
		AssetUtility.checkReadPath(fileLocation);
		if (fileLocation.startsWith("\\") || fileLocation.startsWith("/")) {
			fileLocation = filePrefix + fileLocation;
		} else {
			fileLocation = filePrefix + "/" + fileLocation;
		}

		return fileLocation;
	}

	/**
	 * This is to use the new assumption of being in the assets folder Will try that
	 * path and return if accurate, otherwise will return null and we can try the
	 * old path
	 * 
	 * @return
	 */
	private static String getFilePathForSpaceAssets(Insight in, String fileLocation, String space) {
		String filePrefix;
		if (ProjectSpace.parse(space).branch() != null) {
			// also checks that the user can edit the project
			filePrefix = AssetUtility.getRootFolderPath(in, space, true) + "/" + Constants.VERSION_FOLDER + "/"
					+ Constants.ASSETS_FOLDER;
		} else {
			IProject project = Utility.getProject(space);
			filePrefix = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
					project.getProjectId(), project.getProjectName());
		}
		// replace all \ with /
		fileLocation = fileLocation.replace("\\", "/");
		if (fileLocation.startsWith("\\") || fileLocation.startsWith("/")) {
			fileLocation = filePrefix + fileLocation;
		} else {
			fileLocation = filePrefix + "/" + fileLocation;
		}

		if (new File(fileLocation).exists()) {
			return fileLocation;
		}
		return null;
	}

	public static boolean getExisting(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(ADD_TO_EXISTING);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}

	public static boolean getClean(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(CLEAN_STRING_VALUES);
		if (grs == null || grs.isEmpty()) {
			return true;
		}
		return (boolean) grs.get(0);
	}

	public static boolean getReplace(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(REPLACE_EXISTING);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}

	public static boolean getDeduplicateRows(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(REMOVE_DUPLICATE_ROWS);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}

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

	public static String getDelimiter(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DELIMITER);
		if (grs == null || grs.isEmpty()) {
			return ",";
		}
		return grs.get(0).toString();
	}

	public static Map<String, String> getAdditionalCsvDataTypes(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(ADDITIONAL_DATA_TYPES);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		Gson gson = null;
		Map<String, Object> values = (Map<String, Object>) grs.get(0);
		Map<String, String> strValues = new HashMap<String, String>();
		// stringify since the FE sends custom types as a map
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

	public static Map<String, String> getNewCsvHeaders(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(NEW_HEADERS);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	public static Map<String, String> getCsvDataTypeMap(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DATA_TYPE_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	public static Map<String, String> getCsvDescriptions(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DESCRIPTION_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

	public static Map<String, List<String>> getCsvLogicalNames(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(LOGICAL_NAMES_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, List<String>>) grs.get(0);
	}

	public static String getTableName(NounStore store, Insight in) {
		GenRowStruct tableName = store.getGenRowStruct(TABLE_NAME);

		if (tableName == null || tableName.isEmpty()) {
			return null;
		}
		return tableName.get(0).toString();
	}

	public static String getUniqueColumn(NounStore store, Insight in) {
		GenRowStruct uniqueColumn = store.getGenRowStruct(UNIQUE_COLUMN);

		if (uniqueColumn == null || uniqueColumn.isEmpty()) {
			return "true";
		}
		return uniqueColumn.get(0).toString();
	}

	/**
	 * Figure out the end row count from the csv file
	 * 
	 * @return
	 */
	public static boolean getRowCount(NounStore store) {
		GenRowStruct boolGrs = store.getGenRowStruct(ROW_COUNT);
		if (boolGrs != null) {
			if (boolGrs.size() > 0) {
				List<Object> val = boolGrs.getValuesOfType(PixelDataType.BOOLEAN);
				return (boolean) val.get(0);
			}
		}
		return false;
	}

	public Map<String, String> getDescriptionMap(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(DESCRIPTION_MAP);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, String>) grs.get(0);
	}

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
	 * Standardize metamodelProperties from pixel inputs or prop file
	 * 
	 * @param store
	 * @return
	 */
	public static Map<String, Object> getMetamodelProps(NounStore store, Insight in) {
		// get metamodel from pixel input or prop file
		Map<String, Object> metamodel = UploadInputUtility.getMetamodel(store);
		Map<String, String> dataTypesMap = null;
		if (metamodel == null) {
			metamodel = UploadInputUtility.getMetamodelFromPropFile(store, in);
			dataTypesMap = (Map<String, String>) metamodel.get(Constants.DATA_TYPES);
		} else {
			// if we get the metamodel from the pixel input
			// add datatypes
			dataTypesMap = UploadInputUtility.getCsvDataTypeMap(store);
			metamodel.put(Constants.DATA_TYPES, dataTypesMap);
			// add new headers
			Map<String, String> newHeaders = UploadInputUtility.getNewCsvHeaders(store);
			metamodel.put(NEW_HEADERS, newHeaders);
			// add additionalDataTypes
			Map<String, String> additionalDataTypes = UploadInputUtility.getAdditionalCsvDataTypes(store);
			metamodel.put(ADDITIONAL_DATA_TYPES, additionalDataTypes);
			// add start row
			int startRow = UploadInputUtility.getStartRow(store);
			metamodel.put(Constants.START_ROW, startRow);
			// add end row
			Integer endRow = UploadInputUtility.getEndRow(store);
			if (endRow != null) {
				metamodel.put(Constants.END_ROW, endRow);
			}
		}
		return metamodel;
	}

	public static Map<String, Object> getMetamodel(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(METAMODEL);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, Object>) grs.get(0);
	}

	public static Map<String, Map<String, String>> getMetamodelAdditions(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(METAMODEL_ADDITIONS);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (Map<String, Map<String, String>>) grs.get(0);
	}

	public static Map<String, Object> getMetamodelFromPropFile(NounStore store, Insight in) {
		GenRowStruct grs = store.getGenRowStruct(PROP_FILE);
		if (!(grs == null || grs.isEmpty())) {
			String metamodelPath = grs.get(0).toString();
			metamodelPath = in.getAbsoluteInsightFolderPath(metamodelPath);
			if (metamodelPath.toLowerCase().endsWith(".prop")) {
				// using old prop file need to convert
				return convertPropFile(metamodelPath, store, in);
			}
			try {
				// using new json prop file
				Map<String, Object> result = new ObjectMapper().readValue(new File(metamodelPath), Map.class);
				return result;
			} catch (IOException e) {
				classLogger.error(Constants.STACKTRACE, e);
			}
		}
		return null;
	}

	private static Map<String, Object> convertPropFile(String oldMetamodelPath, NounStore store, Insight in) {
		// need to convert old prop file to json
		Properties oldMetamodel = Utility.loadProperties(oldMetamodelPath);
		HashMap<String, Object> newMetamodel = new HashMap<>();
		// get node properties
		String nodePropStr = (String) oldMetamodel.get("NODE_PROP");
		HashMap<String, List<String>> nodePropMap = new HashMap<>();
		if (nodePropStr.contains(";")) {
			String[] nodeProps = nodePropStr.split(";");
			for (String nodeStr : nodeProps) {
				String[] propSplit = nodeStr.split("%");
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
		// get relations
		String relationStr = (String) oldMetamodel.get("RELATION");
		String[] relations = relationStr.split(";");
		ArrayList<Map<String, String>> relationships = new ArrayList<>();
		for (String relStr : relations) {
			if (relStr.contains("@")) {
				String[] rel = relStr.split("@");
				HashMap<String, String> relMap = new HashMap<>();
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
		if (oldMetamodel.containsKey("START_ROW")) {
			newMetamodel.put(Constants.START_ROW, oldMetamodel.getProperty("START_ROW"));
		}
		if (oldMetamodel.containsKey("END_ROW")) {
			newMetamodel.put(Constants.END_ROW, oldMetamodel.getProperty("END_ROW"));
		}
		// ugh getting datatypes is not fun need to look at header index
		String csvFilePath = UploadInputUtility.getFilePath(store, in);
		String delimiter = UploadInputUtility.getDelimiter(store);
		char delim = delimiter.charAt(0);
		CSVFileHelper helper = new CSVFileHelper();
		helper.setDelimiter(delim);
		helper.parse(csvFilePath);
		String[] headers = helper.getHeaders();
		Map<String, Object> dataTypes = new HashMap<>();
		for (int i = 0; i < headers.length; i++) {
			// headers are one off
			String columnHeaderIndex = i + 1 + "";
			// TODO hmmmm I need to get new header name and index
			if (oldMetamodel.containsKey(columnHeaderIndex)) {
				dataTypes.put(headers[i], oldMetamodel.get(columnHeaderIndex));
			}
		}
		helper.clear();
		newMetamodel.put(Constants.DATA_TYPES, dataTypes);
		return newMetamodel;
	}

	private static int getStartRow(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(START_ROW);
		if (grs == null || grs.isEmpty()) {
			return START_ROW_INT;
		}
		return (int) grs.get(0);
	}

	private static Integer getEndRow(NounStore store) {
		GenRowStruct grs = store.getGenRowStruct(START_ROW);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		return (int) grs.get(0);
	}

}
