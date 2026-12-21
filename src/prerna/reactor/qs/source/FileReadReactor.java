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
package prerna.reactor.qs.source;

import java.io.File;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import prerna.query.querystruct.AbstractFileQueryStruct;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.query.querystruct.ExcelQueryStruct;
import prerna.query.querystruct.ParquetQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.reactor.EmbeddedRoutineReactor;
import prerna.reactor.EmbeddedScriptReactor;
import prerna.reactor.GenericReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.qs.AbstractQueryStructReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

public class FileReadReactor extends AbstractQueryStructReactor {

	// keys to get inputs from pixel command
	private static final String FILEPATH = ReactorKeysEnum.FILE_PATH.getKey();
	private static final String SPACE = ReactorKeysEnum.SPACE.getKey();
	private static final String PASSWORD = ReactorKeysEnum.PASSWORD.getKey();
	private static final String SHEET_NAME = "sheetName";
	private static final String SHEET_RANGE = "sheetRange";
	private static final String DATA_TYPES = ReactorKeysEnum.DATA_TYPE_MAP.getKey();
	private static final String DELIMITER = ReactorKeysEnum.DELIMITER.getKey();
	private static final String HEADER_NAMES = ReactorKeysEnum.NEW_HEADER_NAMES.getKey();
	private static final String ADDITIONAL_DATA_TYPES = ReactorKeysEnum.ADDITIONAL_DATA_TYPES.getKey();

	/**
	 * FileRead args
	 * 
	 * FILE=["filePath"]
	 * 
	 * for csv must add delim = ["delimiter"] for excel must add sheetName =
	 * ["sheetName"]
	 * 
	 * to set dataTypes dataTypesMap = [{"column", "type"}] to set newHeaders
	 * newHeaders = [{"oldColumn", "newColumn"}]
	 */

	public FileReadReactor() {
		this.keysToGet = new String[] { FILEPATH, SPACE, SHEET_NAME, SHEET_RANGE, DATA_TYPES, DELIMITER, HEADER_NAMES,
				ADDITIONAL_DATA_TYPES };
	}

	@Override
	protected SelectQueryStruct createQueryStruct() {
		AbstractFileQueryStruct qs = null;

		// get inputs
		Map<String, String> newHeaders = getHeaders();
		Map<String, String> dataTypes = getDataTypes();
		Map<String, String> additionalDataTypes = getAdditionalDataTypes();
		String fileLocation = Utility.normalizePath(UploadInputUtility.getFilePath(this.store, this.insight));
		if (!new File(fileLocation).exists()) {
			throw new IllegalArgumentException("Unable to locate file");
		}
		String fileExtension = "";

		// get file extension to determine qs
		boolean isExcel = false;
		boolean isParquet = false;
		if (fileLocation.contains(".")) {
			fileExtension = fileLocation.substring(fileLocation.lastIndexOf('.'), fileLocation.length())
					.toLowerCase(Locale.ROOT);
			if (fileExtension.equals(".xls") || fileExtension.equals(".xlsx") || fileExtension.equals(".xlsm")) {
				isExcel = true;
			} else if (fileExtension.equals(".parquet")) {
				isParquet = true;
			}
		}
		if (isExcel) {
			// set excelQS
			// get excel inputs
			String sheetName = getSheetName();
			String sheetRange = getRange();
			String password = getPassword();
			qs = new ExcelQueryStruct();
			((ExcelQueryStruct) qs).setSheetName(sheetName);
			((ExcelQueryStruct) qs).setSheetRange(sheetRange);
			((ExcelQueryStruct) qs).setPassword(password);
		} else if (isParquet) {
			qs = new ParquetQueryStruct();
		} else { // set csv qs
			char delimiter = getDelimiter();
			qs = new CsvQueryStruct();
			((CsvQueryStruct) qs).setDelimiter(delimiter);
		}
		// general inputs
		qs.setFilePath(fileLocation);
		qs.setNewHeaderNames(newHeaders);
		qs.setColumnTypes(dataTypes);
		qs.setAdditionalTypes(additionalDataTypes);
		qs.merge(this.qs);
		this.qs = qs;
		return qs;
	}

	/**************************************************************************************************
	 ************************************* INPUT METHODS***********************************************
	 **************************************************************************************************/

	/**
	 * The headers to rename; empty when the pixel gives none, so every file
	 * iterator and frame reads a map.
	 *
	 * @return the headers to rename
	 */
	private Map<String, String> getHeaders() {
		GenRowStruct headersGRS = this.store.getGenRowStruct(HEADER_NAMES);
		Map<String, String> headers = new HashMap<>();
		NounMetadata dataNoun;
		if (headersGRS != null) {
			dataNoun = headersGRS.getNoun(0);
			headers = (Map<String, String>) dataNoun.getValue();
		}
		return headers;
	}

	private String getSheetName() {
		GenRowStruct sheetGRS = this.store.getGenRowStruct(SHEET_NAME);
		String sheetName = "";
		NounMetadata sheetNoun;
		if (sheetGRS != null) {
			sheetNoun = sheetGRS.getNoun(0);
			sheetName = (String) sheetNoun.getValue();
		} else {
			throw new IllegalArgumentException("Need to specify " + SHEET_NAME + "=[sheetName] in pixel command");
		}
		return sheetName;
	}

	private String getRange() {
		GenRowStruct rangeGRS = this.store.getGenRowStruct(SHEET_RANGE);
		String sheetRange = "";
		NounMetadata rangeNoun;
		if (rangeGRS != null) {
			rangeNoun = rangeGRS.getNoun(0);
			sheetRange = (String) rangeNoun.getValue();
		} else {
			throw new IllegalArgumentException("Need to specify " + SHEET_RANGE + "=[sheetRange] in pixel command");
		}
		return sheetRange;
	}

	private String getPassword() {
		GenRowStruct rangeGRS = this.store.getGenRowStruct(PASSWORD);
		String excelPassword = null;
		NounMetadata rangeNoun;
		if (rangeGRS != null) {
			rangeNoun = rangeGRS.getNoun(0);
			excelPassword = (String) rangeNoun.getValue();
		}
		return excelPassword;
	}

	/**
	 * The column types; empty when the pixel gives none, so the file's types are
	 * predicted.
	 *
	 * @return the column types
	 */
	private Map<String, String> getDataTypes() {
		GenRowStruct dataTypeGRS = this.store.getGenRowStruct(DATA_TYPES);
		Map<String, String> dataTypes = new HashMap<>();
		NounMetadata dataNoun;
		if (dataTypeGRS != null) {
			dataNoun = dataTypeGRS.getNoun(0);
			dataTypes = (Map<String, String>) dataNoun.getValue();
		}
		return dataTypes;
	}

	/**
	 * The additional column types, such as a date column's pattern; empty when the
	 * pixel gives none.
	 *
	 * @return the additional column types
	 */
	private Map<String, String> getAdditionalDataTypes() {
		GenRowStruct dataTypeGRS = this.store.getGenRowStruct(ADDITIONAL_DATA_TYPES);
		Map<String, String> dataTypes = new HashMap<>();
		NounMetadata dataNoun;
		if (dataTypeGRS != null) {
			dataNoun = dataTypeGRS.getNoun(0);
			dataTypes = (Map<String, String>) dataNoun.getValue();
		}
		return dataTypes;
	}

	private char getDelimiter() {
		GenRowStruct delimGRS = this.store.getGenRowStruct(DELIMITER);
		String delimiter = "";
		char delim = ','; // default
		NounMetadata instanceIndexNoun;

		if (delimGRS != null) {
			instanceIndexNoun = delimGRS.getNoun(0);
			delimiter = (String) instanceIndexNoun.getValue();
		} else {
			delimiter = delim + "";
		}

		if (delimiter == null) {
			throw new IllegalArgumentException("Need to specify " + DELIMITER + "=[delimiter] in pixel command");
		}

		// get char from input string
		if (delimiter.length() > 0) {
			delim = delimiter.charAt(0);
		}

		return delim;
	}

//	private String getFileLocation() {
//		GenRowStruct fileGRS = this.store.getNoun(FILEPATH);
//		String fileLocation = "";
//		NounMetadata fileNoun;
//		if (fileGRS != null) {
//			fileNoun = fileGRS.getNoun(0);
//			fileLocation = (String) fileNoun.getValue();
//		} else {
//			throw new IllegalArgumentException("Need to specify " + FILEPATH + "=[filePath] in pixel command");
//		}
//		
//		// we will need to translate the file path from the parameterized insight form
//		fileLocation = this.insight.getAbsoluteInsightFolderPath(fileLocation);
//		return fileLocation;
//	}

	///////////////////////// KEYS /////////////////////////////////////

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Returns a query struct that reads a delimited text, Excel or Parquet file at the given path, with optional new header names and column data types, for a following step such as an import.")
				.key(ADDITIONAL_DATA_TYPES, key -> key.type(Map.class)).key(DATA_TYPES, key -> key.type(Map.class))
				.key(HEADER_NAMES, key -> key.type(Map.class))
				.key(SHEET_NAME, "The excel sheet name. Only valid for excel files")
				.key(SHEET_RANGE, "The excel sheet range. Only valid for excel files");
	}

	@Override
	public void mergeUp() {
		// merge this reactor into the parent reactor
		init();
		createQueryStructPlan();
		if (parentReactor != null) {
			// this is only called lazy
			// have to init to set the qs
			// to them add to the parent
			NounMetadata data = new NounMetadata(this.qs, PixelDataType.QUERY_STRUCT);
			if (parentReactor instanceof EmbeddedScriptReactor || parentReactor instanceof EmbeddedRoutineReactor
					|| parentReactor instanceof GenericReactor) {
				parentReactor.getCurRow().add(data);
			} else {
				GenRowStruct parentQSInput = parentReactor.getNounStore()
						.makeGenRowStruct(PixelDataType.QUERY_STRUCT.toString());
				parentQSInput.add(data);
			}
		}
	}

	private AbstractQueryStruct createQueryStructPlan() {
		AbstractFileQueryStruct qs = null;

		// get inputs
		Map<String, String> newHeaders = getHeaders();
		Map<String, String> dataTypes = getDataTypes();
		Map<String, String> additionalDataTypes = getAdditionalDataTypes();
		String fileLocation = getPlanFileUpload();
		String fileExtension = "";

		// get file extension to determine qs
		boolean isExcel = false;
		boolean isParquet = false;
		if (fileLocation.contains(".")) {
			fileExtension = fileLocation.substring(fileLocation.indexOf('.'), fileLocation.length())
					.toLowerCase(Locale.ROOT);
			if (fileExtension.equals(".xls") || fileExtension.equals(".xlsx") || fileExtension.equals(".xlsm")) {
				isExcel = true;
			} else if (fileExtension.equals(".parquet")) {
				isParquet = true;
			}
		}
		if (isExcel) { // set excelQS
			// get excel inputs
			String sheetName = getSheetName();
			String sheetRange = getRange();
			qs = new ExcelQueryStruct();
			((ExcelQueryStruct) qs).setSheetName(sheetName);
			((ExcelQueryStruct) qs).setSheetRange(sheetRange);
		} else if (isParquet) {
			qs = new ParquetQueryStruct();
		} else { // set csv qs
			char delimiter = getDelimiter();
			qs = new CsvQueryStruct();
			((CsvQueryStruct) qs).setDelimiter(delimiter);
		}
		// general inputs
		qs.setFilePath(fileLocation);
		qs.setNewHeaderNames(newHeaders);
		qs.setColumnTypes(dataTypes);
		qs.setAdditionalTypes(additionalDataTypes);
		qs.merge(this.qs);
		this.qs = qs;
		return qs;
	}

	private String getPlanFileUpload() {
		GenRowStruct fileGrs = store.getGenRowStruct(FILEPATH);
		if (fileGrs == null || fileGrs.isEmpty()) {
			throw new IllegalArgumentException(
					"Must pass in the relative file path as " + FILEPATH + "=[\"input_path\"]");
		}

		String fileLocation = fileGrs.get(0).toString();
		return fileLocation;
	}
}