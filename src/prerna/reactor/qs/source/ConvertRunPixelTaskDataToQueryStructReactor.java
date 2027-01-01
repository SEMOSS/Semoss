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

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.date.SemossDate;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.HeadersDataRow;
import prerna.om.IStringExportProcessor;
import prerna.om.InsightFile;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.export.AbstractExportTxtReactor;
import prerna.reactor.qs.AbstractQueryStructReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.Utility;

/**
 * Writes one result of a runPixel response to a CSV file in the insight and
 * returns a query struct that reads that file, so the result can be imported
 * into a frame. The response is passed in as JSON text, and the result has to
 * hold task data: headers, header types and rows.
 */
public class ConvertRunPixelTaskDataToQueryStructReactor extends AbstractQueryStructReactor {

	private static String DELETE_AFTER_INSIGHT_CLOSE = "deleteAfterInsightClose";

	public ConvertRunPixelTaskDataToQueryStructReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.VALUE.getKey(), ReactorKeysEnum.INDEX.getKey(),
				ReactorKeysEnum.FILE_NAME.getKey(), DELETE_AFTER_INSIGHT_CLOSE };
	}

	@Override
	protected AbstractQueryStruct createQueryStruct() {
		organizeKeys();

		User user = this.insight.getUser();
		// throw error is user doesn't have rights to export data
		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}

		JsonObject jsonObject = JsonParser.parseString(getStringInput()).getAsJsonObject();
		JsonArray pixelReturn = jsonObject.get("pixelReturn").getAsJsonArray();
		int index = getIndex();
		if (index == -1) {
			index = pixelReturn.size() - 1;
		}
		JsonObject specificPixelOutput = pixelReturn.get(index).getAsJsonObject();
		JsonObject outputObj = specificPixelOutput.getAsJsonObject("output");
		JsonArray valuesJson = outputObj.getAsJsonObject("data").getAsJsonArray("values");
		JsonArray headersJson = outputObj.getAsJsonObject("data").getAsJsonArray("headers");
		JsonArray headerInfoJson = outputObj.getAsJsonArray("headerInfo");

		int numColumns = headersJson.size();
		String[] headers = new String[numColumns];
		SemossDataType[] types = new SemossDataType[numColumns];
		Map<String, String> typesMapStr = new HashMap<>();
		Map<String, SemossDataType> typesMap = new HashMap<>();
		for (int i = 0; i < numColumns; i++) {
			headers[i] = headersJson.get(i).getAsString();
		}
		for (int i = 0; i < numColumns; i++) {
			JsonObject headerMapJson = headerInfoJson.get(i).getAsJsonObject();
			String dataTypeStr = headerMapJson.get("dataType").getAsString();
			types[i] = SemossDataType.convertStringToDataType(dataTypeStr);
			// also store in map form
			typesMap.put(headers[i], types[i]);
			// store in str format as well for QS
			typesMapStr.put(headers[i], dataTypeStr);
		}

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);

		// the name of the file is the requested name with the time after it
		String prefixName = Utility.normalizePath(this.keyValue.get(ReactorKeysEnum.FILE_NAME.getKey()));
		String exportName = AbstractExportTxtReactor.getExportFileName(user, prefixName, "csv");
		// grab file path to write the file
		String fileLocation = getExportFile(exportName).getPath();
		insightFile.setFilePath(fileLocation);
		// unless the caller says otherwise, the file goes away with an insight that is
		// not saved
		Boolean deleteOnClose = null;
		if (this.keyValue.containsKey(DELETE_AFTER_INSIGHT_CLOSE)) {
			deleteOnClose = Boolean.parseBoolean(this.keyValue.get(DELETE_AFTER_INSIGHT_CLOSE));
		} else {
			deleteOnClose = !this.insight.isSavedInsight();
		}
		insightFile.setDeleteOnInsightClose(deleteOnClose);

		RunPixelTaskDataIterator it = new RunPixelTaskDataIterator(valuesJson, headers, types);

		Utility.writeResultToFile(fileLocation, it, typesMap, ",", new IStringExportProcessor() {
			// we need to replace all inner quotes with ""
			@Override
			public String processString(String input) {
				return input.replace("\"", "\"\"");
			}
		});

		// store the insight file in the insight even if this is not being downloaded
		this.insight.addExportFile(downloadKey, insightFile);

		CsvQueryStruct qs = new CsvQueryStruct();
		qs.setDelimiter(',');
		qs.setFilePath(fileLocation);
		qs.setColumnTypes(typesMapStr);

		qs.merge(this.qs);
		this.qs = qs;
		return qs;
	}

	/**
	 * Goes through the rows of task data that is held as JSON, with each value
	 * converted to the type of its column.
	 */
	public static class RunPixelTaskDataIterator implements Iterator<IHeadersDataRow> {

		private JsonArray valuesJson = null;
		private String[] headers = null;
		private SemossDataType[] types = null;

		private int curRow = 0;
		private int numRows = 0;
		private int numColumns = 0;

		/**
		 * Starts at the first row.
		 *
		 * @param valuesJson the rows, each an array with one value for every column
		 * @param headers    the names of the columns
		 * @param types      the type of each column, at the same index as in {@code
		 *         headers}, where null is read as text
		 */
		public RunPixelTaskDataIterator(JsonArray valuesJson, String[] headers, SemossDataType[] types) {
			this.valuesJson = valuesJson;

			this.numRows = valuesJson.size();
			this.numColumns = headers.length;
			this.headers = headers;
			this.types = types;
		}

		@Override
		public boolean hasNext() {
			return curRow < numRows;
		}

		@Override
		public IHeadersDataRow next() {
			JsonArray rowJson = this.valuesJson.get(this.curRow).getAsJsonArray();
			Object[] rowValue = new Object[this.numColumns];
			for (int i = 0; i < numColumns; i++) {
				JsonElement element = rowJson.get(i);
				if (element.isJsonNull()) {
					rowValue[i] = null;
				} else if (types[i] == SemossDataType.INT) {
					rowValue[i] = element.getAsLong();
				} else if (types[i] == SemossDataType.DOUBLE) {
					rowValue[i] = element.getAsDouble();
				} else if (types[i] == SemossDataType.BOOLEAN) {
					rowValue[i] = element.getAsBoolean();
				} else if (types[i] == SemossDataType.DATE) {
					rowValue[i] = new SemossDate(element.getAsString(), "yyyy-MM-dd");
				} else if (types[i] == SemossDataType.TIMESTAMP) {
					rowValue[i] = new SemossDate(element.getAsString(), "yyyy-MM-dd HH:mm:ss");
				} else {
					rowValue[i] = element.getAsString();
				}
			}

			this.curRow++;
			IHeadersDataRow row = new HeadersDataRow(this.headers, rowValue);
			return row;
		}

	}

	/**
	 * Gets the JSON text of the response from the value key, or from the first text
	 * that is passed without a key.
	 *
	 * @return the JSON text
	 * @throws IllegalArgumentException when there is no text
	 */
	private String getStringInput() {
		GenRowStruct valGrs = this.store.getGenRowStruct(this.keysToGet[0]);
		if (valGrs != null && !valGrs.isEmpty()) {
			return valGrs.getAllStrValues().get(0);
		}

		valGrs = this.store.getGenRowStruct(PixelDataType.CONST_STRING.toString());
		if (valGrs != null && !valGrs.isEmpty()) {
			return valGrs.getAllStrValues().get(0);
		}

		if (curRow != null && !curRow.isEmpty()) {
			return curRow.getAllStrValues().get(0);
		}

		throw new IllegalArgumentException("No valid string input to serialize");
	}

	/**
	 * Gets which result of the response to use.
	 *
	 * @return the index that was passed in, or -1 for the last result
	 */
	private int getIndex() {
		GenRowStruct valGrs = this.store.getGenRowStruct(this.keysToGet[1]);
		if (valGrs != null && !valGrs.isEmpty()) {
			return (int) ((Number) valGrs.getAllNumericColumns().get(0)).intValue();
		}

		if (curRow != null && !curRow.isEmpty()) {
			List<Object> numbers = curRow.getAllNumericColumns();
			if (!numbers.isEmpty()) {
				return ((Number) numbers.get(0)).intValue();
			}
		}

		return -1;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"This reactor is used to flush a string in the format of the JSON response for the runPixel endpoint."
						+ " It will grab a specific index of the pixel return (or assume last index) to be in the task data format and write that to file and return a query struct for importing that response into a frame")
				.key(DELETE_AFTER_INSIGHT_CLOSE,
						"boolean if this file should be deleted when the insight is closed during the user session");
	}

}
