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
package prerna.reactor.export;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.text.StringEscapeUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.xmlbeans.impl.common.XMLChar;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.InsightFile;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Exports the rows of a task to an XML file. The root element is DataTable.
 * Each row is one line with an element for every column, inside an element for
 * the table when the header names one. Text is written in double quotes, and a
 * missing value is written as null without quotes.
 */
public class ToXmlReactor extends AbstractExportTxtReactor {

	private static final Logger classLogger = LogManager.getLogger(ToXmlReactor.class);

	private static final String CLASS_NAME = ToXmlReactor.class.getName();

	/** The code that stands for a character an element name cannot have. */
	private static final Pattern CHARACTER_CODE = Pattern.compile("_x[0-9A-Fa-f]{4,6}_");

	public ToXmlReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.TASK.getKey(), ReactorKeysEnum.FILE_NAME.getKey(),
				ReactorKeysEnum.FILE_PATH.getKey(), APPEND_TIMESTAMP };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();
		// throw error is user doesn't have rights to export data
		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}
		this.logger = getLogger(CLASS_NAME);
		this.task = getTask();
		this.appendTimestamp = appendTimeStamp();

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);

		// get a random file name
		String prefixName = Utility.normalizePath(this.keyValue.get(ReactorKeysEnum.FILE_NAME.getKey()));
		String exportName = getExportFileName(user, prefixName, "xml", this.appendTimestamp);

		// a file saved in a folder the caller asked for is kept when the insight closes
		String folder = this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());
		this.fileLocation = getExportFile(folder, exportName).getPath();
		insightFile.setDeleteOnInsightClose(ValueUtils.isBlank(folder));

		insightFile.setFilePath(this.fileLocation);
		buildTask();

		// store the insight file
		// in the insight so the FE can download it
		// only from the given insight
		this.insight.addExportFile(downloadKey, insightFile);

		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the xml file"));
		return retNoun;
	}

	/**
	 * Writes the rows of the task to the export file. A task without rows gives a
	 * file with an empty root element.
	 */
	@Override
	protected void buildTask() {
		File f = new File(this.fileLocation);
		try {
			// optimize the query so that it matches the general results on FE
			try {
				this.task.optimizeQuery(-1);
			} catch (Exception e) {
				classLogger.error("Failed to optimize the query of task {}", this.task.getId(), e);
				throw new IllegalArgumentException("Error occurred generating the query to write to the file");
			}

			long start = System.currentTimeMillis();

			// XML without a declaration is read as UTF-8
			try (BufferedWriter bufferedWriter = new BufferedWriter(new FileWriter(f, StandardCharsets.UTF_8))) {
				bufferedWriter.write("<DataTable>\n");

				String[] tables = null;
				String[] columns = null;
				SemossDataType[] types = null;
				int counter = 1;
				while (this.task.hasNext()) {
					IHeadersDataRow row = this.task.next();
					// the headers are the same for every row, so they are read once
					if (columns == null) {
						int size = row.getHeaders().length;
						tables = new String[size];
						columns = new String[size];
						types = new SemossDataType[size];
						readHeaders(this.task.getHeaderInfo(), tables, columns, types);
					}
					bufferedWriter.write(toXmlRow(row.getValues(), tables, columns, types));

					if (counter % 10_000 == 0) {
						logger.info("Finished writing line {}", counter);
					}
					counter++;
				}
				bufferedWriter.write("</DataTable>");
			}

			long end = System.currentTimeMillis();
			logger.info("Time to output file = {} ms", (end - start));
		} catch (Exception e) {
			classLogger.error("Failed to write the export to {}", f, e);
			// a file that is missing rows is not kept
			if (f.exists()) {
				f.delete();
			}
			// the message of a failed write names a folder on the server
			String message = e instanceof IOException ? "Could not write the export file" : e.getMessage();
			throw new IllegalArgumentException(message, e);
		} finally {
			closeTask();
		}
	}

	/**
	 * Reads the element names and the type of each column from the headers of the
	 * task.
	 *
	 * @param headerInfo the headers of the task
	 * @param tables     filled with the element name of the table of each column,
	 *                   or null for a column without one
	 * @param columns    filled with the element name of each column
	 * @param types      filled with the type of each column
	 */
	private static void readHeaders(List<Map<String, Object>> headerInfo, String[] tables, String[] columns,
			SemossDataType[] types) {
		String table = null;
		for (int i = 0; i < columns.length; i++) {
			Map<String, Object> info = headerInfo.get(i);
			String[] header = info.get("header").toString().split("__");
			// a column that names no table belongs to the table of the column before it
			if (header.length > 1) {
				table = toElementName(header[0]);
				columns[i] = toElementName(header[1]);
			} else {
				columns[i] = toElementName(header[0]);
			}
			tables[i] = table;

			Object type = info.containsKey("dataType") ? info.get("dataType") : info.get("type");
			types[i] = type == null ? SemossDataType.STRING : SemossDataType.convertStringToDataType(type.toString());
		}
	}

	/**
	 * Writes one row as a line of XML.
	 *
	 * @param values  the values of the row
	 * @param tables  the element name of the table of each column, or null
	 * @param columns the element name of each column
	 * @param types   the type of each column
	 * @return the line, with its line break
	 */
	private static String toXmlRow(Object[] values, String[] tables, String[] columns, SemossDataType[] types) {
		StringBuilder builder = new StringBuilder();
		String openTable = null;
		for (int i = 0; i < columns.length; i++) {
			// columns of the same table that follow each other share its element
			if (tables[i] != null && !tables[i].equals(openTable)) {
				if (openTable != null) {
					builder.append("</").append(openTable).append(">");
				}
				openTable = tables[i];
				builder.append("<").append(openTable).append(">");
			}
			builder.append("<").append(columns[i]).append(">");
			if (Utility.isNullValue(values[i])) {
				builder.append("null");
			} else if (types[i] == SemossDataType.STRING) {
				// a quote inside the text is doubled, so the closing quote is clear
				String text = values[i].toString().replace("\"", "\"\"");
				builder.append("\"").append(StringEscapeUtils.escapeXml10(text)).append("\"");
			} else {
				builder.append(StringEscapeUtils.escapeXml10(values[i].toString()));
			}
			builder.append("</").append(columns[i]).append(">");
		}
		if (openTable != null) {
			builder.append("</").append(openTable).append(">");
		}
		return builder.append("\n").toString();
	}

	/**
	 * Turns the name of a table or column into a valid element name. A character
	 * that an element name cannot have is written as its code, the way databases
	 * write it: "Total Sales" becomes "Total_x0020_Sales". A name that already
	 * holds text like such a code has the first character of that text written as a
	 * code too, so two different names stay different.
	 *
	 * @param name the name of a table or column
	 * @return the element name
	 */
	private static String toElementName(String name) {
		StringBuilder element = new StringBuilder();
		Matcher code = CHARACTER_CODE.matcher(name);
		int character;
		for (int i = 0; i < name.length(); i += Character.charCount(character)) {
			character = name.codePointAt(i);
			// a digit, for example, is allowed in a name but not as its first character
			boolean allowed = element.isEmpty() ? XMLChar.isNCNameStart(character) : XMLChar.isNCName(character);
			if (allowed && !code.region(i, name.length()).lookingAt()) {
				element.appendCodePoint(character);
			} else {
				element.append(String.format("_x%04X_", character));
			}
		}
		return element.isEmpty() ? "_" : element.toString();
	}

}
