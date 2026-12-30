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
package prerna.engine.impl.web;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.commons.lang3.math.NumberUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.json.JsonAPIEngine;
import prerna.util.Utility;

/**
 * Reads a table on a web page. The settings of the engine give the URL of the
 * page and say which of its tables to read. A table is found by its id, by its
 * class and number, or by its number among all the tables of the page. A query
 * names the headers of the columns to read.
 */
public class WebScrapeEngine extends JsonAPIEngine {

	private static final Logger classLogger = LogManager.getLogger(WebScrapeEngine.class);

	/**
	 * The setting for the position of the table, starting at 0. It counts the
	 * tables of the page, or the elements that have the class in
	 * {@link #TABLE_CLASS}.
	 */
	public static final String TABLE_NUMBER = "table_number";
	/** The setting for the id of the table. */
	public static final String TABLE_ID = "table_id";
	/** The setting for the class of the table. */
	public static final String TABLE_CLASS = "table_class";

	/**
	 * Returns {@code WEB}.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.WEB;
	}

	/**
	 * Creates the wrapper that reads the rows of the table.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new WebWrapper();
	}

	/**
	 * Reads the columns of a table. The query is the headers of the columns with a
	 * semicolon between them. A header can also be {@code header=value}, and only
	 * the part before the equals sign is used.
	 * <p>
	 * Returns a {@code Map} with the headers as {@code HEADERS}, the types as
	 * {@code TYPES} and a list of text arrays as {@code ROWS}. It is empty when the
	 * table number is not a number, which is logged.
	 */
	@Override
	public Object execQuery(String query) {
		Map<String, Object> retHash = new HashMap<>();
		try {
			String url = smssProp.getProperty(INPUT_URL);
			String method = "get";
			if (smssProp.containsKey(INPUT_METHOD)) {
				method = smssProp.getProperty(INPUT_METHOD);
			}

			InputStream is = null;

			if (method.equalsIgnoreCase("get")) {
				is = doGetI(url);
			} else {
				is = doPostI(new HashMap<>());
			}

			Document doc = Jsoup.parse(is, "UTF-8", "");

			Element thisTable = null;

			if (smssProp.containsKey(TABLE_CLASS)) {
				// this is a get by class
				String className = smssProp.getProperty(TABLE_CLASS);
				int tableNum = Integer.parseInt(smssProp.getProperty(TABLE_NUMBER).trim());

				Elements allTables = doc.getElementsByClass(className);

				thisTable = allTables.get(tableNum);
			} else if (smssProp.containsKey(TABLE_ID)) {
				// get the table by id
				String id = smssProp.getProperty(TABLE_ID);

				thisTable = doc.getElementById(id);

			} else {
				// this is just table by tag
				int tableNum = Integer.parseInt(smssProp.get(TABLE_NUMBER) + "");

				Elements allTables = doc.getElementsByTag("table");

				thisTable = allTables.get(tableNum);
			}

			// the headers are read with a request of their own
			String[] headers = getHeaders(url, smssProp);
			Integer[] selectedIndex = null;
			String[] selectedHeaders = null;
			if (query != null) {
				List<String> headersList = Arrays.asList(headers);
				String[] selectCols = query.split(";");
				selectedIndex = new Integer[selectCols.length];
				selectedHeaders = new String[selectCols.length];
				// get indexes of columns the user has selected
				for (int i = 0; i < selectCols.length; i++) {
					String[] headerSplit = selectCols[i].split("=");
					classLogger.debug("Selected header and value: {}", Arrays.toString(headerSplit));
					String header = headerSplit[0].trim();
					selectedIndex[i] = headersList.indexOf(header);
					selectedHeaders[i] = header;
				}
			} else {
				throw new IllegalArgumentException("Must select one or more values from table headers!");
			}
			List<String[]> values = collectValues(thisTable.getElementsByTag("tr"), headers,
					Arrays.asList(selectedIndex));

			// the headers are in the order of the query, and so are the values of each row
			if (selectedHeaders != null) {
				retHash.put("HEADERS", selectedHeaders);
			} else {
				retHash.put("HEADERS", headers);
			}
			String[] types = getWebTypes(values);
			retHash.put("ROWS", values);
			retHash.put("TYPES", types);

		} catch (NumberFormatException e) {
			classLogger.error("The table number of engine {} is not a number",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		} catch (IOException ioe) {
			classLogger.error("Failed to read the page of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), ioe);
		}
		return retHash;
	}

	/**
	 * Reads the headers of a table on a page.
	 *
	 * @param url      the URL of the page for a GET request; a POST request goes to
	 *                 the URL in the settings of this engine
	 * @param aliasMap the settings that say how to request the page and which table
	 *                 to read
	 * @return the texts of the header cells in the first row, reduced to letters,
	 *         digits and underscores; or null when the table has no rows or cannot
	 *         be read
	 */
	public String[] getHeaders(String url, Map aliasMap) {
		String[] headers = null;
		try {
			String method = "get";
			if (aliasMap.containsKey(INPUT_METHOD)) {
				method = (String) aliasMap.get(INPUT_METHOD);
			}

			InputStream is = null;

			if (method.equalsIgnoreCase("get")) {
				is = doGetI(url);
			} else {
				is = doPostI(new HashMap<>());
			}

			Document doc = Jsoup.parse(is, "UTF-8", "");

			Element thisTable = null;

			if (aliasMap.containsKey(TABLE_CLASS)) {
				// this is a get by class
				String className = (String) aliasMap.get(TABLE_CLASS);
				int tableNum = Integer.parseInt(aliasMap.get(TABLE_NUMBER) + "");

				Elements allTables = doc.getElementsByClass(className);

				thisTable = allTables.get(tableNum);
			} else if (aliasMap.containsKey(TABLE_ID)) {
				// get the table by id
				String id = (String) aliasMap.get(TABLE_ID);

				thisTable = doc.getElementById(id);

			} else {
				// this is just table by tag
				int tableNum = Integer.parseInt(aliasMap.get(TABLE_NUMBER) + "");

				Elements allTables = doc.getElementsByTag("table");

				thisTable = allTables.get(tableNum);
			}

			// the headers are the th cells of the first row
			Elements allRows = thisTable.getElementsByTag("tr");
			if (allRows != null && !allRows.isEmpty()) {
				Elements firstRow = allRows.get(0).getElementsByTag("th");
				headers = collectHeaders(firstRow);
			}
		} catch (Exception ex) {
			classLogger.error("Failed to read the headers of the table on page {}", Utility.cleanLogString(url), ex);
		}

		return headers;
	}

	/**
	 * Counts the tables on a page.
	 *
	 * @param url      the URL of the page for a GET request; a POST request goes to
	 *                 the URL in the settings of this engine
	 * @param aliasMap the settings that say how to request the page
	 * @return the number of tables, or 0 when the page cannot be read
	 */
	public int getNumTables(String url, Map aliasMap) {
		int tables = 0;
		try {
			String method = "get";
			if (aliasMap.containsKey(INPUT_METHOD)) {
				method = (String) aliasMap.get(INPUT_METHOD);
			}

			InputStream is = null;

			// a page is requested with GET unless the settings name another method
			if (method.equalsIgnoreCase("get")) {
				is = doGetI(url);
			} else {
				is = doPostI(new HashMap<>());
			}

			Document doc = Jsoup.parse(is, "UTF-8", "");

			tables = doc.getElementsByTag("table").size();
		} catch (Exception ex) {
			classLogger.error("Failed to count the tables on page {}", Utility.cleanLogString(url), ex);
		}

		return tables;
	}

	/**
	 * Collects the texts of the header cells.
	 *
	 * @param headers the cells
	 * @return the texts, reduced to letters, digits and underscores
	 */
	public String[] collectHeaders(Elements headers) {
		String[] headerList = new String[headers.size()];

		for (int headerIndex = 0; headerIndex < headers.size(); headerIndex++) {
			headerList[headerIndex] = Utility.makeAlphaNumeric(headers.get(headerIndex).text());
		}

		return headerList;

	}

	/**
	 * Reads the values of the rows below the header. The text of a cell that spans
	 * several rows is used for each of those rows.
	 *
	 * @param values                 the rows of the table, with the header first
	 * @param headerList             the headers of the table; the positions alone
	 *                               decide what is read
	 * @param selectedHeaderIndicies the positions of the columns to read, starting
	 *                               at 0
	 * @return the rows, each an array of texts with one place for each selected
	 *         column
	 */
	public List collectValues(Elements values, String[] headerList, List<Integer> selectedHeaderIndicies) {
		int rowIndex = 0;

		List<String[]> valueList = new Vector();

		// the text of each cell that goes on into the next rows, and for how many more
		// rows, by the position of its column
		Map<Integer, String> rowColValue = new HashMap<>();
		Map<Integer, Integer> rowSpanCount = new HashMap<>();

		// the first row has the headers
		for (rowIndex = 1; rowIndex < values.size(); rowIndex++) {
			Element thisRow = values.get(rowIndex);
			// a row can have header cells among its values, so all of its cells are read
			Elements cols = thisRow.children();

			String[] oneRow = new String[selectedHeaderIndicies.size()];
			int colIndex = 0;
			// int colspancount = -1;
			// String colSpanData = null;
			boolean dataFilled = false;
			for (Integer headerIndex : selectedHeaderIndicies) {
//				colIndex = selectedHeaderIndicies
				if (rowColValue.containsKey(headerIndex)) {
					// need to use this value for the header
					oneRow[headerIndex] = rowColValue.get(headerIndex);
					int numrows = rowSpanCount.get(headerIndex);
					numrows--;
					if (numrows == 0) {
						rowColValue.remove(headerIndex);
						rowSpanCount.remove(headerIndex);
					} else {
						rowSpanCount.put(headerIndex, numrows);
						// move the header forward
						// headerIndex++;
					}
				}
				/*
				 * if(headerIndex < colspancount) { // when a actual data comes need to see what
				 * is coming oneRow[headerIndex] = colSpanData; }
				 */
				else if (cols.size() > headerIndex) {
					dataFilled = true;
					Element thisCol = cols.get(headerIndex);
					oneRow[colIndex] = thisCol.text();
					colIndex++;

					// get the attribute to see if it a row span
					String rowspan = thisCol.attr("rowspan");
					if (rowspan != null && rowspan.length() > 0) {
						int numrows = Integer.parseInt(rowspan);
						// remove for this row we just saw
						numrows--;
						rowColValue.put(headerIndex, thisCol.text());
						rowSpanCount.put(headerIndex, numrows);
					}

					/*
					 * String colspan = thisCol.attr("colspan"); if(colspan != null &&
					 * colspan.length() > 0) { colspancount = Integer.parseInt(colspan); }
					 */

				}
			}
			// a row with no cell of its own in the selected columns is left out
			if (dataFilled) {
				valueList.add(oneRow);
			}
		}
		/*
		 * while(rowIndex < values.size()) { String [] oneRow = new
		 * String[headerList.length]; for(int headerIndex = 0;headerIndex <
		 * headerList.length;headerIndex++) { oneRow[headerIndex] =
		 * values.get(rowIndex).text(); rowIndex++; } valueList.add(oneRow); }
		 */ // valueList.set(0, headerList);
		return valueList;

	}

	/**
	 * Finds the type of each column from the first rows. A column is a number when
	 * at least half of its values are whole numbers without a sign.
	 *
	 * @param values the rows, which cannot be empty
	 * @return {@code int} or {@code String} for each column
	 */
	public String[] getWebTypes(List<String[]> values) {
		// the first 10 rows are enough to choose a type
		int rowLimit = 10;

		if (values.size() <= 10) {
			rowLimit = values.size();
		}

		String[] oneRow = values.get(0);

		String[] typeList = new String[oneRow.length];

		int[] stringCount = new int[oneRow.length];
		int[] intCount = new int[oneRow.length];

		for (int rowIndex = 0; rowIndex < rowLimit; rowIndex++) {
			oneRow = values.get(rowIndex);

			for (int colIndex = 0; colIndex < oneRow.length; colIndex++) {
				if (rowIndex == 0) {
					stringCount[colIndex] = 0;
					intCount[colIndex] = 0;
				}

				String thisValue = oneRow[colIndex];
				if (NumberUtils.isDigits(thisValue)) {
					intCount[colIndex] = intCount[colIndex] + 1;
				} else {
					stringCount[colIndex] = stringCount[colIndex] + 1;
				}

			}
		}

		for (int colIndex = 0; colIndex < intCount.length; colIndex++) {
			if (stringCount[colIndex] > intCount[colIndex]) {
				typeList[colIndex] = "String";
			} else {
				typeList[colIndex] = "int";
			}

		}

		return typeList;
	}
}
