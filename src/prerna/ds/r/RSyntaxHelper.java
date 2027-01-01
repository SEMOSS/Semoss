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
package prerna.ds.r;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Vector;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.om.HeadersException;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.Join;
import prerna.util.Utility;

/**
 * Builds the pieces of R script that frames, filters and uploads run: column
 * vectors, type changes, merges, reading and writing files, and the translation
 * of Java date formats to R ones. Nothing here runs R.
 */
public class RSyntaxHelper {

	private static final Logger classLogger = LogManager.getLogger(RSyntaxHelper.class);
	private static Map<String, String> javaRDatTimeTranslationMap = new HashMap<String, String>();

	static {
		javaRDatTimeTranslationMap.put("y2", "%y"); // yr without century (2 digits)
		javaRDatTimeTranslationMap.put("Y2", "%y"); // yr without century (2 digits)
		javaRDatTimeTranslationMap.put("y4", "%Y"); // full yr (4 digits)
		javaRDatTimeTranslationMap.put("Y4", "%Y"); // full yr (4 digits)
		javaRDatTimeTranslationMap.put("M1", "%m"); // Numerical month
		javaRDatTimeTranslationMap.put("M2", "%m"); // Numerical month
		javaRDatTimeTranslationMap.put("M3", "%b"); // Abbreviated month name
		javaRDatTimeTranslationMap.put("M+", "%B"); // Full month name
		javaRDatTimeTranslationMap.put("d", "%d"); // Day in month
		javaRDatTimeTranslationMap.put("D", "%j"); // Day in year
		javaRDatTimeTranslationMap.put("E3", "%a"); // Abbreviate day name in week
		javaRDatTimeTranslationMap.put("E", "%A"); // Full day name in week
		javaRDatTimeTranslationMap.put("u", "%u"); // Day number of week (1 = Monday, ..., 7 = Sunday)
		javaRDatTimeTranslationMap.put("a", "%p"); // AM/PM --- need to be used with %I not %H
		javaRDatTimeTranslationMap.put("H", "%H"); // Hour in day (0-23)
		javaRDatTimeTranslationMap.put("h", "%I"); // Hour in am/pm (1-12)
		javaRDatTimeTranslationMap.put("m", "%M"); // Minute in hour
		javaRDatTimeTranslationMap.put("s", "%S"); // Second in minute
		javaRDatTimeTranslationMap.put("S", "%OS"); // Millisecond
		javaRDatTimeTranslationMap.put("Z", "%z"); // tz (-0800)
		javaRDatTimeTranslationMap.put("X", "%z"); // tz (-08; -0800; -08:00)
		// Java letters without an entry: G (era), w (week in year), W (week in month),
		// F (day of week in month), k (hour 1-24) and K (hour 0-11)
		// TODO z, a time zone name such as PST,
		// needs to be handled via the tz parameter
	}

	private RSyntaxHelper() {

	}

	/**
	 * Writes text as an R string, in double quotes and with every character that
	 * means something in one escaped, so R reads back exactly the text. This is how
	 * a value that a caller or a file system names, such as a path or a column,
	 * goes into a script.
	 *
	 * @param value the text, or null
	 * @return the R string, or {@code NULL} for null
	 * @throws IllegalArgumentException when the text holds a null character, which
	 *                                  an R string cannot
	 */
	public static String quote(String value) {
		if (value == null) {
			return "NULL";
		}
		StringBuilder quoted = new StringBuilder("\"");
		for (char c : value.toCharArray()) {
			switch (c) {
			case '\\' -> quoted.append("\\\\");
			case '"' -> quoted.append("\\\"");
			case '\n' -> quoted.append("\\n");
			case '\r' -> quoted.append("\\r");
			case '\t' -> quoted.append("\\t");
			case '\0' -> throw new IllegalArgumentException("A null character cannot be used in an R script");
			default -> {
				if (Character.isISOControl(c)) {
					quoted.append(String.format("\\u%04x", (int) c));
				} else {
					quoted.append(c);
				}
			}
			}
		}
		return quoted.append('"').toString();
	}

	/**
	 * Writes the path of a file or folder as an R string, with forward slashes, as
	 * {@link #quote(String)} does for any text.
	 *
	 * @param path the path
	 * @return the R string
	 */
	private static String quotePath(String path) {
		return quote(path.replace("\\", "/"));
	}

	/**
	 * Convert a java object[] into a r column vector. Strings and factors are
	 * written as R strings, as {@link #quote(String)} does.
	 *
	 * @param row      The object[] to convert
	 * @param dataType The data type for each entry in the object[]
	 * @return String containing the equivalent r column vector
	 */
	public static String createRColVec(Object[] row, SemossDataType[] dataType) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = row.length;
		for (; i < size; i++) {
			if (dataType[i] == SemossDataType.STRING || dataType[i] == SemossDataType.FACTOR) {
				str.append(quote(String.valueOf(row[i])));
			} else {
				str.append(row[i]);
			}
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Convert a java list into a r column vector. Strings and factors are written
	 * as R strings, as {@link #quote(String)} does, and numbers with every digit
	 * they have.
	 *
	 * @param row                 The values to convert
	 * @param dataType            The data type of every value, or null to write
	 *                            only the String values as R strings
	 * @param additionalParameter Useful on timestamp where we need to define the
	 *                            timezone, tz()
	 * @return String containing the equivalent r column vector
	 */
	public static String createRColVec(List<Object> row, SemossDataType dataType, String additionalParameter) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = row.size();
		for (; i < size; i++) {
			if (SemossDataType.STRING == dataType || SemossDataType.FACTOR == dataType) {
				str.append(quote(String.valueOf(row.get(i))));
			} else if (SemossDataType.INT == dataType || SemossDataType.DOUBLE == dataType) {
				str.append(formatNumber(row.get(i)));
			} else if (SemossDataType.DATE == dataType) {
				str.append("as.Date(").append(quote(row.get(i).toString())).append(", format='%Y-%m-%d')");
			} else if (SemossDataType.TIMESTAMP == dataType) {
				if (additionalParameter != null && !additionalParameter.isEmpty()) {
					str.append("as.POSIXct(").append(quote(row.get(i).toString()))
							.append(", format='%Y-%m-%d %H:%M:%OS', ").append(additionalParameter).append(")");
				} else {
					str.append("as.POSIXct(").append(quote(row.get(i).toString()))
							.append(", format='%Y-%m-%d %H:%M:%OS')");
				}
			} else {
				// just in case this is not defined yet...
				// see the type of the value and add it in based on that
				if (row.get(i) instanceof String text) {
					str.append(quote(text));
				} else {
					str.append(row.get(i));
				}
			}
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Builds an R vector of strings. Each value is put in quotes, so it stays one
	 * value whatever is in it.
	 *
	 * @param grs the values, which are turned into text
	 * @return the vector, such as {@code c("a","b")}
	 */
	public static String createStringRColVec(GenRowStruct grs) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = grs.size();
		for (; i < size; i++) {
			str.append(quote(String.valueOf(grs.get(i))));
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Builds an R vector of strings. Each value is put in quotes, so it stays one
	 * value whatever is in it.
	 *
	 * @param values the values
	 * @return the vector, such as {@code c("a","b")}
	 */
	public static String createStringRColVec(List<String> values) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = values.size();
		for (; i < size; i++) {
			str.append(quote(String.valueOf(values.get(i))));
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Builds an R vector of strings. Each value is put in quotes, so it stays one
	 * value whatever is in it.
	 *
	 * @param values the values
	 * @return the vector, such as {@code c("a", "b")}
	 */
	public static String createStringRColVec(Collection<String> values) {
		StringBuilder str = new StringBuilder("c(");
		// add the first element
		Iterator<String> iterator = values.iterator();
		if (iterator.hasNext()) {
			str.append(quote(String.valueOf(iterator.next())));
		}
		// add a comma and then the first element
		while (iterator.hasNext()) {
			str.append(", ").append(quote(String.valueOf(iterator.next())));
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Builds an R vector of strings. Each value is put in quotes, so it stays one
	 * value whatever is in it.
	 *
	 * @param row the values, which are turned into text
	 * @return the vector, such as {@code c("a","b")}
	 */
	public static String createStringRColVec(Object[] row) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = row.length;
		for (; i < size; i++) {
			str.append(quote(String.valueOf(row[i])));
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Builds an R vector of whole numbers, without quotes.
	 *
	 * @param row the numbers
	 * @return the vector, such as {@code c(1,2)}
	 */
	public static String createStringRColVec(Integer[] row) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = row.length;
		for (; i < size; i++) {
			str.append(row[i]);
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Builds an R vector of decimal numbers, without quotes.
	 *
	 * @param row the numbers
	 * @return the vector, such as {@code c(1.5,2.0)}
	 */
	public static String createStringRColVec(Double[] row) {
		StringBuilder str = new StringBuilder("c(");
		int i = 0;
		int size = row.length;
		for (; i < size; i++) {
			str.append(row[i]);
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append(")");
		return str.toString();
	}

	/**
	 * Convert a java object[] into a r ordered factor col
	 *
	 * @param row           The object[] to convert
	 * @param orderedLevels The ordering of the factor, with {@code +++} between the
	 *                      levels
	 * @return String containing the equivalent r column vector
	 */
	public static String createOrderedRFactor(Object[] row, String orderedLevels) {
		StringBuilder str = new StringBuilder();
		String vectorParameter = createStringRColVec(row);
		Object[] orderedLevelsSplit = orderedLevels.split("+++");
		if (orderedLevelsSplit.length < 2) {
			throw new RuntimeException("Ordered levels of a factor must contain 2 or more items.");
		} else {
			String orderLevelsVector = createStringRColVec(orderedLevelsSplit);
			str.append("factor(" + vectorParameter + ", ordered = TRUE, levels = " + orderLevelsVector + ");");

		}
		return str.toString();
	}

	/**
	 * Convert a java object[] into a r ordered factor col
	 *
	 * @param row                The object[] to convert
	 * @param orderedLevels      The ordering of the factor, with {@code +++}
	 *                           between the levels
	 * @param orderedLevelLabels Corresponding labels of the ordered levels of the
	 *                           factor, with {@code +++} between them
	 * @return String containing the equivalent r column vector
	 */
	public static String createOrderedRFactor(Object[] row, String orderedLevels, String orderedLevelLabels) {
		StringBuilder str = new StringBuilder();
		String vectorParameter = createStringRColVec(row);
		Object[] orderedLevelsSplit = orderedLevels.split("+++");
		Object[] orderedLevelLabelsSplit = orderedLevelLabels.split("+++");
		if (orderedLevelsSplit.length != orderedLevelLabelsSplit.length) {
			throw new RuntimeException("Counts of ordered levels and the corresponding labels must be equal.");
		} else if (orderedLevelsSplit.length < 2) {
			throw new RuntimeException("Ordered levels/labels of a factor must contain 2 or more items.");
		} else {
			String orderLevelsVector = createStringRColVec(orderedLevelsSplit);
			str.append("factor(" + vectorParameter + ", ordered = TRUE, levels = " + orderLevelsVector + "), labels = "
					+ orderedLevelLabelsSplit + ");");
		}
		return str.toString();
	}

	/**
	 * Builds the script that returns the levels of a factor column as one text, in
	 * order and with {@code +++} between them.
	 *
	 * @param tableName the variable of the table
	 * @param colName   the factor column
	 * @return the script
	 */
	public static String getOrderedLevelsFromRFactorCol(String tableName, String colName) {
		StringBuilder str = new StringBuilder();
		str.append("paste(levels(" + tableName + "$" + colName + "), collapse = '+++');");
		return str.toString();
	}

	////////////////////////////////////////////////
	// Data frame changes
	/////////////////////////////////////////////////
	/**
	 * Builds the script that renames every column of a frame to the cleaned form of
	 * its name, as {@link HeadersException} cleans them.
	 *
	 * @param frameName the variable of the frame
	 * @param colNames  the names of all the columns, in the order they have in the
	 *                  frame
	 * @return the script
	 */
	public static String cleanFrameHeaders(String frameName, String[] colNames) {
		HeadersException headerChecker = HeadersException.getInstance();
		colNames = headerChecker.getCleanHeaders(colNames);
		// update frame header names in R
		String rColNames = "";
		for (int i = 0; i < colNames.length; i++) {
			rColNames += "\"" + colNames[i] + "\"";
			if (i < colNames.length - 1) {
				rColNames += ", ";
			}
		}
		String script = "colnames(" + frameName + ") <- c(" + rColNames + ");";
		return script;
	}

	/**
	 * Builds the script that renames one column. Nothing changes when the table
	 * does not have the column.
	 *
	 * @param tableName the variable of the table
	 * @param oldHeader the name the column has
	 * @param newHeader the name to give it
	 * @return the script
	 */
	public static String alterColumnName(String tableName, String oldHeader, String newHeader) {
		StringBuilder str = new StringBuilder();
		str.append("colnames(" + tableName + ")[which(names(" + tableName + ") == \"" + oldHeader + "\")] <- \""
				+ newHeader + "\";");
		return str.toString();
	}

	/**
	 * Builds the script that renames several columns with {@code setnames}.
	 *
	 * @param tableName  the variable of the data table
	 * @param oldHeaders the names the columns have
	 * @param newHeaders the names to give them, in the same order
	 * @return the script
	 */
	public static String alterColumnNames(String tableName, String[] oldHeaders, String[] newHeaders) {
		StringBuilder str = new StringBuilder();
		str.append("setnames(" + tableName + ",old=" + createStringRColVec(oldHeaders) + ",new="
				+ createStringRColVec(newHeaders) + ");");
		return str.toString();
	}

	/**
	 * Builds the script that converts a column to a type. Dates and timestamps are
	 * read with their default format.
	 *
	 * @param tableName the variable of the table
	 * @param colName   the column
	 * @param type      the type to convert to
	 * @return the script
	 * @throws IllegalArgumentException when there is no conversion to the type,
	 *                                  such as for a boolean
	 */
	public static String alterColumnType(String tableName, String colName, SemossDataType type) {
		if (type == SemossDataType.INT) {
			return alterColumnTypeToInteger(tableName, colName);
		} else if (type == SemossDataType.DOUBLE) {
			return alterColumnTypeToNumeric(tableName, colName);
		} else if (type == SemossDataType.STRING) {
			return alterColumnTypeToCharacter(tableName, colName);
		} else if (type == SemossDataType.FACTOR) {
			return alterColumnTypeToFactor(tableName, colName);
		} else if (type == SemossDataType.DATE) {
			return alterColumnTypeToDate(tableName, null, colName);
		} else if (type == SemossDataType.TIMESTAMP) {
			return alterColumnTypeToDateTime(tableName, null, colName);
		}
		throw new IllegalArgumentException("Unable to convert column to specified type");
	}

	/**
	 * Builds the script that converts a column to text.
	 *
	 * @param tableName the variable of the table
	 * @param colName   the column
	 * @return the script
	 */
	public static String alterColumnTypeToCharacter(String tableName, String colName) {
		// will generate a string similar to
		// "datatable$Revenue_International <-
		// as.character(datatable$Revenue_International)"
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append("$").append(colName).append(" <- ").append("as.character(").append(tableName)
				.append("$").append(colName).append(")");
		return builder.toString();
	}

	/**
	 * Builds the script that converts several columns of a data table to text.
	 *
	 * @param tableName the variable of the data table
	 * @param colName   the columns
	 * @return the script
	 */
	public static String alterColumnTypeToCharacter(String tableName, List<String> colName) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(colName, "','")
				+ "')) := lapply(.SD, as.character), .SDcols = c('" + StringUtils.join(colName, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Builds the script that converts a column to a factor.
	 *
	 * @param tableName the variable of the table
	 * @param colName   the column
	 * @return the script
	 */
	public static String alterColumnTypeToFactor(String tableName, String colName) {
		// will generate a string similar to
		// "datatable$Revenue_International <-
		// as.factor(datatable$Revenue_International)"
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append("$").append(colName).append(" <- ").append("as.factor(").append(tableName)
				.append("$").append(colName).append(")");
		return builder.toString();
	}

	/**
	 * Builds the script that converts several columns of a data table to factors.
	 *
	 * @param tableName the variable of the data table
	 * @param colName   the columns
	 * @return the script
	 */
	public static String alterColumnTypeToFactor(String tableName, List<String> colName) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(colName, "','")
				+ "')) := lapply(.SD, as.factor), .SDcols = c('" + StringUtils.join(colName, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Converts a R column type to numeric
	 * 
	 * @param tableName The name of the R table
	 * @param colName   The name of the column
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToNumeric(String tableName, String colName) {
		// will generate a string similar to
		// "datatable$Revenue_International <-
		// as.numeric(as.character(datatable$Revenue_International))"
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append("$").append(colName).append(" <- ").append("as.numeric(as.character(")
				.append(tableName).append("$").append(colName).append("))");
		return builder.toString();
	}

	/**
	 * Converts several columns of a data table to numeric
	 *
	 * @param tableName The name of the R table
	 * @param colName   The names of the columns
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToNumeric(String tableName, List<String> colName) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(colName, "','")
				+ "')) := lapply(.SD, as.numeric), .SDcols = c('" + StringUtils.join(colName, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Converts a R column type to boolean
	 * 
	 * @param tableName The name of the R table
	 * @param colName   The name of the column
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToBoolean(String tableName, String colName) {
		// will generate a string similar to
		// "datatable$Revenue_International <-
		// as.logical(datatable$Revenue_International)"
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append("$").append(colName).append(" <- ").append("as.logical(").append(tableName)
				.append("$").append(colName).append(")");
		return builder.toString();
	}

	/**
	 * Converts several columns of a data table to boolean
	 *
	 * @param tableName The name of the R table
	 * @param colName   The names of the columns
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToBoolean(String tableName, List<String> colName) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(colName, "','")
				+ "')) := lapply(.SD, as.logical), .SDcols = c('" + StringUtils.join(colName, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Converts a R column type to integer
	 *
	 * @param tableName The name of the R table
	 * @param colName   The name of the column
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToInteger(String tableName, String colName) {
		// will generate a string similar to
		// "datatable$Revenue_International <-
		// as.integer(as.character(datatable$Revenue_International))"
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append("$").append(colName).append(" <- ").append("as.integer(as.character(")
				.append(tableName).append("$").append(colName).append("))");
		return builder.toString();
	}

	/**
	 * Converts several columns of a data table to integer
	 *
	 * @param tableName The name of the R table
	 * @param colName   The names of the columns
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToInteger(String tableName, List<String> colName) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(colName, "','")
				+ "')) := lapply(.SD, as.integer), .SDcols = c('" + StringUtils.join(colName, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Converts a R column type to date
	 *
	 * @param tableName The name of the R table
	 * @param format    The R date format, or null for {@code %Y-%m-%d}. Anything
	 *                  after a {@code |}, as
	 *                  {@link #translateJavaRDateTimeFormat(String)} adds it, is
	 *                  left out
	 * @param colName   The name of the column
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToDate(String tableName, String format, String colName) {
		if (format == null) {
			format = "%Y-%m-%d";
		}

		String[] parsedFormat = format.split("\\|");
		// will generate a string similar to
		// "datatable$Birthday <- as.Date(as.character(datatable$Birthday), format =
		// '%m/%d/%Y')"
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "$" + colName + "<- as.Date(" + tableName + "$" + colName + ", format = '"
				+ parsedFormat[0] + "')");
		return builder.toString();
	}

	/**
	 * Converts several columns of a data table to date
	 *
	 * @param tableName The name of the R table
	 * @param format    The R date format, or null for {@code %Y-%m-%d}. Anything
	 *                  after a {@code |}, as
	 *                  {@link #translateJavaRDateTimeFormat(String)} adds it, is
	 *                  left out
	 * @param cols      The names of the columns
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToDate(String tableName, String format, List<String> cols) {
		if (format == null) {
			format = "%Y-%m-%d";
		}

		// leave out the milliseconds option
		String[] parsedFormat = format.split("\\|");
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(cols, "','") + "')) := "
				+ "lapply(.SD, function(x) as.Date(x, format='" + parsedFormat[0] + "')), " + ".SDcols = c('"
				+ StringUtils.join(cols, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Builds the script that turns columns holding Excel day numbers into dates. A
	 * column with a value that is not a number is left as it is.
	 *
	 * @param tableName the variable of the data table
	 * @param cols      the columns
	 * @return two entries: the script, and the R variable that holds the names of
	 *         the converted columns after it runs
	 */
	public static List<String> alterColumnTypeToDate_Excel(String tableName, List<String> cols) {
		List<String> dateExcelR = new ArrayList<String>();
		StringBuilder builder = new StringBuilder();
		String convertedDateCols_R = "convertedDateCols" + Utility.getRandomString(6);
		String convertedDateColsList_R = "convertedDateColsList" + Utility.getRandomString(6);

		// append the function that will handle dates that have been translated into a
		// numerical value during read.xlsx2 upload
		builder.append("clean_convertToDate_function <- function(x){	cleanCol <- gsub('^\\\\s*$', 'NA', " + tableName
				+ "[[x]]) " + "%>% .[!is.na(.) & . != 'NA' & . != 'null' & . != 'NULL'];"
				+ "if (all(!is.na(as.numeric(cleanCol)))) as.Date('1900-01-01') + as.numeric(" + tableName
				+ "[[x]]) - 2 else 'NOTHING' };");
		// call the function above and sort columns by whether they were handled by the
		// function
		builder.append(convertedDateCols_R + " <- lapply(c('" + StringUtils.join(cols, "','")
				+ "'), clean_convertToDate_function);");
		builder.append(convertedDateColsList_R + " <- c('" + StringUtils.join(cols, "','") + "')[-grep('NOTHING',"
				+ convertedDateCols_R + ")];");
		// update columns via the outputs of the function
		builder.append(
				"if (length(" + convertedDateColsList_R + ") > 0) " + tableName + "[, (" + convertedDateColsList_R
						+ ") := lapply(" + "setdiff(seq(1,length(" + convertedDateCols_R + ")), grep('NOTHING',"
						+ convertedDateCols_R + ")), " + "function(x) unlist(" + convertedDateCols_R + "[[x]] ))];");

		// clean up variables/functions
		builder.append("rm(clean_convertToDate_function," + convertedDateCols_R + "); gc()");

		// prep return list
		dateExcelR.add(builder.toString());
		dateExcelR.add(convertedDateColsList_R);

		return dateExcelR;
	}

	/**
	 * Converts a R column type to timestamp, and sets how many digits of a second R
	 * shows
	 *
	 * @param tableName The name of the R table
	 * @param format    The R format, a {@code |} and the number of digits of a
	 *                  second, as {@link #translateJavaRDateTimeFormat(String)}
	 *                  returns it, or null for {@code %Y-%m-%d %H:%M:%OS|NULL}
	 * @param colName   The name of the column
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToDateTime(String tableName, String format, String colName) {
		if (format == null) {
			format = "%Y-%m-%d %H:%M:%OS|NULL";
		}
		String[] parsedFormat = format.split("\\|");
		StringBuilder builder = new StringBuilder();
		builder.append("options(digits.secs=" + parsedFormat[1] + ");");
		builder.append(tableName + "$" + colName + "<- as.POSIXct(fast_strptime(" + tableName + "$" + colName
				+ ", format = '" + parsedFormat[0] + "'))");
		return builder.toString();
	}

	/**
	 * Converts several columns of a data table to timestamp, and sets how many
	 * digits of a second R shows
	 *
	 * @param tableName The name of the R table
	 * @param format    The R format, a {@code |} and the number of digits of a
	 *                  second, as {@link #translateJavaRDateTimeFormat(String)}
	 *                  returns it, or null for {@code %Y-%m-%d %H:%M:%OS|NULL}
	 * @param cols      The names of the columns
	 * @return The r script to execute
	 */
	public static String alterColumnTypeToDateTime(String tableName, String format, List<String> cols) {
		if (format == null) {
			format = "%Y-%m-%d %H:%M:%OS|NULL";
		}
		// parse out the milliseconds options
		String[] parsedFormat = format.split("\\|");
		StringBuilder builder = new StringBuilder();
		builder.append("options(digits.secs=" + parsedFormat[1] + ");");
		builder.append(tableName + "[,(c('" + StringUtils.join(cols, "','") + "')) := "
				+ "lapply(.SD, function(x) as.POSIXct(fast_strptime(x, format='" + parsedFormat[0] + "'))), "
				+ ".SDcols = c('" + StringUtils.join(cols, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Builds the script that turns columns holding Excel day numbers into
	 * timestamps in UTC. A column with a value that is not a number is left as it
	 * is.
	 *
	 * @param tableName the variable of the data table
	 * @param cols      the columns
	 * @return two entries: the script, and the R variable that holds the names of
	 *         the converted columns after it runs
	 */
	public static List<String> alterColumnTypeToDateTime_Excel(String tableName, List<String> cols) {
		List<String> dateTimeExcelR = new ArrayList<String>();
		StringBuilder builder = new StringBuilder();
		String convertedDTCols_R = "convertedDTCols" + Utility.getRandomString(6);
		String convertedDTColsList_R = "convertedDTColsList" + Utility.getRandomString(6);

		// TODO need to make this based on an input parameter instead of being hardcoded
		builder.append("options(digits.secs = 3);");

		// append the function that will handle datetimes that have been translated into
		// a numerical value during read.xlsx2 upload
		builder.append("clean_convertToPOSIXct_function <- function(x){ cleanCol <- gsub('^\\\\s*$', 'NA', " + tableName
				+ "[[x]]) " + "%>% .[!is.na(.) & . != 'NA' & . != 'null' & . != 'NULL'];"
				+ "if (all(!is.na(as.numeric(cleanCol)))) as.POSIXct(as.numeric(" + tableName
				+ "[[x]])*86400, origin = '1899-12-30', tz='UTC') else 'NOTHING' };");
		// call the function above and sort columns by whether they were handled by the
		// function
		builder.append(convertedDTCols_R + " <- lapply(c('" + StringUtils.join(cols, "','")
				+ "'), clean_convertToPOSIXct_function);");
		builder.append(convertedDTColsList_R + " <- c('" + StringUtils.join(cols, "','") + "')[-grep('NOTHING',"
				+ convertedDTCols_R + ")];");
		// update columns via the outputs of the function
		builder.append("if (length(" + convertedDTColsList_R + ") > 0) " + tableName + "[, (" + convertedDTColsList_R
				+ ") := lapply(" + "setdiff(seq(1,length(" + convertedDTCols_R + ")), grep('NOTHING',"
				+ convertedDTCols_R + ")), " + "function(x) unlist(" + convertedDTCols_R + "[[x]] ))];");

		// clean up variables/functions
		builder.append("rm(clean_convertToDate_function," + convertedDTCols_R + "); gc()");

		// prep return list
		dateTimeExcelR.add(builder.toString());
		dateTimeExcelR.add(convertedDTColsList_R);

		return dateTimeExcelR;
	}

	/**
	 * Converts columns of a data table without rows to timestamp, for which no
	 * format is needed
	 *
	 * @param tableName The name of the R table
	 * @param cols      The names of the columns
	 * @return The r script to execute
	 */
	public static String alterEmptyTableColumnTypeToDateTime(String tableName, List<String> cols) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName + "[,(c('" + StringUtils.join(cols, "','") + "')) := "
				+ "lapply(.SD, function(x) as.POSIXct(x)), " + ".SDcols = c('" + StringUtils.join(cols, "','") + "')]");
		return builder.toString();
	}

	/**
	 * Get specific columns from a frame
	 *
	 * @param resultingFrame the variable for the new frame
	 * @param dataframe      the variable of the frame to read
	 * @param cols           the names of the columns to keep
	 * @return the script
	 */
	public static String getFrameSubset(String resultingFrame, String dataframe, Object[] cols) {
		StringBuilder rsb = new StringBuilder();
		String rColsVec = RSyntaxHelper.createStringRColVec(cols);
		rsb.append(resultingFrame + "<- subset(" + dataframe + ", select=" + rColsVec + ");");
		return rsb.toString();
	}

	/**
	 * Builds the script that sets a variable to a frame converted to a data table.
	 *
	 * @param newFrame the variable to set
	 * @param oldFrame the variable of the frame to convert
	 * @return the script
	 */
	public static String asDataTable(String newFrame, String oldFrame) {
		StringBuilder rsb = new StringBuilder();
		rsb.append(newFrame + "<- as.data.table(" + oldFrame + ");");
		return rsb.toString();
	}

	/**
	 * Builds the script that sets a variable to a frame converted to a data frame.
	 *
	 * @param newFrame the variable to set
	 * @param oldFrame the variable of the frame to convert
	 * @return the script
	 */
	public static String asDataFrame(String newFrame, String oldFrame) {
		StringBuilder rsb = new StringBuilder();
		rsb.append(newFrame + "<- as.data.frame(" + oldFrame + ");");
		return rsb.toString();
	}

	/**
	 * Builds the script that turns a column into numbers by leaving out every
	 * character that is not a digit, a minus or a dot.
	 *
	 * @param dataframe the variable of the frame
	 * @param column    the column
	 * @return the script
	 */
	public static String extractNumbers(String dataframe, String column) {
		StringBuilder rsb = new StringBuilder();
		rsb.append(dataframe + "$" + column + " <- as.numeric(gsub('[^-\\\\.0-9]', '', " + dataframe + "$" + column
				+ "));");
		return rsb.toString();
	}

	/**
	 * Builds the script that joins two tables and keeps every matching pair of
	 * rows.
	 *
	 * @param returnTable    the variable for the joined table
	 * @param leftTableName  the variable of the left table
	 * @param rightTableName the variable of the right table
	 * @param joinType       {@code inner.join}, {@code left.outer.join},
	 *                       {@code right.outer.join} or {@code outer.join}
	 * @param joinCols       the columns to join on, each as a map from the left
	 *                       column to the right one
	 * @return the script, without a semicolon at the end
	 * @throws IllegalArgumentException when the join type is not one of the four
	 */
	public static String getMergeSyntax(String returnTable, String leftTableName, String rightTableName,
			String joinType, List<Map<String, String>> joinCols) {
		/*
		 * joinCols = [ {leftTable.Title -> rightTable.Movie} , {leftTable.Genre ->
		 * rightTable.Genre} ]
		 */

		StringBuilder builder = new StringBuilder();
		builder.append(returnTable).append(" <- merge(").append(leftTableName).append(", ").append(rightTableName)
				.append(", by.x = c(");
		// want to grab the keys since it is left table -> right table
		getMergeColsSyntax(builder, joinCols, true);
		builder.append("), by.y = c(");
		// here is the reverse, grab the values of the map
		getMergeColsSyntax(builder, joinCols, false);

		if (joinType.equals("inner.join")) {
			builder.append("), all = FALSE, allow.cartesian = TRUE)");
		} else if (joinType.equals("left.outer.join")) {
			builder.append("), all.x = TRUE, all.y = FALSE, allow.cartesian = TRUE)");
		} else if (joinType.equals("right.outer.join")) {
			builder.append("), all.x = FALSE, all.y = TRUE, allow.cartesian = TRUE)");
		} else if (joinType.equals("outer.join")) {
			builder.append("), all = TRUE, allow.cartesian = TRUE)");
		} else {
			throw new IllegalArgumentException("Cannot join frames with the join type " + joinType);
		}

		return builder.toString();
	}

	/**
	 * Get the correct r syntax for the table join columns This uses the join
	 * information keys since it is {leftCol -> rightCol}
	 *
	 * @param builder  where the quoted names are added, with a comma between them
	 * @param colNames the columns to join on, each as a map from the left column to
	 *                 the right one. Empty maps are skipped
	 * @param grabKeys true to add the left columns, false to add the right ones
	 */
	public static void getMergeColsSyntax(StringBuilder builder, List<Map<String, String>> colNames, boolean grabKeys) {
		// iterate through the map
		boolean firstLoop = true;
		int numJoins = colNames.size();
		for (int i = 0; i < numJoins; i++) {
			Map<String, String> joinMap = colNames.get(i);
			// just in case an empty map is passed
			// we do not want to modify the firstLoop boolean
			if (joinMap.isEmpty()) {
				continue;
			}
			if (!firstLoop) {
				builder.append(",");
			}
			// this should really be 1
			// since each join between 2 columns is its own map
			Collection<String> tableCols = null;
			if (grabKeys) {
				tableCols = joinMap.keySet();
			} else {
				tableCols = joinMap.values();
			}
			// keep track of where to add a ","
			int counter = 0;
			int numCols = tableCols.size();
			for (String colName : tableCols) {
				builder.append("\"").append(colName).append("\"");
				if (counter + 1 != numCols) {
					builder.append(",");
				}
				counter++;
			}
			firstLoop = false;
		}
	}

	/**
	 * Builds the script that converts the columns a join added to their types. The
	 * join columns are left out, and a type other than a number becomes text.
	 *
	 * @param tableName           the variable of the joined table
	 * @param newColumnsToTypeMap the type of each added column. A name can have its
	 *                            table in front, as {@code table__column}
	 * @param joins               the joins that were made
	 * @param newColumnAlias      the name in the joined table, for each added
	 *                            column that was given another one
	 * @return the script, or an empty text when there is no column to convert
	 */
	public static String alterMissingColumns(String tableName, Map<String, SemossDataType> newColumnsToTypeMap,
			List<Join> joins, Map<String, String> newColumnAlias) {
		List<String> newColumnsToAdd = new Vector<String>();
		List<SemossDataType> newColumnsToAddTypes = new Vector<SemossDataType>();

		// get all the join columns
		List<String> joinColumns = new Vector<String>();
		for (Join j : joins) {
			String columnName = j.getRColumn();
			if (columnName.contains("__")) {
				columnName = columnName.split("__")[1];
			}
			joinColumns.add(columnName);
		}

		for (String newColumn : newColumnsToTypeMap.keySet()) {
			SemossDataType newColumnType = newColumnsToTypeMap.get(newColumn);
			// modify the header
			if (newColumn.contains("__")) {
				newColumn = newColumn.split("__")[1];
			}
			// if its a join column, ignore it
			if (joinColumns.contains(newColumn)) {
				continue;
			}
			// not a join column
			// check if it has an alias
			// and then add
			if (newColumnAlias.containsKey(newColumn)) {
				newColumnsToAdd.add(newColumnAlias.get(newColumn));
			} else {
				newColumnsToAdd.add(newColumn);
			}
			// and store the type at the same index
			// in its list
			newColumnsToAddTypes.add(newColumnType);
		}

		StringBuilder rExec = new StringBuilder();
		for (int i = 0; i < newColumnsToAdd.size(); i++) {
			String newCol = newColumnsToAdd.get(i);
			SemossDataType newColType = newColumnsToAddTypes.get(i);

			String newColSyntax = tableName + "$" + newCol;

			if (newColType == SemossDataType.DOUBLE) {
				rExec.append(newColSyntax).append(" <- as.numeric(").append(newColSyntax).append(");");
			} else if (newColType == SemossDataType.INT) {
				rExec.append(newColSyntax).append(" <- as.integer(").append(newColSyntax).append(");");
			} else {
				rExec.append(newColSyntax).append(" <- as.character(").append(newColSyntax).append(");");
			}
		}

		return rExec.toString();
	}

	//////////////////////////////////////////
	// File I/O
	/////////////////////////////////////////
	/**
	 * Builds the script that reads a comma separated file into a data table, as
	 * {@link #getFReadSyntax(String, String, String)} does.
	 *
	 * @param tableName    the variable for the data table
	 * @param absolutePath the full path of the file, which is put in quotes here
	 * @return the script
	 */
	public static String getFReadSyntax(String tableName, String absolutePath) {
		return getFReadSyntax(tableName, absolutePath, ",");
	}

	/**
	 * Builds the script that reads a text file into a data table. Leading zeros and
	 * empty values are kept as they are in the file.
	 *
	 * @param tableName    the variable for the data table
	 * @param absolutePath the full path of the file, which is put in quotes here
	 * @param delimiter    the column separator, such as {@code ,}
	 * @return the script
	 */
	public static String getFReadSyntax(String tableName, String absolutePath, String delimiter) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append(" <- fread(").append(quotePath(absolutePath)).append(", sep=\"")
				.append(delimiter)
				.append("\", encoding=\"UTF-8\", blank.lines.skip=TRUE, fill=TRUE, na.strings=NULL, keepLeadingZeros=TRUE, integer64='numeric');");
		return builder.toString();
	}

	/**
	 * Builds the script that writes a data frame to a CSV file.
	 *
	 * @param dataframe    the variable to write
	 * @param absolutePath the full path of the file, which is put in quotes here
	 * @return the script
	 */
	public static String getFWriteSyntax(String dataframe, String absolutePath) {
		StringBuilder rsb = new StringBuilder();
		rsb.append("fwrite(" + dataframe + ",file=" + quotePath(absolutePath) + ");");
		return rsb.toString();
	}

	/**
	 * Builds the script that reads a sheet of an Excel file into a data table with
	 * every column as text.
	 *
	 * @param tableName    the variable for the data table
	 * @param absolutePath the full path of the file, which is put in quotes here
	 * @param sheetIndex   the number of the sheet, where the first is 1
	 * @param colIndices   the numbers of the columns, where the first is 1
	 * @param uploadSubset whether to read only these columns and not the whole
	 *                     sheet
	 * @return the script
	 */
	public static String getExcelReadSheetSyntax(String tableName, String absolutePath, int sheetIndex,
			List<Integer> colIndices, boolean uploadSubset) {
		StringBuilder builder = new StringBuilder();
		builder.append(tableName).append(" <- as.data.table(read.xlsx2(").append(quotePath(absolutePath))
				.append(", sheetIndex=").append(sheetIndex).append(", colClasses = c(rep('character',")
				.append(colIndices.size()).append(")), stringsAsFactors=FALSE");
		if (uploadSubset) {
			builder.append(", colIndex = c(").append(StringUtils.join(colIndices, ",")).append(")");
		}
		builder.append("))");
		return builder.toString();
	}

	/**
	 * Load excel sheet to dataframe
	 * 
	 * @param filePath   The file path of the excel file
	 * @param frameName  The name of the frame to load excel sheet
	 * @param sheetName  The name of the sheet in the excel workbook
	 * @param sheetRange The desired range to load
	 * @return the script
	 */
	public static String loadExcelSheet(String filePath, String frameName, String sheetName, String sheetRange) {
		StringBuilder rsb = new StringBuilder();
		rsb.append("library(readxl);library(cellranger);");
		rsb.append(frameName + " <- read_excel(path = " + quotePath(filePath) + ", col_names = TRUE, sheet = "
				+ quote(sheetName) + ", range=" + quote(sheetRange) + ");");
		rsb.append(frameName + " <- as.data.table(" + frameName + ");");
		return rsb.toString();
	}

	/**
	 * Load parquet file to dataframe
	 * 
	 * @param filePath  The file path of the parquet file
	 * @param frameName The name of the frame to create
	 * @return the script
	 */
	public static String loadParquetFile(String filePath, String frameName) {
		StringBuilder rsb = new StringBuilder();
		rsb.append("library(arrow);");
		rsb.append(frameName + " <- read_parquet(file = " + quotePath(filePath)
				+ ", col_select = NULL, as_data_frame = TRUE);");
		rsb.append(frameName + " <- as.data.table(" + frameName + ");");
		return rsb.toString();
	}

	/**
	 * Writes a value to compare a column with. Text is written as an R string, as
	 * {@link #quote(String)} does, and a number with every digit it has.
	 *
	 * @param value               the value
	 * @param dataType            the type of the column, or null to write only a
	 *                            String as an R string
	 * @param additionalParameter for a timestamp, one more argument of
	 *                            {@code as.POSIXct}, such as the time zone, or null
	 * @return the value as R code
	 */
	public static String formatFilterValue(Object value, SemossDataType dataType, String additionalParameter) {
		if (SemossDataType.STRING == dataType || SemossDataType.FACTOR == dataType) {
			return quote(String.valueOf(value));
		} else if (SemossDataType.INT == dataType || SemossDataType.DOUBLE == dataType) {
			return formatNumber(value);
		} else if (SemossDataType.DATE == dataType) {
			return "as.Date(" + quote(value.toString()) + ", format='%Y-%m-%d')";
		} else if (SemossDataType.TIMESTAMP == dataType) {
			if (additionalParameter != null && !additionalParameter.isEmpty()) {
				return "as.POSIXct(" + quote(value.toString()) + ", format='%Y-%m-%d %H:%M:%OS', " + additionalParameter
						+ ")";
			} else {
				return "as.POSIXct(" + quote(value.toString()) + ", format='%Y-%m-%d %H:%M:%OS')";
			}
		} else {
			// just in case this is not defined yet...
			// see the type of the value and add it in based on that
			if (value instanceof String text) {
				return quote(text);
			} else {
				return value + "";
			}
		}
	}

	/**
	 * Writes a value to compare a numeric column with, with every digit it has, so
	 * it equals the number in the column. A value that is not a number is logged
	 * and written as an R string.
	 *
	 * @param value the value, a number or the text of one
	 * @return the value as R code
	 */
	private static String formatNumber(Object value) {
		String text = String.valueOf(value).trim();
		try {
			return new BigDecimal(text).toString();
		} catch (NumberFormatException e) {
			classLogger.warn("The value for a numeric column is not a number", e);
			return quote(text);
		}
	}

	/**
	 * Doubles the backslashes in the pattern of a {@code grepl} call, where the
	 * pattern is between escaped quotes. Any other text is returned as it is.
	 *
	 * @param expr the R expression
	 * @return the expression with its pattern escaped
	 */
	public static String escapeRegexR(String expr) {
		if (Pattern.matches("^(grepl).*?", expr)) {
			String[] parsedRegex = expr.split("\\\\\"");
			String regex = "";
			for (int k = 1; k < parsedRegex.length - 1; k++) {
				String escapedParsedRegex = parsedRegex[k].replace("\\", "\\\\");
				regex = regex + escapedParsedRegex;
			}
			expr = parsedRegex[0] + "\\\"" + regex + "\\\"" + parsedRegex[parsedRegex.length - 1];
		}
		return expr;
	}

	/**
	 * Builds the script that reads an RDS file into a variable.
	 *
	 * @param var      the variable to set
	 * @param filePath the full path of the file, which is put in quotes here
	 * @return the script
	 */
	public static String readRDS(String var, String filePath) {
		return new StringBuilder(var + " <-readRDS(" + quotePath(filePath) + ");").toString();
	}

	/**
	 * Builds the script that reads a file of the qs package into a variable.
	 *
	 * @param var      the variable to set
	 * @param filePath the full path of the file, which is put in quotes here
	 * @return the script
	 */
	public static String qread(String var, String filePath) {
		return new StringBuilder(var + " <-qread(" + quotePath(filePath) + ");").toString();
	}

	/////////////////////////////////////////////////////////
	// Date formatting
	/////////////////////////////////////////////////////////

	/**
	 * Converts Java datetime format to R datetime format. Text in single quotes is
	 * kept, without the quotes.
	 *
	 * @param javaFormat the Java format, such as {@code yyyy-MM-dd HH:mm:ss.SSS}
	 * @return the R format, a {@code |} and the number of digits of a second or
	 *         {@code NULL}, such as {@code %Y-%m-%d %H:%M:%OS|3}
	 * @throws RuntimeException when R has no equivalent of a part of the format
	 */
	public static String translateJavaRDateTimeFormat(String javaFormat) {
		String rFormat = "";
		String substr = "";
		String optionsMiliSeconds = "";

		String datetimeRegex = "[yYMDdEuaHhmsSZX]";
		int lastIndxSubstr = 0;
		for (int i = 0; i < javaFormat.length(); i++) {
			String ch = (i == javaFormat.length() - 1) ? javaFormat.substring(i) : javaFormat.substring(i, i + 1);
			if (!ch.matches(datetimeRegex) && !ch.equals("'")) {
				// handle delimiters/whitespaces
				rFormat += ch;
			} else {
				lastIndxSubstr = javaFormat.lastIndexOf(ch);
				substr = javaFormat.substring(i, lastIndxSubstr + 1);

				if (ch.equals("'")) {
					// if character is a single quote (SQ), then need to properly parse to the
					// nearest closing single quote
					if (substr.equals("''")) {
						rFormat += substr.replace("''", "'");
						i = lastIndxSubstr;
						continue;
					}
					String substr_trimmed = substr.substring(1, substr.length() - 1).replace("''", "");
					int nextSQIndx = substr_trimmed.indexOf("'");
					int multiSQIndx = substr.substring(1, substr.length() - 1).indexOf("''");
					if (nextSQIndx > 0) {
						if (multiSQIndx > 0 && multiSQIndx < nextSQIndx) {
							rFormat += substr.substring(1, nextSQIndx + 3).replace("''", "'");
							i = substr.substring(1, nextSQIndx + 3).length() + i + 1;
							continue;
						} else {
							rFormat += substr.substring(1, nextSQIndx + 1);
							i = substr.substring(1, nextSQIndx + 1).length() + i + 1;
							continue;
						}
					} else {
						rFormat += substr.substring(1, substr.length() - 1).replace("''", "'");
					}
				} else {
					// check if there are any other characters in the substr other than the
					// character (ch)
					for (int j = 1; j < substr.length(); j++) {
						char ch_substr = substr.toCharArray()[j];
						if (!String.valueOf(ch_substr).equals(ch)) {
							substr = substr.substring(0, j);
							lastIndxSubstr = i + j - 1;
							break;
						}
					}
					if (ch.equalsIgnoreCase("y") || ch.equals("M") || ch.equals("E")) {
						// for these ch, it needs to be concatenated with the length of the substr to
						// identify the appropriate R syntax
						int lengthSubstr = substr.length();
						if (ch.equalsIgnoreCase("e") && lengthSubstr != 3) {
							rFormat += javaRDatTimeTranslationMap.get("E");
						} else if (ch.equals("M") && lengthSubstr > 3) {
							rFormat += javaRDatTimeTranslationMap.get("M+");
						} else if (javaRDatTimeTranslationMap.get(ch + lengthSubstr) != null) {
							rFormat += javaRDatTimeTranslationMap.get(ch + lengthSubstr);
						} else {
							throw new RuntimeException("Associated R date/time format is undefined.");
						}
					} else if (ch.equals("S")) {
						// need to retain how many digits the millisecond request is
						optionsMiliSeconds = Integer.toString(substr.length());
						// for second, need to check for millisecond to properly translate to R syntax
						if (rFormat.contains("%S")) {
							rFormat = rFormat.replace("%S", "%OS");
							rFormat = rFormat.substring(0, rFormat.indexOf("%OS") + 3);
						} else {
							throw new RuntimeException(
									"R timestamps cannot support milliseconds without the presence of seconds.");
						}
					} else if (javaRDatTimeTranslationMap.get(ch) != null) {
						// for these ch, it can be used to directly search for the appropriate R syntax
						rFormat += javaRDatTimeTranslationMap.get(ch);
					} else {
						throw new RuntimeException("Associated R date/time format is undefined.");
					}
				}
				i = lastIndxSubstr;
			}
		}

		// persist the millisecond decimal place option alongside the R date format
		if (!optionsMiliSeconds.isEmpty()) {
			rFormat += "|" + optionsMiliSeconds;
		} else {
			rFormat += "|NULL";
		}

		return rFormat;
	}

	/**
	 * Looks up the R equivalent of one part of a Java date format.
	 *
	 * @param key the letter, such as {@code d}, with how often it is repeated for a
	 *            year, a month or a short day name, such as {@code y4}
	 * @return the R equivalent, such as {@code %d}, or null when there is none
	 */
	public static String getValueJavaRDatTimeTranslationMap(String key) {
		String value = javaRDatTimeTranslationMap.get(key);
		return value;
	}

	/**
	 * Builds the script that keeps only the rows of a page in a table. With no
	 * limit and no offset every row is kept.
	 *
	 * @param tableName the variable of the table, which is replaced by the page
	 * @param numRows   the number of rows the table has
	 * @param limit     how many rows to keep, or 0 or less for all of them
	 * @param offset    how many rows to skip first
	 * @return the script
	 * @throws IllegalArgumentException when the offset leaves no rows
	 */
	public static String determineLimitOffsetSyntax(String tableName, long numRows, long limit, long offset) {
		StringBuilder query = new StringBuilder();
		query.append(tableName).append(" <- ").append(tableName);
		if (limit > 0) {
			if (offset > 0) {
				// we have limit + offset
				long lastRIndex = offset + limit;
				// r is 1 based so we will increase the offset by 1
				// since FE sends back limit/offset 0 based
				offset++;
				if (numRows < lastRIndex) {
					if (numRows >= offset) {
						query.append("[").append(offset).append(":").append(numRows).append("]");
					} else {
						throw new IllegalArgumentException("Limit + Offset result in no data");
					}
				} else {
					query.append("[").append(offset).append(":").append((lastRIndex)).append("]");
				}
			} else {
				// we just have a limit
				if (numRows < limit) {
					query.append("[1:").append(numRows).append("]");
				} else {
					query.append("[1:").append(limit).append("]");
				}
			}
		} else if (offset > 0) {
			// r is 1 based so we will increase the offset by 1
			// since FE sends back limit/offset 0 based
			offset++;
			if (numRows < offset) {
				throw new IllegalArgumentException("Limit + Offset result in no data");
			}
			query.append("[").append(offset).append(":").append(numRows).append("]");
		}
		return query.toString();
	}

	/////////////////////////////////////////////////////////
	// R Environment
	/////////////////////////////////////////////////////////

	/**
	 * Builds the script that sets the working directory of R.
	 *
	 * @param directory the full path of the folder, which is put in quotes here
	 * @return the script
	 */
	public static String setWorkingDirectory(String directory) {
		return new StringBuilder("setwd(" + quotePath(directory) + ");").toString();
	}

	/**
	 * Generate R syntax to get the working directory
	 *
	 * @return the script
	 */
	public static String getWorkingDirectory() {
		return new StringBuilder("getwd();").toString();
	}

	/**
	 * Generate R syntax to load r packages
	 *
	 * @param packages the names of the packages
	 * @return the script
	 */
	public static String loadPackages(String[] packages) {
		StringBuilder sb = new StringBuilder();
		for (String lib : packages) {
			sb.append(RSyntaxHelper.loadLibrary(lib));
		}
		return sb.toString();
	}

	/**
	 * Generate R syntax to load a single library
	 *
	 * @param library the name of the package
	 * @return the script
	 */
	public static String loadLibrary(String library) {
		StringBuilder rsb = new StringBuilder();
		rsb.append("library(" + library + ");");
		return rsb.toString();
	}

	/**
	 * Replace na values with the string "NA"
	 *
	 * @param tableName the variable of the table
	 * @param colName   the columns to replace them in
	 * @return the script
	 */
	public static String replaceNAString(String tableName, List<String> colName) {
		// example:
		// dt[,c("FRAME","AGE")] <- replace(dt[,c("FRAME","AGE")],
		// is.na(dt[,c("FRAME","AGE")]), "NA")
		String colVector = createStringRColVec(colName);
		String subsetTable = tableName + "[," + colVector + "]";
		StringBuilder rsb = new StringBuilder(subsetTable).append(" <- replace(").append(subsetTable).append(",is.na(")
				.append(subsetTable).append("), \"NA\")");
		return rsb.toString();
	}

}
