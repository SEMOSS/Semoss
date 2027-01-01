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
package prerna.ds.py;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import prerna.algorithm.api.SemossDataType;
import prerna.om.HeadersException;
import prerna.poi.main.helper.CSVFileHelper;
import prerna.poi.main.helper.excel.ExcelRange;
import prerna.sablecc2.om.Join;

/**
 * Builds the Python scripts that load, save, join, rename and filter the pandas
 * data frames of a SEMOSS Python frame. Each method only returns the script as
 * text; the caller runs it.
 */
public class PandasSyntaxHelper {

	public static final List<String> OPERATOR_LIST = new ArrayList<String>(6);
	static {
		OPERATOR_LIST.add(">");
		OPERATOR_LIST.add("<");
		OPERATOR_LIST.add(">=");
		OPERATOR_LIST.add("<=");
		OPERATOR_LIST.add("==");
		OPERATOR_LIST.add("!=");
	}

	private static final String NAN_VALUES = "[\"\",\"#N/A\",\"#N/A N/A\",\"#NA\",\"-1.#IND\",\"<NA>\",\"N/A\",\"NULL\","
			+ "\"n/a\",\"null\",\"-1.#QNAN\",\"-NaN\",\"-nan\",\"1.#IND\",\"1.#Q.#NAN\",\"NA\",\"NaN\",\"nan\"]";

	private static final String EQUAL = "==";
	private static final String NOT_EQUAL = "!=";

	private PandasSyntaxHelper() {

	}

	/**
	 * Builds the script that wraps a data frame in a {@code PyFrame}.
	 *
	 * @param wrapper   the variable for the wrapper
	 * @param tableName the variable of the data frame
	 * @return the script
	 */
	public static String makeWrapper(String wrapper, String tableName) {
		return "from clean import PyFrame\n" + wrapper + " = PyFrame.makefm(" + tableName + ")";
	}

	/**
	 * Gives the variable that holds the wrapper of a frame: the frame's name with a
	 * {@code w} after it.
	 *
	 * @param frameName the variable of the data frame
	 * @return the variable of its wrapper
	 */
	public static String createFrameWrapperName(String frameName) {
		return frameName + "w";
	}

	/**
	 * Builds the call that runs a Python file.
	 *
	 * @param fileLocation the full path of the file, which is put in quotes here
	 * @return the call
	 */
	public static String execFile(String fileLocation) {
		return "execfile(" + quotePath(fileLocation) + ")";
	}

	/**
	 * Writes the path of a file as a Python string, with forward slashes and with
	 * every character that means something in one escaped.
	 *
	 * @param fileLocation the path
	 * @return the Python string
	 */
	private static String quotePath(String fileLocation) {
		return PyUtils.pyQuote(fileLocation.replace("\\", "/"));
	}

	/**
	 * Builds the script that reads a CSV file into a data frame, with commas
	 * between the columns and in UTF-8.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @return the script
	 */
	public static String getCsvFileRead(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName) {
		return getCsvFileRead(pandasImportVar, numpyImportVar, fileLocation, tableName, null, null, null);
	}

	/**
	 * Builds the script that reads a CSV file into a data frame, in UTF-8.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param sep             the column separator, or null or empty for a comma
	 * @param quoteChar       the character that quotes a value, or null for a
	 *                        double quote
	 * @param escapeChar      the character that escapes a quote, or null for a
	 *                        backslash
	 * @return the script
	 */
	public static String getCsvFileRead(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, String sep, String quoteChar, String escapeChar) {
		if (sep == null || sep.isEmpty()) {
			sep = ",";
		}
		// default to double quote
		if (quoteChar == null) {
			quoteChar = "\"";
		}
		// default to \\ in python
		if (escapeChar == null) {
			escapeChar = "\\\\";
		}
		return getCsvFileRead(pandasImportVar, numpyImportVar, fileLocation, tableName, sep, quoteChar, escapeChar,
				null);
	}

	/**
	 * Builds the script that reads a CSV file into a data frame and keeps leading
	 * zeros.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param sep             the column separator
	 * @param quoteChar       the character that quotes a value
	 * @param escapeChar      the character that escapes a quote
	 * @param encoding        the encoding, or null or empty for UTF-8
	 * @return the script
	 */
	public static String getCsvFileRead(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, String sep, String quoteChar, String escapeChar, String encoding) {
		if (encoding == null || encoding.isEmpty()) {
			encoding = "utf-8";
		}

		StringBuffer readCsv = buildReadCsv(pandasImportVar, numpyImportVar, fileLocation, tableName, sep, quoteChar,
				escapeChar, encoding);
		return readCsv.toString();
	}

	/**
	 * Builds the script that reads a CSV file into a data frame and keeps leading
	 * zeros. A column can come back with both whole and decimal numbers. A column
	 * with any text in it comes back as text. The file is opened here to count its
	 * columns, and values are quoted the way pandas expects by default.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param sep             the column separator
	 * @param quoteChar       not part of the script, which reads double quotes
	 * @param escapeChar      not part of the script
	 * @param encoding        the encoding
	 * @return the script
	 */
	public static StringBuffer buildReadCsv(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, String sep, String quoteChar, String escapeChar, String encoding) {
		StringBuffer script = new StringBuffer();
		StringBuffer replace = new StringBuffer(".replace(");
		StringBuffer converter = new StringBuffer("converters={i: lambda x: x.strip() if (isinstance(");
		StringBuffer numeric = new StringBuffer("");

		// pandas 3 removed to_numeric(errors='ignore'): coerce, then fall back to the
		// raw string (values that parse to NaN are mapped to NaN by the NAN_VALUES
		// replace below either way)
		numeric.append("(lambda n: x if ").append(pandasImportVar).append(".isna(n) else n)(").append(pandasImportVar)
				.append(".to_numeric(x,errors='coerce'))");
		replace.append(NAN_VALUES).append(",").append(numpyImportVar).append(".nan)");
		converter.append(numeric).append(",").append(numpyImportVar)
				.append(".integer) and x.strip()[0] == '0' and len(x.strip()) > 1) else ").append(numeric)
				.append(" for i in range(" + numberOfColumns(fileLocation) + ")}");

		script.append(tableName).append(" =").append(pandasImportVar).append(".read_csv(")
				.append(quotePath(fileLocation)).append(",sep='" + sep + "',encoding='" + encoding + "',")
				.append(converter + ")").append(replace)
				.append(".apply(lambda x: x.astype(str) if (any(x.map(type) == str)) else x)").append(replace);

		return script;
	}

	/**
	 * Counts the columns of a CSV file by reading its headers.
	 *
	 * @param filePath the full path of the file
	 * @return the number of columns
	 */
	public static Number numberOfColumns(String filePath) {
		CSVFileHelper csv = new CSVFileHelper();
		try {
			csv.parse(filePath);
			return csv.getHeaders().length;
		} finally {
			csv.clear();
		}
	}

	/**
	 * Builds the script that reads a CSV file into a data frame with the types that
	 * are given. Without types, pandas works them out.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param sep             the column separator
	 * @param quoteChar       the character that quotes a value
	 * @param escapeChar      the character that escapes a quote
	 * @param encoding        the encoding, or null or empty for UTF-8
	 * @param dataTypeMaps    the type of each column by its name, or null or empty
	 *                        for none
	 * @param limit           the most rows to read, or 0 or less for all
	 * @return the script
	 */
	public static String getCsvFileRead(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, String sep, String quoteChar, String escapeChar, String encoding,
			Map<String, ?> dataTypeMaps, long limit) {
		StringBuffer script = new StringBuffer();
		if (encoding == null || encoding.isEmpty()) {
			encoding = ",encoding='utf-8',encoding_errors='backslashreplace'";
		} else {
			// we will wrap this
			encoding = ",encoding='" + encoding + "',encoding_errors='backslashreplace'";
		}

		if (dataTypeMaps == null || dataTypeMaps.isEmpty()) {
			String nrows = "";
			if (limit > 0) {
				nrows = ",nrows=" + limit;
			}
			script.append(tableName).append("=").append(pandasImportVar).append(".read_csv(")
					.append(quotePath(fileLocation)).append(",sep='" + sep + "',quotechar='" + quoteChar
							+ "',escapechar='" + escapeChar + "'" + encoding + nrows + ")");
		} else {
			script = buildReadCsv(pandasImportVar, numpyImportVar, fileLocation, tableName, sep, quoteChar, escapeChar,
					encoding, dataTypeMaps, limit);
		}
		return script.toString();
	}

	/**
	 * Builds the script that reads a CSV file into a data frame with the types that
	 * are given. Date columns are parsed as dates, and a column of an unknown type
	 * is left for pandas to work out. The options are the ones of <a href=
	 * "https://pandas.pydata.org/docs/reference/api/pandas.read_csv.html">pandas.read_csv</a>.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param sep             the column separator
	 * @param quoteChar       the character that quotes a value
	 * @param escapeChar      the character that escapes a quote
	 * @param encoding        the encoding options as they go in the call, starting
	 *                        with a comma
	 * @param dataTypeMaps    the type of each column by its name
	 * @param limit           the most rows to read, or 0 or less for all
	 * @return the script
	 */
	private static StringBuffer buildReadCsv(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, String sep, String quoteChar, String escapeChar, String encoding,
			Map<String, ?> dataTypeMaps, long limit) {
		StringBuffer dataMap = new StringBuffer();
		StringBuffer dateList = new StringBuffer();

		for (String column : dataTypeMaps.keySet()) {
			Object inputType = dataTypeMaps.get(column);
			SemossDataType dataType = null;
			if (inputType instanceof SemossDataType) {
				dataType = (SemossDataType) inputType;
			} else {
				dataType = SemossDataType.convertStringToDataType(inputType + "");
			}

			if (dataType == null) {
				continue;
			}
			if (dataType == SemossDataType.DATE || dataType == SemossDataType.TIMESTAMP) {
				if (dateList.length() > 0) {
					dateList.append(",");
				}
				dateList.append(PyUtils.pyQuote(column));
			} else {
				if (dataMap.length() > 0) {
					dataMap.append(",");
				}
				dataMap.append(PyUtils.pyQuote(column)).append(":")
						.append(convertSemossDataType(numpyImportVar, dataType));
			}
		}
		dataMap = new StringBuffer("{").append(dataMap).append("}");
		dateList = new StringBuffer("[").append(dateList).append("]");

		String nrows = "";
		if (limit > 0) {
			nrows = ",nrows=" + limit;
		}
		StringBuffer sb = new StringBuffer();
		sb.append(tableName).append("=").append(pandasImportVar).append(".read_csv(").append(quotePath(fileLocation))
				.append(",sep='" + sep + "',quotechar='" + quoteChar + "',escapechar='" + escapeChar + "',dtype="
						+ dataMap.toString())
				.append(",parse_dates=").append(dateList)
				// note, we assume encoding is the actual ,encoding='value' format
				// (no infer_datetime_format: a no-op since pandas 2, removed in 3)
				.append(encoding + nrows + ")");

		return sb;
	}

	/**
	 * Builds the script that reads a JSON file into a data frame. Without types,
	 * pandas works them out.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param dataTypeMaps    the type of each column by its name, or null or empty
	 *                        for none
	 * @return the script
	 */
	public static String getJsonFileRead(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, Map<String, ?> dataTypeMaps) {
		StringBuffer script = new StringBuffer();
		if (dataTypeMaps == null || dataTypeMaps.isEmpty()) {
			script.append(tableName).append("=").append(pandasImportVar).append(".read_json(")
					.append(quotePath(fileLocation)).append(")");
		} else {
			script = buildReadJson(pandasImportVar, numpyImportVar, fileLocation, tableName, dataTypeMaps);
		}
		return script.toString();
	}

	/**
	 * Builds the script that reads a JSON file into a data frame with the types
	 * that are given. Date columns are parsed as dates, and a column of an unknown
	 * type is left for pandas to work out.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param dataTypeMaps    the type of each column by its name
	 * @return the script
	 */
	public static StringBuffer buildReadJson(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName, Map<String, ?> dataTypeMaps) {
		StringBuffer sb = new StringBuffer();
		StringBuffer dataMap = new StringBuffer();
		StringBuffer dateList = new StringBuffer();

		// dates go in the list of columns to parse, and any other column in the map of
		// types
		for (String column : dataTypeMaps.keySet()) {
			Object inputType = dataTypeMaps.get(column);
			SemossDataType dataType = null;
			if (inputType instanceof SemossDataType) {
				dataType = (SemossDataType) inputType;
			} else {
				dataType = SemossDataType.convertStringToDataType(inputType + "");
			}

			if (dataType == null) {
				continue;
			}
			if (dataType == SemossDataType.DATE || dataType == SemossDataType.TIMESTAMP) {
				if (dateList.length() > 0) {
					dateList.append(",");
				}
				dateList.append(PyUtils.pyQuote(column));
			} else {
				if (dataMap.length() > 0) {
					dataMap.append(",");
				}
				dataMap.append(PyUtils.pyQuote(column)).append(":")
						.append(convertSemossDataType(numpyImportVar, dataType));
			}
		}
		// pandas takes the types as a dict and the dates as a list
		dataMap = new StringBuffer("{").append(dataMap).append("}");
		dateList = new StringBuffer("[").append(dateList).append("]");

		sb.append(tableName).append("=").append(pandasImportVar).append(".read_json(").append(quotePath(fileLocation))
				.append(",dtype=" + dataMap.toString()).append(",convert_dates=").append(dateList).append(")");

		return sb;
	}

	/**
	 * Maps a SEMOSS data type to the one pandas reads the column as. Whole numbers
	 * are read as floats, since a float column can hold missing values. Anything
	 * that is not a number is read as an object.
	 *
	 * @param numpyImportVar the name numpy is imported under
	 * @param inputType      the type, as a {@link SemossDataType} or as its name
	 * @return the pandas or numpy type
	 */
	public static String convertSemossDataType(String numpyImportVar, Object inputType) {
		// account for string or enum type
		SemossDataType type = null;
		if (inputType instanceof SemossDataType) {
			type = (SemossDataType) inputType;
		} else {
			type = SemossDataType.convertStringToDataType(inputType + "");
		}

		if (type == SemossDataType.INT) {
			return numpyImportVar + ".float64";
		} else if (type == SemossDataType.DOUBLE) {
			return numpyImportVar + ".float64";
		} else if (type == SemossDataType.BOOLEAN) {
			return "object";
		}
		if (type == SemossDataType.DATE) {
			return "object";
		} else if (type == SemossDataType.TIMESTAMP) {
			return "object";
		} else {
			return "object";
		}
	}

	/**
	 * Builds the script that writes a data frame to a file with commas between the
	 * columns, in UTF-8.
	 *
	 * @param tableName    the variable for the data frame
	 * @param fileLocation the full path of the file, which is put in quotes here
	 * @return the script
	 */
	public static String getWriteCsvFile(String tableName, String fileLocation) {
		return getWriteCsvFile(tableName, fileLocation, null);
	}

	/**
	 * Builds the script that writes a data frame to a file in UTF-8.
	 *
	 * @param tableName    the variable for the data frame
	 * @param fileLocation the full path of the file, which is put in quotes here
	 * @param sep          the column separator, or null or empty for a comma
	 * @return the script
	 */
	public static String getWriteCsvFile(String tableName, String fileLocation, String sep) {
		if (sep == null || sep.isEmpty()) {
			sep = ",";
		}
		return getWriteCsvFile(tableName, fileLocation, sep, null);
	}

	/**
	 * Builds the script that writes a data frame to a file, without the index
	 * column.
	 *
	 * @param tableName    the variable for the data frame
	 * @param fileLocation the full path of the file, which is put in quotes here
	 * @param sep          the column separator
	 * @param encoding     the encoding, or null or empty for UTF-8
	 * @return the script
	 */
	public static String getWriteCsvFile(String tableName, String fileLocation, String sep, String encoding) {
		if (encoding == null || encoding.isEmpty()) {
			encoding = "utf-8";
		}
		String readCsv = tableName + ".to_csv(" + quotePath(fileLocation) + ", sep='" + sep + "', encoding='" + encoding
				+ "', index=False)";
		return readCsv;
	}

	/**
	 * Builds the script that reads one range of an Excel sheet into a data frame.
	 * The first row of the range holds the names of the columns.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @param sheetName       the name of the sheet, which is put in quotes here
	 * @param sheetRange      the range to read, such as {@code A1:D20}
	 * @return the script
	 */
	public static String loadExcelSheet(String pandasImportVar, String fileLocation, String tableName, String sheetName,
			String sheetRange) {
		int[] rangeIndicies = ExcelRange.getSheetRangeIndex(sheetRange);
		int startCol = rangeIndicies[0];
		int startRow = rangeIndicies[1];
		int endCol = rangeIndicies[2];
		int endRow = rangeIndicies[3];
		StringBuffer sb = new StringBuffer();
		sb.append(tableName + " = " + pandasImportVar + ".read_excel(" + quotePath(fileLocation) + ",");
		// add column range
		sb.append("sheet_name=" + PyUtils.pyQuote(sheetName) + ", usecols=range(" + (startCol - 1) + ", " + endCol
				+ "), ");
		// add row range
		int rowNum = endRow - startRow;
		sb.append("skiprows = " + (startRow - 1) + ", nrows=" + rowNum + ")");
		return sb.toString();
	}

	/**
	 * Builds the script that saves a data frame to a pickle file.
	 *
	 * @param pickleVarName the name pickle is imported under
	 * @param tableName     the variable for the data frame
	 * @param fileLocation  the full path of the file, which is put in quotes here
	 * @return the script
	 */
	public static String getWritePandasToPickle(String pickleVarName, String tableName, String fileLocation) {
		return pickleVarName + ".dump(" + tableName + ", open(" + quotePath(fileLocation) + ", \"wb\"))";
	}

	/**
	 * Builds the script that reads a pickle file into a data frame.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @return the script
	 */
	public static String getReadPickleToPandas(String pandasImportVar, String fileLocation, String tableName) {
		return tableName + " = " + pandasImportVar + ".read_pickle(" + quotePath(fileLocation) + ")";
	}

	/**
	 * Builds the script that reads a Parquet file into a data frame. The file holds
	 * the types of its columns.
	 *
	 * @param pandasImportVar the name pandas is imported under
	 * @param numpyImportVar  the name numpy is imported under, which this script
	 *                        does not need
	 * @param fileLocation    the full path of the file, which is put in quotes here
	 * @param tableName       the variable for the data frame
	 * @return the script
	 */
	public static String getParquetFileRead(String pandasImportVar, String numpyImportVar, String fileLocation,
			String tableName) {
		StringBuffer script = new StringBuffer();
		script.append(tableName).append("=").append(pandasImportVar).append(".read_parquet(")
				.append(quotePath(fileLocation)).append(")");
		return script.toString();
	}

	/**
	 * Builds the script that joins two data frames. When {@code nonEqui} is true it
	 * pairs every left row with every right row in a cross join, and the script of
	 * {@link #getMergeFilterSyntax} then keeps the rows that match.
	 *
	 * @param pandasFrameVar the name pandas is imported under
	 * @param returnTable    the variable for the joined data frame
	 * @param leftTableName  the variable of the left data frame
	 * @param rightTableName the variable of the right data frame
	 * @param joinType       {@code inner.join}, {@code left.outer.join},
	 *                       {@code right.outer.join} or {@code outer.join}, which
	 *                       only counts when {@code nonEqui} is false
	 * @param joinCols       the columns to join on, each as a map of the left
	 *                       column to the right column
	 * @param nonEqui        whether any join compares with something other than
	 *                       equals
	 * @return the script
	 * @throws IllegalArgumentException when {@code nonEqui} is false and the join
	 *                                  type is none of the four
	 */
	public static String getMergeSyntax(String pandasFrameVar, String returnTable, String leftTableName,
			String rightTableName, String joinType, List<Map<String, String>> joinCols, boolean nonEqui) {
		// joinCols is a list such as [{Title: Movie}, {Genre: Genre}], with the left
		// column as the key and the right column as the value

		StringBuffer builder = new StringBuffer();

		if (!nonEqui) {
			builder.append(returnTable).append(" = ").append(pandasFrameVar).append(".merge(").append(leftTableName)
					.append(", ").append(rightTableName).append(", left_on=[");
			getMergeColsSyntax(builder, joinCols, true);
			builder.append("], right_on=[");
			getMergeColsSyntax(builder, joinCols, false);

			if (joinType.equals("inner.join")) {
				builder.append("], how=\"inner\")");
			} else if (joinType.equals("left.outer.join")) {
				builder.append("], how=\"left\")");
			} else if (joinType.equals("right.outer.join")) {
				builder.append("], how=\"right\")");
			} else if (joinType.equals("outer.join")) {
				builder.append("], how=\"outer\")");
			} else {
				throw new IllegalArgumentException("Unknown join type " + joinType
						+ ". Use inner.join, left.outer.join, right.outer.join or outer.join");
			}
		} else {
			builder.append(returnTable).append("=").append(pandasFrameVar).append(".merge(").append(leftTableName)
					.append(",").append(rightTableName).append(",how='cross')");
		}
		return builder.toString();
	}

	/**
	 * Builds the script that keeps the rows of a cross product that match every
	 * join, and drops the right join columns whose name is the left column with
	 * {@code _CTD} after it.
	 *
	 * @param tableName       the variable of the data frame to filter in place
	 * @param joinCols        the columns to compare, each as a map of the left
	 *                        column to the right column
	 * @param joinComparators the Python comparator of each join, at the same index
	 *                        as in {@code joinCols}
	 * @return the script
	 */
	public static String getMergeFilterSyntax(String tableName, List<Map<String, String>> joinCols,
			List<String> joinComparators) {
		StringBuffer builder = new StringBuffer();
		StringBuffer dropSyntax = new StringBuffer();

		for (int i = 0; i < joinCols.size(); i++) {
			if (builder.length() > 0) {
				builder.append(" & ");
			}
			Map<String, String> joinMap = joinCols.get(i);
			for (String lColumn : joinMap.keySet()) {
				String rColumn = joinMap.get(lColumn);
				builder.append("(").append(tableName).append("[").append(PyUtils.pyQuote(lColumn)).append("]")
						.append(joinComparators.get(i)).append(tableName).append("[").append(PyUtils.pyQuote(rColumn))
						.append("])");
				if (rColumn.equals(lColumn + "_CTD")) {
					if (dropSyntax.length() > 0) {
						dropSyntax.append(", ");
					}
					dropSyntax.append(PyUtils.pyQuote(rColumn));
				}
			}
		}
		builder = new StringBuffer(tableName).append("=").append(tableName).append(".loc[(").append(builder)
				.append(")]");
		if (dropSyntax.length() > 0) {
			builder.append(".drop([").append(dropSyntax).append("],axis=1)");
		}
		return builder.toString();
	}

	/**
	 * Writes the join columns of one side as quoted names with commas between them.
	 *
	 * @param builder  the script to add the names to
	 * @param colNames the join columns, each as a map of the left column to the
	 *                 right column
	 * @param grabKeys true for the left columns, false for the right columns
	 */
	public static void getMergeColsSyntax(StringBuffer builder, List<Map<String, String>> colNames, boolean grabKeys) {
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
				builder.append(PyUtils.pyQuote(colName));
				if (counter + 1 != numCols) {
					builder.append(",");
				}
				counter++;
			}
			firstLoop = false;
		}
	}

	/**
	 * Builds the script that renames one column of a data frame in place.
	 *
	 * @param tableName the variable of the data frame
	 * @param oldHeader the name of the column
	 * @param newHeader the name to give it
	 * @return the script
	 */
	public static String alterColumnName(String tableName, String oldHeader, String newHeader) {
		return tableName + ".rename(columns={" + PyUtils.pyQuote(oldHeader) + ":" + PyUtils.pyQuote(newHeader)
				+ "}, inplace=True)";
	}

	/**
	 * Builds the script that renames columns of a data frame in place.
	 *
	 * @param tableName  the variable of the data frame
	 * @param oldHeaders the names of the columns
	 * @param newHeaders the name to give each column, at the same index as in
	 *                   {@code oldHeaders}
	 * @return the script
	 */
	public static String alterColumnNames(String tableName, String[] oldHeaders, String[] newHeaders) {
		Map<String, String> headerMapping = new HashMap<>();
		for (int i = 0; i < oldHeaders.length; i++) {
			headerMapping.put(oldHeaders[i], newHeaders[i]);
		}
		return alterColumnNames(tableName, headerMapping);
	}

	/**
	 * Builds the script that renames columns of a data frame in place.
	 *
	 * @param tableName     the variable of the data frame
	 * @param oldNewHeaders the name to give each column, by its current name
	 * @return the script
	 */
	public static String alterColumnNames(String tableName, Map<String, String> oldNewHeaders) {
		int numRenames = oldNewHeaders.size();
		StringBuilder keyValues = new StringBuilder();
		int i = 1;
		for (String oldHeader : oldNewHeaders.keySet()) {
			String newHeader = oldNewHeaders.get(oldHeader);
			keyValues.append(PyUtils.pyQuote(oldHeader)).append(":").append(PyUtils.pyQuote(newHeader));
			if (i == numRenames) {
				break;
			} else {
				keyValues.append(",");
			}
			i++;
		}
		return tableName + ".rename(columns={" + keyValues.toString() + "}, inplace=True)";
	}

	/**
	 * Builds the expression for a data frame with its current columns and the new
	 * ones, which start out empty. A new column that is joined on is left out,
	 * since its values are in the left join column.
	 *
	 * @param tableName           the variable of the data frame
	 * @param curHeaders          the columns the data frame has
	 * @param newColumnsToTypeMap the type of each new column by its name, which can
	 *                            be {@code table__column}
	 * @param joins               the joins whose right columns are left out
	 * @param newColumnAlias      the name to give a new column, by its name without
	 *                            the table
	 * @return the expression
	 */
	public static String alterMissingColumns(String tableName, String[] curHeaders,
			Map<String, SemossDataType> newColumnsToTypeMap, List<Join> joins, Map<String, String> newColumnAlias) {
		List<String> newColumnsToAdd = new Vector<String>();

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
		}

		StringBuffer command = new StringBuffer(tableName).append(".reindex(columns=[");
		// add current headers
		for (int i = 0; i < curHeaders.length; i++) {
			command.append("\"").append(curHeaders[i]).append("\",");
		}

		// add the new headers
		int numNew = newColumnsToAdd.size();
		for (int i = 0; i < numNew; i++) {
			String newCol = newColumnsToAdd.get(i);
			command.append("\"").append(newCol).append("\"");
			if ((i + 1) < numNew) {
				command.append(",");
			}
		}

		command.append("])");
		return command.toString();
	}

	/**
	 * Builds the expression for the number of rows of a data frame.
	 *
	 * @param tableName the variable of the data frame
	 * @return the expression
	 */
	public static String getDFLength(String tableName) {
		String dfLength = "len(" + tableName + ".index)";
		return dfLength;
	}

	/**
	 * Builds the expression for the names of the columns of a data frame as a list.
	 *
	 * @param tableName the variable of the data frame
	 * @return the expression
	 */
	public static String getColumns(String tableName) {
		String cols = "list(" + tableName + ".columns)";
		return cols;
	}

	/**
	 * Builds the expression for the types of the columns of a data frame as a list,
	 * in the same order as {@link #getColumns}.
	 *
	 * @param tableName the variable of the data frame
	 * @return the expression
	 */
	public static String getTypes(String tableName) {
		String types = "list(" + tableName + ".dtypes.astype(str))";
		return types;
	}

	/**
	 * Builds the expression for the type of one column.
	 *
	 * @param tableName the variable of the data frame
	 * @param column    the name of the column
	 * @return the expression
	 */
	public static String getColumnType(String tableName, String column) {
		String types = tableName + "[" + PyUtils.pyQuote(column) + "].dtype.name";
		return types;
	}

	/**
	 * Builds the script that changes the type of one column.
	 *
	 * @param tableName the variable of the data frame
	 * @param colName   the name of the column
	 * @param type      the pandas type to convert the column to
	 * @return the script
	 */
	public static String getColumnChange(String tableName, String colName, String type) {
		String typeChanger = tableName + "['" + colName + "'] = " + tableName + "['" + colName + "'].astype('" + type
				+ "')";
		return typeChanger;
	}

	/**
	 * Remove duplicate columns in a frame based on column names
	 * 
	 * @param tableName the frame with the duplicate column names
	 * @param newTable  the new frame to set
	 * @return Python syntax to remove duplicate columns
	 */
	public static String removeDuplicateColumns(String tableName, String newTable) {
		String script = newTable + " = " + tableName + ".loc[:,~" + tableName + ".columns.duplicated()]";
		return script;
	}

	/**
	 * Writes values as a Python list in round brackets, ready to follow a call such
	 * as {@code .isin}. Without a type, the type of each value decides how it is
	 * written.
	 *
	 * @param row      the values
	 * @param dataType the type of the values, or null when it is not known
	 * @return the list, such as {@code (['a','b'])}
	 */
	public static String createPandasColVec(List<Object> row, SemossDataType dataType) {
		StringBuffer str = new StringBuffer("([");
		int i = 0;
		int size = row.size();
		for (; i < size; i++) {
			if (SemossDataType.STRING == dataType || SemossDataType.FACTOR == dataType) {
				str.append(PyUtils.pyQuote(row.get(i) + ""));
			} else if (SemossDataType.INT == dataType || SemossDataType.DOUBLE == dataType) {
				str.append(row.get(i).toString());
			} else if (SemossDataType.DATE == dataType) {
				str.append("np.datetime64(" + PyUtils.pyQuote(row.get(i).toString()) + ")");
			} else if (SemossDataType.TIMESTAMP == dataType) {
				str.append("np.datetime64(" + PyUtils.pyQuote(row.get(i).toString()) + ")");
			} else {
				// just in case this is not defined yet...
				// see the type of the value and add it in based on that
				if (dataType == null) {
					if (row.get(i) instanceof String) {
						str.append(PyUtils.pyQuote((String) row.get(i)));
					} else {
						str.append(row.get(i));
					}
				} else {
					str.append(row.get(i));
				}
			}
			// if not the last entry, append a "," to separate entries
			if ((i + 1) != size) {
				str.append(",");
			}
		}
		str.append("])");
		return str.toString();
	}

	/**
	 * Writes one value the way a filter compares a column of the given type with
	 * it: text in quotes, a date as a numpy date and a number as it is.
	 *
	 * @param value    the value
	 * @param dataType the type of the column, or null to go by the type of the
	 *                 value
	 * @return the value as text of the script
	 */
	public static String formatFilterValue(Object value, SemossDataType dataType) {
		if (SemossDataType.STRING == dataType) {
			return "'" + value + "'";
		} else if (SemossDataType.INT == dataType || SemossDataType.DOUBLE == dataType) {
			return value.toString();
		} else if (SemossDataType.DATE == dataType) {
			return "np.datetime64(\"" + value.toString() + "\", format='%Y-%m-%d')";
		} else if (SemossDataType.TIMESTAMP == dataType) {
			return "np.datetime64(\"" + value.toString() + "\", format='%Y-%m-%d %H:%M:%S')";
		} else {
			// just in case this is not defined yet...
			// see the type of the value and add it in based on that
			if (dataType == null) {
				if (value instanceof String) {
					return "'" + value + "'";
				} else {
					return value + "";
				}
			} else {
				return value + "";
			}
		}
	}

	/**
	 * Builds the script that renames the columns of a data frame to names that are
	 * safe to use as headers, as {@link HeadersException#getCleanHeaders} makes
	 * them.
	 *
	 * @param frameName the variable of the data frame, which is changed in place
	 * @param colNames  the names of its columns
	 * @return the script
	 */
	public static String cleanFrameHeaders(String frameName, String[] colNames) {
		HeadersException headerChecker = HeadersException.getInstance();
		String[] pyColNames = headerChecker.getCleanHeaders(colNames);
		// map each column name to its clean name
		StringBuffer colRen = new StringBuffer("{");
		for (int i = 0; i < colNames.length; i++) {
			colRen.append(PyUtils.pyQuote(colNames[i])).append(":").append(PyUtils.pyQuote(pyColNames[i]));
			if (i < colNames.length - 1) {
				colRen.append(", ");
			}
		}
		colRen.append("}");
		String script = frameName + ".rename(columns=" + colRen + ", inplace=True)";
		return script;
	}

	/**
	 * Builds the script that names all columns of a data frame, in order.
	 *
	 * @param tableName the variable of the data frame
	 * @param headers   the new column names, one for every column
	 * @return the script
	 */
	public static String setColumnNames(String tableName, String[] headers) {
		StringBuffer sb = new StringBuffer();
		for (int headerIndex = 0; headerIndex < headers.length; headerIndex++) {
			if (sb.length() == 0) {
				sb.append("[");
			} else {
				sb.append(",");
			}
			sb.append(PyUtils.pyQuote(headers[headerIndex]));
		}
		sb.append("]");
		String headerS = tableName + ".columns=" + sb.toString();
		return headerS;
	}

	/**
	 * Builds the script that keeps only the given columns of a data frame, in the
	 * order given.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param columns      the names of the columns, where null or an empty list
	 *                     keeps all
	 * @return the script
	 */
	public static String filterByColumn(String tableName, String newTableName, List<String> columns) {
		StringBuffer sb = new StringBuffer();
		if (columns == null || columns.isEmpty()) {
			return newTableName + "=" + tableName;
		}
		sb.append("[");

		if (columns.size() == 1) {
			sb.append(PyUtils.pyQuote(columns.get(0)));
		} else {
			for (int i = 0; i < columns.size() - 1; i++) {
				sb.append(PyUtils.pyQuote(columns.get(i)) + ", ");
			}
			sb.append(PyUtils.pyQuote(columns.get(columns.size() - 1)));
		}
		sb.append("]");

		String script = newTableName + " = " + tableName + "[" + sb.toString() + "]";
		return script;
	}

	/**
	 * Builds the script that keeps the rows between two positions, or between two
	 * labels when either of them is not a whole number.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param indexEnd     the position or label to end at, as a string
	 * @param indexStart   the position or label to start at, as a string, or null
	 *                     to start at the first row
	 * @return the script
	 * @throws IllegalArgumentException when there is no start and the end is a
	 *                                  label
	 */
	public static String filterRowBySlice(String tableName, String newTableName, Object indexEnd, Object indexStart) {
		boolean nullPassed = false;
		try {
			if (indexStart == null) {
				indexStart = "0";
				nullPassed = true;
			}
			Integer.parseInt((String) indexStart);
			Integer.parseInt((String) indexEnd);

			String script = newTableName + " = " + tableName + ".iloc[" + indexStart + ":" + indexEnd + "]";
			return script;
		} catch (NumberFormatException e) {
			if (nullPassed) {
				throw new IllegalArgumentException("Incorrect input of 'null' when filtering by label.");
			}
			String script = newTableName + " = " + tableName + ".loc['" + indexStart + "':'" + indexEnd + "']";
			return script;
		}
	}

	/**
	 * Builds the script that keeps the given rows, by position when all of them are
	 * whole numbers and by label otherwise.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param rowIndex     the positions or labels, where null or an empty list
	 *                     keeps all
	 * @return the script
	 */
	public static String filterByRow(String tableName, String newTableName, List<String> rowIndex) {
		StringBuffer sb = new StringBuffer();

		if (rowIndex == null || rowIndex.isEmpty()) {
			String script = newTableName + " = " + tableName;
			return script;
		}

		try {
			sb.append("[");
			if (rowIndex.size() == 1) {
				Integer.parseInt(rowIndex.get(0));
				sb.append(rowIndex.get(0) + "]");
				String script = newTableName + " = " + tableName + ".iloc[" + sb.toString() + "]";
				return script;
			} else {
				for (int i = 0; i < rowIndex.size() - 1; i++) {
					Integer.parseInt(rowIndex.get(i));
					sb.append(rowIndex.get(i) + ", ");
				}
				Integer.parseInt(rowIndex.get(rowIndex.size() - 1));
				sb.append(rowIndex.get(rowIndex.size() - 1) + "]");
				String script = newTableName + " = " + tableName + ".iloc[" + sb.toString() + "]";
				return script;
			}
		} catch (NumberFormatException e) {
			sb.delete(0, sb.length());
			sb.append("['");
			if (rowIndex.size() == 1) {
				sb.append(rowIndex.get(0) + "']");
				String script = newTableName + " = " + tableName + ".loc[" + sb.toString() + "]";
				return script;
			} else {
				for (int i = 0; i < rowIndex.size() - 1; i++) {
					sb.append(rowIndex.get(i) + "', '");
				}
				sb.append(rowIndex.get(rowIndex.size() - 1) + "']");
				String script = newTableName + " = " + tableName + ".loc[" + sb.toString() + "]";
				return script;
			}
		}
	}

	/**
	 * Builds the script that keeps the rows where a column compares to one value.
	 * Text that is a number is compared as a number, and any other text in quotes.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param columnName   the column to compare
	 * @param operator     one of {@link #OPERATOR_LIST}, and only equal or not
	 *                     equal for a value that is not a number
	 * @param value        the value, as a string
	 * @return the script
	 * @throws IllegalArgumentException when the operator does not fit the value
	 */
	public static String filterBySingleValue(String tableName, String newTableName, String columnName, String operator,
			Object value) {
		try {
			Double.parseDouble((String) value);

			// check to ensure valid operator
			if (!OPERATOR_LIST.contains(operator.trim())) {
				throw new IllegalArgumentException("Operator " + operator.trim() + " is not a valid operator.");
			}

			String script = newTableName + " = " + tableName + "[" + tableName + "['" + columnName + "']"
					+ operator.trim() + value + "]";
			return script;

		} catch (NumberFormatException e) {
			if (!(operator.trim().equals(EQUAL) || operator.trim().equals(NOT_EQUAL))) {
				throw new IllegalArgumentException("Operator " + operator.trim() + " is not a valid operator.");
			}
			String script = newTableName + " = " + tableName + "[" + tableName + "['" + columnName + "']"
					+ operator.trim() + "'" + value + "']";
			return script;
		}
	}

	/**
	 * Builds the script that keeps the rows where a column has one of the given
	 * values. The values are compared as numbers when all of them are numbers, and
	 * as text otherwise.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param columnName   the column to compare
	 * @param values       the values, where null or an empty list keeps all rows
	 * @param negation     {@code ~} to keep the other rows, or null
	 * @return the script
	 */
	public static String filterByMultipleValues(String tableName, String newTableName, String columnName,
			List<String> values, Object negation) {
		if (negation == null) {
			negation = "";
		}
		StringBuffer sb = new StringBuffer();

		if (values == null || values.isEmpty()) {
			String script = newTableName + " = " + tableName;
			return script;
		}
		try {
			sb.append("[");
			if (values.size() == 1) {
				Double.parseDouble(values.get(0));
				sb.append(values.get(0) + "]");
				String script = newTableName + " = " + tableName + "[" + negation + tableName + "['" + columnName
						+ "'].isin(" + sb.toString() + ")]";
				return script;
			} else {
				for (int i = 0; i < values.size() - 1; i++) {
					Double.parseDouble(values.get(i));
					sb.append(values.get(i) + ", ");
				}
				Double.parseDouble(values.get(values.size() - 1));
				sb.append(values.get(values.size() - 1) + "]");
				String script = newTableName + " = " + tableName + "[" + negation + tableName + "['" + columnName
						+ "'].isin(" + sb.toString() + ")]";
				return script;
			}
		} catch (NumberFormatException e) {
			sb.delete(0, sb.length());
			sb.append("['");
			if (values.size() == 1) {
				sb.append(values.get(0) + "']");
				String script = newTableName + " = " + tableName + "[" + negation + tableName + "['" + columnName
						+ "'].isin(" + sb.toString() + ")]";
				return script;
			} else {
				for (int i = 0; i < values.size() - 1; i++) {
					sb.append(values.get(i) + "', '");
				}
				sb.append(values.get(values.size() - 1) + "']");
				String script = newTableName + " = " + tableName + "[" + negation + tableName + "['" + columnName
						+ "'].isin(" + sb.toString() + ")]";
				return script;
			}
		}
	}

	/**
	 * Builds the script that keeps the rows where a text column contains an
	 * expression.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param columnName   the column to search, which has to hold text
	 * @param expression   the regular expression to look for
	 * @param negation     {@code ~} to keep the other rows, or null
	 * @return the script
	 */
	public static String filterByExpression(String tableName, String newTableName, String columnName, Object expression,
			Object negation) {
		if (negation == null) {
			negation = "";
		}
		String script = newTableName + " = " + tableName + "[" + negation + tableName + "['" + columnName
				+ "'].str.contains('" + expression + "')]";
		return script;
	}

	/**
	 * Builds the script that keeps the rows where a column is between two numbers,
	 * both included.
	 *
	 * @param tableName    the variable of the data frame
	 * @param newTableName the variable for the result
	 * @param columnName   the column to compare
	 * @param floor        the lowest number
	 * @param ceiling      the highest number
	 * @param negation     {@code ~} to keep the other rows, or null
	 * @return the script
	 */
	public static String filterBetweenNumbers(String tableName, String newTableName, String columnName, Object floor,
			Object ceiling, Object negation) {
		if (negation == null) {
			negation = "";
		}
		String script = newTableName + " = " + tableName + "[" + negation + tableName + "['" + columnName
				+ "'].between(" + floor.toString() + ", " + ceiling.toString() + ")]";
		return script;
	}

}
