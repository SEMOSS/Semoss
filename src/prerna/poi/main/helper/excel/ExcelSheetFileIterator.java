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
package prerna.poi.main.helper.excel;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.ds.util.flatfile.AbstractFileIterator;
import prerna.poi.main.helper.FileHelperUtil;
import prerna.query.querystruct.ExcelQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.util.ArrayUtilityMethods;
import prerna.util.Utility;

/**
 * Reads a range of an Excel sheet as rows. The range's first row holds the
 * headers, and each row after it, to the range's last row, is a data row. The
 * file holds no blank rows, so they are skipped. Values are converted to each
 * column's type, from the query struct or predicted from the range.
 */
public class ExcelSheetFileIterator extends AbstractFileIterator {

	/**
	 * The table name of the selectors added for a query struct that names no
	 * columns, the DND__column form the file imports read.
	 */
	private static final String SELECTOR_TABLE = "DND";

	/**
	 * The sheet being read.
	 */
	private Sheet sheet;

	/**
	 * The sheet's rows in order, as the file holds them, without its blank rows.
	 */
	private Iterator<Row> sheetIterator;

	/**
	 * The range read, such as A1:H39.
	 */
	private ExcelRange range;

	/**
	 * The range's 1-based bounds: start column, start row, end column, end row.
	 */
	private int[] rangeIndex;

	/**
	 * The query struct naming the file, sheet, range, columns and types. Its column
	 * types are set to the ones this iterator uses.
	 */
	private ExcelQueryStruct qs;

	/**
	 * The range as the query struct gives it, such as A1:H39.
	 */
	private String sheetRange;

	/**
	 * The 1-based sheet column of each returned column, in the order of
	 * {@link #headers}.
	 */
	private int[] headerIndices;

	/**
	 * The number of columns returned; the range's width until the columns are
	 * chosen.
	 */
	private int numHeaders;

	/**
	 * The range's header row, cleaned into unique column names, with a blank header
	 * named BLANK_HEADER.
	 */
	private String[] cleanedRangeHeaders;

	/**
	 * The 1-based row the next read starts from.
	 */
	private int curRow;

	/**
	 * The range's first column, 1-based.
	 */
	private int startCol;

	/**
	 * The range's last column, 1-based.
	 */
	private int endCol;

	/**
	 * The range's last row, 1-based.
	 */
	private int endRow;

	/**
	 * Opens the query struct's workbook and reads the range of its sheet.
	 *
	 * @param qs the query struct naming the file, its password when it has one, the
	 *           sheet, the range, and the columns and types to read
	 */
	public ExcelSheetFileIterator(ExcelQueryStruct qs) {
		this(null, qs);
	}

	/**
	 * Reads the query struct's range of a sheet: finds the header row, chooses the
	 * columns and their types, and loads the first data row.
	 *
	 * @param sheet the sheet to read, already open; null opens the query struct's
	 *              workbook and takes its sheet
	 * @param qs    the query struct naming the range, and the columns and types to
	 *              read
	 * @throws IllegalArgumentException when the range's first row, its header row,
	 *                                  is blank
	 */
	public ExcelSheetFileIterator(Sheet sheet, ExcelQueryStruct qs) {
		if (sheet == null) {
			ExcelWorkbookFileHelper helper = new ExcelWorkbookFileHelper();
			helper.parse(qs.getFilePath(), qs.getPassword());
			sheet = helper.getSheet(qs.getSheetName());
		}
		this.fileLocation = qs.getFilePath();
		this.sheet = sheet;
		this.sheetIterator = this.sheet.iterator();

		this.qs = qs;
		this.sheetRange = qs.getSheetRange();

		this.range = new ExcelRange(this.sheetRange);
		this.rangeIndex = range.getIndices();

		// the range's first row holds the headers, so the data starts on the next one
		this.curRow = this.rangeIndex[1] + 1;
		this.startCol = this.rangeIndex[0];
		this.endCol = this.rangeIndex[2];
		this.endRow = this.rangeIndex[3];

		this.dataTypeMap = qs.getColumnTypes();
		// FileRead leaves out the additional types and the renamed headers when the
		// pixel does not give them
		this.additionalTypesMap = qs.getAdditionalTypes() != null ? qs.getAdditionalTypes() : new HashMap<>();
		this.newHeaders = qs.getNewHeaderNames() != null ? qs.getNewHeaderNames() : new HashMap<>();

		// the range's first row holds the headers, so it must be a row the file holds
		Row headerRow = nextRowInRange(this.rangeIndex[1]);
		if (headerRow == null || headerRow.getRowNum() + 1 != this.rangeIndex[1]) {
			throw new IllegalArgumentException(
					"Unable to locate header row " + this.rangeIndex[1] + " for range " + this.sheetRange);
		}
		// one header per column of the range, blank past the row's last cell
		this.numHeaders = endCol - (startCol - 1);
		String[] curHeaders = new String[numHeaders];
		for (int i = 0; i < numHeaders; i++) {
			int colIndex = (startCol - 1) + i;
			if (colIndex < headerRow.getLastCellNum()) {
				Object cellValue = ExcelParsing.getCell(headerRow.getCell(colIndex));
				curHeaders[i] = cellValue != null ? cellValue.toString() : "";
			} else {
				curHeaders[i] = "";
			}
		}
		cleanedRangeHeaders = ExcelSheetPreProcessor.getCleanedRangeHeaders(curHeaders);
		setSelectors(qs.getSelectors());

		this.numHeaders = this.headerIndices.length;
		// load the first data row so hasNext can answer
		getNextRow();

		this.limit = qs.getLimit();
		this.offset = qs.getOffset();
	}

	/**
	 * Reads the range's next row the file holds into {@link #nextRow}, taking each
	 * returned column's cell, or sets it to null when the range has no more rows.
	 */
	@Override
	public void getNextRow() {
		Row row = nextRowInRange(this.curRow);
		if (row == null) {
			this.nextRow = null;
			return;
		}

		this.nextRow = new Object[this.headerIndices.length];
		for (int i = 0; i < numHeaders; i++) {
			int cellIndex = this.headerIndices[i];
			// remember, excel is 1 based while java is 0
			Cell c = row.getCell(cellIndex - 1);
			this.nextRow[i] = ExcelParsing.getCell(c);
		}
		// the next read starts on the row after this one
		this.curRow = row.getRowNum() + 2;
	}

	/**
	 * Returns the first row the file holds from a row number to the end of the
	 * range. The sheet's iterator gives only the rows the file holds, in order, and
	 * leaves out blank rows, so rows are matched by their number instead of
	 * counted.
	 *
	 * @param fromRow the 1-based row number to start from
	 * @return the row, or null when the range or the sheet has no more rows
	 */
	private Row nextRowInRange(int fromRow) {
		while (this.sheetIterator.hasNext()) {
			Row row = this.sheetIterator.next();
			// excel is 1 based while poi is 0 based
			int rowNumber = row.getRowNum() + 1;
			if (rowNumber > this.endRow) {
				return null;
			}
			if (rowNumber >= fromRow) {
				return row;
			}
		}
		return null;
	}

	/**
	 * Converts a row's values to their column types. Excel gives numbers, booleans
	 * and dates already typed, and those are kept as they are; text is parsed. A
	 * number written as text is negative when it starts with a parenthesis or a
	 * minus sign, and is read from its digits, decimal point and E; text that is
	 * still not a number is no value. A date keeps its moment and takes the
	 * column's pattern, and a date written as text is read with that pattern, or
	 * with the date and timestamp patterns SemossDate knows.
	 *
	 * @param row             the values as read
	 * @param types           each column's type
	 * @param additionalTypes each column's additional type, such as a date's
	 *                        pattern, or null
	 * @return the converted values, with null for an empty cell
	 */
	@Override
	protected Object[] cleanRow(Object[] row, SemossDataType[] types, String[] additionalTypes) {
		Object[] cleanRow = new Object[row.length];
		for (int i = 0; i < row.length; i++) {
			Object val = row[i];
			if (val == null) {
				continue;
			}
			SemossDataType type = types[i];
			String additionalFormatting = additionalTypes[i];

			if (type == SemossDataType.STRING) {
				cleanRow[i] = val;
			} else if (type == SemossDataType.INT) {
				if (val instanceof Number number) {
					double numeric = number.doubleValue();
					if (numeric < Integer.MIN_VALUE || numeric > Integer.MAX_VALUE) {
						throw new IllegalArgumentException("Excel value exceeds INT range in column " + this.headers[i]
								+ ". Set the column type to DOUBLE and retry.");
					}
					cleanRow[i] = number.intValue();
				} else {
					String strVal = val.toString();
					try {
						// a leading parenthesis or minus sign makes the number negative
						int mult = 1;
						if (strVal.startsWith("(") || strVal.startsWith("-")) {
							mult = -1;
						}
						strVal = strVal.replaceAll("[^0-9\\.E]", "");
						cleanRow[i] = mult * Integer.parseInt(strVal.trim());
					} catch (NumberFormatException ex) {
						// not a whole number, so no value
						cleanRow[i] = null;
					}
				}
			} else if (type == SemossDataType.DOUBLE) {
				if (val instanceof Number) {
					cleanRow[i] = ((Number) val).doubleValue();
				} else {
					String strVal = val.toString();
					try {
						// a leading parenthesis or minus sign makes the number negative
						int mult = 1;
						if (strVal.startsWith("(") || strVal.startsWith("-")) {
							mult = -1;
						}
						strVal = strVal.replaceAll("[^0-9\\.E]", "");
						cleanRow[i] = mult * Double.parseDouble(strVal.trim());
					} catch (NumberFormatException ex) {
						// not a number, so no value
						cleanRow[i] = null;
					}
				}
			} else if (type == SemossDataType.DATE) {
				if (val instanceof SemossDate) {
					if (additionalFormatting != null) {
						cleanRow[i] = new SemossDate(((SemossDate) val).getZonedDateTime(), additionalFormatting);
					} else {
						cleanRow[i] = val;
					}
				} else {
					String strVal = val.toString();
					if (additionalFormatting != null) {
						cleanRow[i] = new SemossDate(strVal, additionalFormatting, Utility.getApplicationZoneIdObj());
					} else {
						cleanRow[i] = SemossDate.genDateObj(strVal, Utility.getApplicationZoneIdObj());
					}
				}
			} else if (type == SemossDataType.TIMESTAMP) {
				if (val instanceof SemossDate) {
					if (additionalFormatting != null) {
						cleanRow[i] = new SemossDate(((SemossDate) val).getZonedDateTime(), additionalFormatting);
					} else {
						cleanRow[i] = val;
					}
				} else {
					String strVal = val.toString();
					if (additionalFormatting != null) {
						cleanRow[i] = new SemossDate(strVal, additionalFormatting, Utility.getApplicationZoneIdObj());
					} else {
						cleanRow[i] = SemossDate.genTimeStampDateObj(strVal, Utility.getApplicationZoneIdObj());
					}
				}
			} else if (type == SemossDataType.BOOLEAN) {
				cleanRow[i] = Boolean.parseBoolean(val.toString());
			}
		}

		return cleanRow;
	}

	/**
	 * Chooses the columns to return, their names and their types. The columns are
	 * the query struct's selectors when it has any, else the columns its types
	 * name, else every column of the range. A renamed column is returned under its
	 * new name. When the query struct gives no types, they are predicted from the
	 * range's data rows. The columns are returned in the sheet's order, and the
	 * query struct's types are set to the ones used. A query struct with no
	 * selectors gets one for each column returned, in the same order, since the
	 * task's header info and the frame import read the columns from them.
	 *
	 * @param qsSelectors the query struct's selectors, each a column by its name
	 * @throws IllegalArgumentException when a selector is not a plain column
	 */
	private void setSelectors(List<IQuerySelector> qsSelectors) {
		if (!qsSelectors.isEmpty()) {
			int numSelectors = qsSelectors.size();

			String[] selectors = new String[numSelectors];
			for (int i = 0; i < numSelectors; i++) {
				QueryColumnSelector newSelector = (QueryColumnSelector) qsSelectors.get(i);
				if (newSelector.getSelectorType() != IQuerySelector.SELECTOR_TYPE.COLUMN) {
					throw new IllegalArgumentException("Cannot perform math on a excel import");
				}
				selectors[i] = newSelector.getAlias();
			}

			String[] allHeaders = cleanedRangeHeaders;
			if (allHeaders.length != selectors.length) {
				// some of the range's columns: find each selector's column by its header
				// in the file, which is the renamed column's old name
				String[] orderedAliasSelectors = new String[selectors.length];
				String[] orderedCSVSelectors = new String[selectors.length];

				int counter = 0;
				for (String alias : selectors) {
					String oldHeader = alias;
					if (this.newHeaders.containsKey(alias)) {
						oldHeader = newHeaders.get(alias);
					}
					if (ArrayUtilityMethods.arrayContainsValue(allHeaders, oldHeader)) {
						orderedAliasSelectors[counter] = alias;
						orderedCSVSelectors[counter] = oldHeader;
						counter++;
					} else {
						throw new IllegalArgumentException("Excel column is not in the selected range: " + alias);
					}
				}
				this.headers = orderedAliasSelectors;
				this.headerIndices = findHeaderIndicies(allHeaders, orderedCSVSelectors);
			} else {
				// every column of the range, under its new name when it was renamed
				this.headers = allHeaders;
				this.headerIndices = new int[this.headers.length];
				for (int i = 0; i < this.headers.length; i++) {
					this.headerIndices[i] = i + startCol;
					this.headers[i] = renamedHeader(this.headers[i]);
				}
			}
		} else if (this.dataTypeMap != null && !this.dataTypeMap.isEmpty()) {
			// the columns the types name, found by their header in the file
			this.headers = dataTypeMap.keySet().toArray(new String[dataTypeMap.size()]);
			String[] headersInRange = cleanedRangeHeaders;
			String[] tempHeaders = new String[this.headers.length];
			for (int index = 0; index < this.headers.length; index++) {
				String header = this.headers[index];
				// a renamed column is found by its old name
				if (this.newHeaders.containsKey(header)) {
					tempHeaders[index] = this.newHeaders.get(header);
				} else {
					tempHeaders[index] = this.headers[index];
				}
			}
			this.headerIndices = this.findHeaderIndicies(headersInRange, tempHeaders);
		}

		if (dataTypeMap == null || dataTypeMap.isEmpty()) {
			if (this.headers == null) {
				// every column of the range, under its new name when it was renamed
				this.headers = this.cleanedRangeHeaders;
				this.headerIndices = new int[this.headers.length];
				for (int i = 0; i < this.headers.length; i++) {
					this.headerIndices[i] = i + startCol;
					this.headers[i] = renamedHeader(this.headers[i]);
				}
			}
			setUnknownTypes();
		}

		// return the columns in the sheet's order
		List<Integer> headerIndiciesList = Arrays.stream(headerIndices).boxed().collect(Collectors.toList());

		String[] sortedHeaders = new String[this.headers.length];
		int[] sortedIndicies = Arrays.copyOf(this.headerIndices, this.headerIndices.length);
		Arrays.sort(sortedIndicies);
		for (int i = 0; i < sortedIndicies.length; i++) {
			int index = sortedIndicies[i];
			int headerIndex = headerIndiciesList.indexOf(index);
			sortedHeaders[i] = this.headers[headerIndex];
		}
		this.headers = sortedHeaders;
		this.headerIndices = sortedIndicies;

		// each returned column's type and additional type, by its name
		this.types = new SemossDataType[this.headers.length];
		this.additionalTypes = new String[this.headers.length];
		for (int i = 0; i < this.headers.length; i++) {
			this.types[i] = SemossDataType.convertStringToDataType(this.dataTypeMap.get(this.headers[i]));
			this.additionalTypes[i] = this.additionalTypesMap.get(this.headers[i]);
		}

		qs.setColumnTypes(this.dataTypeMap);
		qs.setAdditionalTypes(this.additionalTypesMap);

		// a query struct that named no columns gets a selector for each one returned,
		// set by its parts so a header holding __ is kept whole
		if (qsSelectors.isEmpty()) {
			for (String header : this.headers) {
				QueryColumnSelector selector = new QueryColumnSelector();
				selector.setTable(SELECTOR_TABLE);
				selector.setColumn(header);
				this.qs.addSelector(selector);
			}
		}
	}

	/**
	 * The name a column of the file is returned under: the new name it was renamed
	 * to, or its header when it was not renamed.
	 *
	 * @param header the column's header in the file
	 * @return the column's name
	 */
	private String renamedHeader(String header) {
		String name = header;
		for (Map.Entry<String, String> rename : this.newHeaders.entrySet()) {
			if (rename.getValue().equals(header)) {
				name = rename.getKey();
			}
		}
		return name;
	}

	/**
	 * Predicts each returned column's type from the range's data rows, for a query
	 * struct that gives no types. A range with only its header row predicts from
	 * that row.
	 */
	private void setUnknownTypes() {
		int startRowForTypes = this.rangeIndex[1] + 1;
		if (startRowForTypes > this.rangeIndex[3]) {
			startRowForTypes = this.rangeIndex[3];
		}
		ExcelRange dataRange = new ExcelRange(this.rangeIndex[0], this.rangeIndex[2], startRowForTypes,
				this.rangeIndex[3]);
		Object[][] prediction = ExcelParsing.predictTypes(this.sheet, dataRange.getRangeSyntax());
		Object[][] selectedPrediction = new Object[this.headers.length][];
		for (int i = 0; i < this.headers.length; i++) {
			selectedPrediction[i] = prediction[this.headerIndices[i] - this.startCol];
		}
		Map[] predictionMaps = FileHelperUtil.generateDataTypeMapsFromPrediction(this.headers, selectedPrediction);
		this.dataTypeMap = predictionMaps[0];
		this.additionalTypesMap = predictionMaps[1];
	}

	/**
	 * Finds the sheet column of each header among the range's headers.
	 *
	 * @param sheetHeaders the range's headers, in column order
	 * @param headers      the headers to find
	 * @return each header's 1-based sheet column, or the column before the range's
	 *         first for a header the range does not have
	 */
	private int[] findHeaderIndicies(String[] sheetHeaders, String[] headers) {
		int numHeadersToGet = headers.length;
		int[] indicesToGet = new int[numHeadersToGet];
		for (int colIdx = 0; colIdx < numHeadersToGet; colIdx++) {
			String headerToGet = headers[colIdx];
			// the header's place in the range, moved to the range's first column
			indicesToGet[colIdx] = ArrayUtilityMethods.arrayContainsValueAtIndex(sheetHeaders, headerToGet) + startCol;
		}

		return indicesToGet;
	}

	/**
	 * Starts the range over: the sheet is read again from its first row, so the
	 * next {@link #getNextRow()} reads the range's first data row. The sheet stays
	 * open after {@link #close()}, so it can be read again.
	 */
	@Override
	public void reset() {
		this.sheetIterator = this.sheet.iterator();
		this.curRow = this.rangeIndex[1] + 1;
		this.nextRow = null;
	}

	/**
	 * Closes nothing: the iterator does not own the sheet's workbook, and the sheet
	 * stays readable so {@link #reset()} can read the range again.
	 */
	@Override
	public void close() throws IOException {
		// the sheet's workbook belongs to whoever opened it
	}

	/**
	 * The query struct naming the file, sheet, range, columns and types.
	 *
	 * @return the query struct
	 */
	public ExcelQueryStruct getQs() {
		return this.qs;
	}

	/**
	 * Replaces the query struct. The range, columns and types already chosen stay
	 * as they are.
	 *
	 * @param qs the query struct
	 */
	public void setQs(ExcelQueryStruct qs) {
		this.qs = qs;
	}

	/**
	 * The sheet being read.
	 *
	 * @return the sheet
	 */
	public Sheet getSheet() {
		return this.sheet;
	}

	/**
	 * The 1-based sheet column of each returned column, in the order of
	 * {@link #getHeaders()}.
	 *
	 * @return the columns
	 */
	public int[] getHeaderIndicies() {
		return this.headerIndices;
	}

}
