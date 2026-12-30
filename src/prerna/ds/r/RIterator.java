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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.HeadersDataRow;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.util.Utility;

/**
 * Iterates over the rows of an R query.
 * <p>
 * The query runs once, when the iterator is created, and R keeps the result in
 * a temporary variable. The rows are then read from that variable in batches.
 * {@link #cleanUp()} removes the variable from R.
 */
public class RIterator implements Iterator<IHeadersDataRow> {

	private static final Logger classLogger = LogManager.getLogger(RIterator.class);

	private RFrameBuilder builder;
	private SelectQueryStruct qs;
	private String rQuery;

	private String tempVarName;
	/** The number of rows that the query found, before the limit and offset. */
	private int totalNumRows;
	/** The number of rows that can be read, after the limit and offset. */
	private int numRows;

	private String[] headers = null;
	private String[] colTypes = null;

	/** The batch of rows that is being read. */
	private List<Object[]> data;
	/** The position of the next row in the batch, starting at 0. */
	private int dataPos = 0;
	/** The number of the next row in R, which counts rows from 1. */
	private int rowIndex = 1;
	/** The most rows that one batch reads from R. */
	private int bulkRowSize = 10_000;

	// since dates are turned to strings to send to FE
	// need to maintain so we return the type as expected
	private Map<String, SemossDataType> convertedDates;

	private List<String> varsToCleanup = new ArrayList<>();

	/** The text that a frame uses as the key of this query in its cache. */
	private String query = null;

	/**
	 * Runs an R query and applies the limit, offset and column names of a query
	 * structure to its result.
	 *
	 * @param builder the builder that runs R scripts
	 * @param rQuery  the R query
	 * @param qs      the query structure that the R query comes from, or null to
	 *                read every row and column
	 */
	public RIterator(RFrameBuilder builder, String rQuery, SelectQueryStruct qs) {
		this.builder = builder;
		this.qs = qs;
		this.rQuery = rQuery;
		init();
	}

	/**
	 * Runs an R query and reads every row and column of its result.
	 *
	 * @param builder the builder that runs R scripts
	 * @param rQuery  the R query
	 */
	public RIterator(RFrameBuilder builder, String rQuery) {
		this.builder = builder;
		this.rQuery = rQuery;
		init();
	}

	/**
	 * Runs the query, keeps its result in a temporary R variable and counts the
	 * rows.
	 */
	private void init() {
		long start = System.currentTimeMillis();

		this.tempVarName = "temp" + Utility.getRandomString(6);
		// the braces let the query hold several statements: R runs all of them and
		// assigns the value of the last one
		String tempVarQuery = this.tempVarName + " <- {" + rQuery + "}";
		this.builder.evalR(tempVarQuery);
		this.totalNumRows = builder.getNumRows(this.tempVarName);
		this.numRows = this.totalNumRows;

		varsToCleanup.add(this.tempVarName);
		readLimitAndColumns();

		long end = System.currentTimeMillis();
		classLogger.info("TIME TO EXECUTE MAIN R SCRIPT = {}ms", end - start);
	}

	/**
	 * Applies the limit, offset and column names of a query structure to the rows
	 * that the query found. The query does not run again.
	 *
	 * @param qs the query structure that the query comes from
	 */
	public void applyQueryStruct(SelectQueryStruct qs) {
		this.qs = qs;
		readLimitAndColumns();
	}

	/**
	 * Keeps the rows within the limit and offset of the query structure, and reads
	 * the names and types of the columns.
	 */
	private void readLimitAndColumns() {
		// need to account for limit and offset
		if (this.qs != null && this.numRows > 0) {
			long limit = qs.getLimit();
			long offset = qs.getOffset();
			if (offset > numRows) {
				// well, no point in doing anything else
				this.numRows = 0;
			} else if (limit > 0 || offset > 0) {
				// java is 0 based so the FE sends 0 when they want the first record
				// but R is 1 based, so we need to add 1 to the offset value
				String updatedTempVarQuery = null;
				try {
					updatedTempVarQuery = RSyntaxHelper.determineLimitOffsetSyntax(this.tempVarName, this.numRows,
							limit, offset);
					this.builder.evalR(updatedTempVarQuery);
					// and then update the number of rows
					this.numRows = builder.getNumRows(this.tempVarName);
				} catch (IllegalArgumentException e) {
					// we have no data
					// will still run with a limit of 1 so that
					// we can grab the metadata
					updatedTempVarQuery = RSyntaxHelper.determineLimitOffsetSyntax(this.tempVarName, this.numRows, 1,
							0);
					this.builder.evalR(updatedTempVarQuery);
					// and then update the number of rows
					this.numRows = 0;
				}
			}
		}

		// obtain headers from the qs
		if (this.qs != null && !(this.qs instanceof HardSelectQueryStruct)) {
			List<Map<String, Object>> headerInfo = qs.getHeaderInfo();
			int numCols = headerInfo.size();
			this.headers = new String[numCols];
			for (int i = 0; i < numCols; i++) {
				headers[i] = headerInfo.get(i).get("alias").toString();
			}
		} else {
			this.headers = builder.getColumnNames(tempVarName);
		}
		this.colTypes = builder.getColumnTypes(tempVarName + "[," + RSyntaxHelper.createStringRColVec(headers) + "]");
	}

	/**
	 * Checks whether another row is left. When none is left, this also removes the
	 * temporary variables from R.
	 */
	@Override
	public boolean hasNext() {
		if (rowIndex <= this.numRows) {
			return true;
		} else {
			cleanUp();
			return false;
		}
	}

	/**
	 * Reads the next row. The rows come from R in batches, and a new batch is read
	 * when the current one is used up.
	 */
	@Override
	public IHeadersDataRow next() {
		// store the values in a list of objects
		Object[] values = null;

		// if the data is null or the data position has reached the total size of the
		// data
		if (this.data == null || this.dataPos + 1 > this.data.size()) {
			// rowIndex starts at 1; make it the same as the bulkRowSize
			int end = this.rowIndex + this.bulkRowSize - 1;
			if (end > this.numRows) {
				end = this.numRows;
			}

			// account for if there is a single row to output
			if (rowIndex == end) {
				values = this.builder.getDataRow(this.tempVarName + "[" + this.rowIndex + "]", headers);
				this.rowIndex++;
				this.dataPos++;
				IHeadersDataRow row = new HeadersDataRow(headers, values);
				return row;
			}

			// execute the rScript based on the headers
			long startT = System.currentTimeMillis();
			// a range of numbers in brackets selects those rows of an R data table
			String query = this.tempVarName + "[" + this.rowIndex + ":" + end + "]";
			this.data = this.builder.getBulkDataRow(query, headers);
			long endT = System.currentTimeMillis();
			classLogger.debug("TIME TO GET SUBSET OF R VALUES = {}ms", endT - startT);

			this.dataPos = 0;
		}

		// we are grabbing a single row of values - always at the next row index
		values = data.get(dataPos);

		this.rowIndex++;
		this.dataPos++;

		IHeadersDataRow row = new HeadersDataRow(headers, values);
		return row;
	}

	/**
	 * Gets the names of the columns.
	 *
	 * @return the names, in the order of the values in a row
	 */
	public String[] getHeaders() {
		return headers;
	}

	/**
	 * Sets the names of the columns to read from R.
	 *
	 * @param headers the names, in the order that a row has them
	 */
	public void setHeaders(String[] headers) {
		this.headers = headers;
	}

	/**
	 * Gets the types of the columns. They are the names that R has for its types,
	 * except for the date columns that {@link #setConvertedDates(Map)} sets.
	 *
	 * @return the types, in the order of the columns
	 */
	public String[] getColTypes() {
		return colTypes;
	}

	/**
	 * Sets the types of the columns.
	 *
	 * @param colTypes the types, in the order of the columns
	 */
	public void setColTypes(String[] colTypes) {
		this.colTypes = colTypes;
	}

	/**
	 * Sets the date columns that the query turned into text, and gives each of them
	 * its date type back.
	 *
	 * @param convertedDates the date type of each converted column, by the name of
	 *                       the column. Null or an empty map leaves the types as
	 *                       they are.
	 */
	public void setConvertedDates(Map<String, SemossDataType> convertedDates) {
		this.convertedDates = convertedDates;
		if (this.convertedDates != null && !this.convertedDates.isEmpty()) {
			String[] headers = getHeaders();
			String[] types = getColTypes();
			int size = headers.length;
			for (int i = 0; i < size; i++) {
				// R reports these columns as text, so the type comes from the query
				if (convertedDates.containsKey(headers[i])) {
					types[i] = convertedDates.get(headers[i]).toString();
				}
			}
		}
	}

	/**
	 * Gets the number of rows that the query found, before the limit and offset.
	 *
	 * @return the number of rows
	 */
	public int getTotalNumRows() {
		return this.totalNumRows;
	}

	/**
	 * Gets the query structure whose limit, offset and column names apply to the
	 * rows.
	 *
	 * @return the query structure, or null when every row and column is read
	 */
	public SelectQueryStruct getQs() {
		return this.qs;
	}

	/**
	 * Gets the text that identifies this query in the cache of a frame. It is not
	 * the R script that ran.
	 *
	 * @return the text, or null when none was set
	 */
	public String getQuery() {
		return this.query;
	}

	/**
	 * Sets the text that identifies this query in the cache of a frame.
	 *
	 * @param query the main query with its limit and offset
	 */
	public void setQuery(String query) {
		this.query = query;
	}

	/**
	 * Adds an R variable that {@link #cleanUp()} removes.
	 *
	 * @param var the name of the variable
	 */
	public void addVarForCleanup(String var) {
		this.varsToCleanup.add(var);
	}

	/**
	 * Removes the temporary variables of this query from R, then runs the garbage
	 * collector of R to free their memory. No other batch of rows can be read after
	 * this.
	 */
	public void cleanUp() {
		StringBuilder builder = new StringBuilder();
		for (String var : this.varsToCleanup) {
			builder.append("rm(").append(var).append(");");
		}
		builder.append("gc();");
		this.builder.evalR(builder.toString());
	}

	/**
	 * Gets the name of the R variable that holds the rows.
	 *
	 * @return the name of the variable
	 */
	public String getTempVarName() {
		return this.tempVarName;
	}

	/**
	 * Reads all the rows from R as JSON, with an array of values for each row.
	 *
	 * @return the JSON text
	 */
	public String getJsonOfResults() {
		// TODO: writing to file?
		// write(toJSON(dt, dataframe=c("values"), pretty=TRUE),
		// "c:/workspace/testing.json")
		return this.builder.getRJavaTranslator()
				.getString("jsonlite:::toJSON( " + this.tempVarName + "[," + RSyntaxHelper.createStringRColVec(headers)
						+ "], " + "dataframe=c('values'), factor=c('string'), na=c(NULL) )");
	}
}
