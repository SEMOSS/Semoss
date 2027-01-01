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
package prerna.rdf.engine.wrappers;

import java.io.IOException;

import prerna.algorithm.api.SemossDataType;
import prerna.ds.r.RIterator;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;

/**
 * Reads the rows of a query on R. An {@link RIterator} runs the query, keeps
 * its result in a variable in R, and reads the rows from it. This wrapper gives
 * that iterator the form of the other wrappers. An R engine reads its data this
 * way, and so does a frame that is held in R.
 */
public class RawRSelectWrapper extends AbstractWrapper implements IRawSelectWrapper {

	/**
	 * The query structure whose limit, offset and column names apply to the rows,
	 * or null to read every row and column.
	 */
	private final SelectQueryStruct qs;
	/** Runs the R query and holds its rows. It is null until the wrapper runs. */
	private RIterator output = null;

	/**
	 * Creates a wrapper that reads every row and column of an R query.
	 */
	public RawRSelectWrapper() {
		this(null);
	}

	/**
	 * Creates a wrapper that reads an R query with the limit, offset and column
	 * names of a query structure.
	 *
	 * @param qs the query structure that the R query comes from, or null to read
	 *           every row and column
	 */
	public RawRSelectWrapper(SelectQueryStruct qs) {
		this.qs = qs;
	}

	/**
	 * Runs the query on the engine and reads the names and types of its columns.
	 */
	@Override
	public void execute() throws Exception {
		this.output = runQuery();
		setDefaults();
	}

	/**
	 * Runs the query on the engine, then applies the query structure to its rows.
	 *
	 * @return the rows
	 * @throws Exception if the query cannot run
	 */
	private RIterator runQuery() throws Exception {
		RIterator rows = (RIterator) this.engine.execQuery(this.query);
		if (this.qs != null) {
			rows.applyQueryStruct(this.qs);
		}
		return rows;
	}

	/**
	 * Reads the rows of an R query that has run already, without an engine. A frame
	 * in R uses this for its own queries.
	 *
	 * @param output the rows of the query
	 */
	public void directExecution(RIterator output) {
		this.output = output;
		setDefaults();
	}

	/**
	 * Reads the next row from R.
	 */
	@Override
	public IHeadersDataRow next() {
		return output.next();
	}

	/**
	 * Checks whether there is another row. The iterator removes its variables in R
	 * after the last one.
	 */
	@Override
	public boolean hasNext() {
		return output.hasNext();
	}

	/**
	 * Reads the names and types of the columns from the rows. The columns have one
	 * name in R, so the names that callers see are also the names of the database.
	 */
	private void setDefaults() {
		this.rawHeaders = output.getHeaders();
		this.headers = this.rawHeaders;

		String[] strTypes = output.getColTypes();
		this.types = new SemossDataType[this.rawHeaders.length];
		for (int i = 0; i < this.rawHeaders.length; i++) {
			this.types[i] = SemossDataType.convertStringToDataType(strTypes[i]);
		}
	}

	/**
	 * Gets the names of the columns.
	 */
	@Override
	public String[] getHeaders() {
		return headers;
	}

	/**
	 * Gets the types of the columns, which come from their types in R.
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.types;
	}

	/**
	 * Runs the query again to go back to the first row. The names and types of the
	 * columns stay the same.
	 */
	@Override
	public void reset() throws Exception {
		this.output = runQuery();
	}

	/**
	 * Removes the variables of the query in R. A wrapper that never ran has nothing
	 * to remove.
	 */
	@Override
	public void close() throws IOException {
		if (this.output != null) {
			this.output.cleanUp();
		}
	}

	/**
	 * Counts the rows that the R query found, before the limit and offset of the
	 * query structure. The query runs first when that was not done yet.
	 */
	@Override
	public long getNumRows() throws Exception {
		// a deferred read runs on the first request for its number of rows
		if (this.output == null) {
			execute();
		}
		if (this.numRows == 0) {
			this.numRows = this.output.getTotalNumRows();
		}
		return this.numRows;
	}

	/**
	 * Counts the values, which is {@link #getNumRows()} times the number of
	 * columns.
	 */
	@Override
	public long getNumRecords() throws Exception {
		return getNumRows() * this.headers.length;
	}

	/**
	 * Always returns false. As JSON, a text value of NA would become null, so the
	 * rows are read one by one.
	 */
	@Override
	public boolean flushable() {
		return false;
	}

	/**
	 * Reads the whole result as JSON text. It works although {@link #flushable()}
	 * returns false, so check that method first.
	 */
	@Override
	public String flush() {
		return this.output.getJsonOfResults();
	}

	/**
	 * Gets the text that identifies the query in the cache of a frame, and not the
	 * R code that ran. Call this only after the wrapper ran.
	 *
	 * @return the text, or null when none was set
	 */
	@Override
	public String getQuery() {
		return output.getQuery();
	}

	/**
	 * Gets the iterator that holds the rows.
	 *
	 * @return the iterator, or null when the wrapper never ran
	 */
	public RIterator getOutput() {
		return this.output;
	}
}
