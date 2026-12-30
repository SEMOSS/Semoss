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
package prerna.engine.impl.json;

import java.io.IOException;
import java.util.Map;
import java.util.NoSuchElementException;

import net.minidev.json.JSONArray;
import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersDataRow;
import prerna.rdf.engine.wrappers.AbstractWrapper;

/**
 * Reads the rows of a JSON engine, which returns an array of values for each
 * column.
 */
public class JsonWrapper extends AbstractWrapper implements IRawSelectWrapper {

	/** The position of the next row, starting at 0. */
	protected int curRow = 0;

	/** The text between the values of a cell that holds more than one. */
	private String separator = "_";
	/** The values, one array for each column. */
	private JSONArray[] columns = null;

	/**
	 * Runs the query and keeps all of its rows in memory.
	 */
	@Override
	public void execute() throws Exception {
		Map<?, ?> result = runQuery(Map.class);
		setColumns(result);
		readData(result);
		this.curRow = 0;
	}

	/**
	 * Reads the names and types of the columns.
	 *
	 * @param result what the engine returned for the query
	 */
	private void setColumns(Map<?, ?> result) {
		this.headers = (String[]) result.get("HEADERS");
		this.rawHeaders = this.headers;
		this.numColumns = this.headers.length;

		String[] typeNames = (String[]) result.get("TYPES");
		this.types = new SemossDataType[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			this.types[i] = SemossDataType.convertStringToDataType(typeNames[i]);
		}
	}

	/**
	 * Keeps the data of the result and the number of its rows.
	 *
	 * @param result what the engine returned for the query
	 */
	protected void readData(Map<?, ?> result) {
		this.columns = (JSONArray[]) result.get("DATA");
		this.numRows = ((Number) result.get("COUNT")).longValue();
		if (result.containsKey("SEPARATOR")) {
			this.separator = (String) result.get("SEPARATOR");
		}
	}

	/**
	 * Reads the values of a row.
	 *
	 * @param row the position of the row, starting at 0
	 * @return the values in the order of the columns
	 */
	protected Object[] readRow(int row) {
		Object[] values = new Object[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			Object value = this.columns[i].get(row);
			values[i] = value instanceof JSONArray cell ? joinValues(cell) : value;
		}
		return values;
	}

	/**
	 * Joins the values of a cell that holds more than one into one text, with the
	 * separator between them.
	 *
	 * @param cell the values of the cell
	 * @return the text, empty when the cell has no values
	 */
	private String joinValues(JSONArray cell) {
		StringBuilder joined = new StringBuilder();
		for (int i = 0; i < cell.size(); i++) {
			if (i > 0) {
				joined.append(this.separator);
			}
			joined.append(cell.get(i));
		}
		return joined.toString();
	}

	/**
	 * Checks whether there is another row in memory.
	 */
	@Override
	public boolean hasNext() {
		return this.curRow < this.numRows;
	}

	/**
	 * Reads the next row.
	 *
	 * @throws NoSuchElementException if there are no more rows
	 */
	@Override
	public IHeadersDataRow next() {
		if (!hasNext()) {
			throw new NoSuchElementException();
		}
		return new HeadersDataRow(this.headers, readRow(this.curRow++));
	}

	/**
	 * Gets the names of the columns.
	 */
	@Override
	public String[] getHeaders() {
		return this.headers;
	}

	/**
	 * Gets the types of the columns, which the engine finds from the first values.
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.types;
	}

	/**
	 * Gets the number of rows that the engine counted.
	 */
	@Override
	public long getNumRows() {
		return this.numRows;
	}

	/**
	 * Counts the values, which is the number of rows times the number of columns.
	 */
	@Override
	public long getNumRecords() {
		return this.numRows * this.numColumns;
	}

	/**
	 * Goes back to the first row. The rows are in memory, so the query does not run
	 * again.
	 */
	@Override
	public void reset() {
		this.curRow = 0;
	}

	/**
	 * Does nothing, because the rows are in memory.
	 */
	@Override
	public void close() throws IOException {
		// nothing to close
	}

	/**
	 * Always returns false, because the rows are read one by one.
	 */
	@Override
	public boolean flushable() {
		return false;
	}

	/**
	 * Always returns null, because this wrapper is not flushable.
	 */
	@Override
	public String flush() {
		return null;
	}

}
