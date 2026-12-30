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

import java.util.Iterator;
import java.util.List;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.HeadersDataRow;

/**
 * Iterates over the rows of a pandas query that returned its values column by
 * column.
 * <p>
 * All the columns are in memory. A column is a list or an array of numbers, and
 * every column has the same number of values.
 */
public class PandasParquetIterator implements Iterator<IHeadersDataRow> {

	private String[] headers = null;
	/** The query the rows come from, which each row carries. */
	private String query = null;

	public SemossDataType[] colTypes = null;
	public Object blob = null;

	/** The columns, each a list or an array of numbers. */
	public Object[] finalList = null;
	/** The kind of each column: list, long, int, float or double. */
	public String[] finalTypes = null;
	/** The number of rows. */
	public int finalSize = 0;
	/** The position of the next row. */
	public int cursor = 0;

	/**
	 * Creates the iterator over the columns of a query.
	 *
	 * @param headers  the names of the columns
	 * @param blob     the columns, as a list with one entry per column
	 * @param colTypes the types of the columns
	 */
	public PandasParquetIterator(String[] headers, Object blob, SemossDataType[] colTypes) {
		this.headers = headers;
		this.blob = blob;
		this.colTypes = colTypes;
		readColumns();
	}

	/**
	 * Reads the kind of each column and the number of rows. A result that is not a
	 * list of columns has no rows.
	 */
	private void readColumns() {
		if (!(this.blob instanceof List<?> columns)) {
			return;
		}
		this.finalList = new Object[columns.size()];
		this.finalTypes = new String[columns.size()];
		for (int colIndex = 0; colIndex < columns.size(); colIndex++) {
			Object column = columns.get(colIndex);
			// in Java each kind of number array is a type of its own, so each one needs its
			// own check. A column of any other kind stays null, and reading a value from it
			// fails
			if (column instanceof long[] values) {
				setColumn(colIndex, column, "long", values.length);
			} else if (column instanceof int[] values) {
				setColumn(colIndex, column, "int", values.length);
			} else if (column instanceof double[] values) {
				setColumn(colIndex, column, "double", values.length);
			} else if (column instanceof float[] values) {
				setColumn(colIndex, column, "float", values.length);
			} else if (column instanceof List<?> values) {
				setColumn(colIndex, column, "list", values.size());
			}
		}
	}

	/**
	 * Keeps a column that this iterator can read.
	 *
	 * @param colIndex the position of the column
	 * @param column   the values of the column
	 * @param type     the kind of the column
	 * @param size     the number of values
	 */
	private void setColumn(int colIndex, Object column, String type, int size) {
		this.finalList[colIndex] = column;
		this.finalTypes[colIndex] = type;
		this.finalSize = size;
	}

	/**
	 * Checks whether the position of the next row is before the end of the columns.
	 */
	@Override
	public boolean hasNext() {
		return this.cursor < this.finalSize;
	}

	/**
	 * Builds the next row from the value that each column has at the current
	 * position.
	 */
	@Override
	public IHeadersDataRow next() {
		Object[] values = new Object[this.finalList.length];
		for (int colIndex = 0; colIndex < this.finalList.length; colIndex++) {
			values[colIndex] = readValue(colIndex);
		}
		this.cursor++;
		IHeadersDataRow row = new HeadersDataRow(this.headers, values);
		row.setQuery(this.query);
		return row;
	}

	/**
	 * Reads the value of a column in the current row.
	 *
	 * @param colIndex the position of the column
	 * @return the value
	 */
	private Object readValue(int colIndex) {
		Object column = this.finalList[colIndex];
		if (column instanceof long[] values) {
			return values[this.cursor];
		} else if (column instanceof int[] values) {
			return values[this.cursor];
		} else if (column instanceof double[] values) {
			return values[this.cursor];
		} else if (column instanceof float[] values) {
			return values[this.cursor];
		} else if (column instanceof List<?> values) {
			return values.get(this.cursor);
		}
		throw new IllegalStateException("Column " + this.headers[colIndex] + " is not a list or an array of numbers");
	}

	/**
	 * Gets the names of the columns.
	 *
	 * @return the headers
	 */
	public String[] getHeaders() {
		return this.headers;
	}

	/**
	 * Gets the number of rows.
	 *
	 * @return the number of rows
	 */
	public int getInitSize() {
		return this.finalSize;
	}

	/**
	 * Sets the query the rows come from.
	 *
	 * @param query the query
	 */
	public void setQuery(String query) {
		this.query = query;
	}

	/**
	 * Gets the query the rows come from.
	 *
	 * @return the query
	 */
	public String getQuery() {
		return this.query;
	}

}
