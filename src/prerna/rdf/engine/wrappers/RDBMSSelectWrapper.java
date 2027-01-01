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

import java.sql.Types;
import java.util.NoSuchElementException;

import prerna.engine.api.ISelectStatement;
import prerna.engine.api.ISelectWrapper;
import prerna.util.Constants;

/**
 * Reads a SQL query as statements with a value for each column.
 */
public class RDBMSSelectWrapper extends AbstractRDBMSSelectWrapper implements ISelectWrapper {

	/** The row that is read and not returned yet. */
	private ISelectStatement currentRow = null;

	/**
	 * Runs the query. A row that was read from an earlier run is dropped.
	 */
	@Override
	public void execute() throws Exception {
		this.currentRow = null;
		super.execute();
	}

	/**
	 * Checks whether there is another row. It reads the row ahead and keeps it for
	 * {@link #next()}, so calling this many times does not skip a row.
	 */
	@Override
	public boolean hasNext() {
		if (this.currentRow == null && moveToNextRow()) {
			this.currentRow = readRow();
		}
		return this.currentRow != null;
	}

	/**
	 * Returns the row that was read ahead.
	 *
	 * @throws NoSuchElementException if there are no more rows
	 */
	@Override
	public ISelectStatement next() {
		if (!hasNext()) {
			throw new NoSuchElementException();
		}
		ISelectStatement row = this.currentRow;
		this.currentRow = null;
		return row;
	}

	/**
	 * Reads the current row of the result. A missing value becomes empty text.
	 *
	 * @return the statement, with a value and a raw value for each column
	 */
	private ISelectStatement readRow() {
		ISelectStatement statement = new SelectStatement();
		for (int i = 0; i < this.numColumns; i++) {
			Object value = getValue(i);
			if (value == null) {
				value = "";
			}
			statement.setVar(this.headers[i], value);
			statement.setRawVar(this.headers[i], getRawValue(value, i));
		}
		return statement;
	}

	/**
	 * Converts a text value to the URI that an RDF database has for it. The query
	 * builder names a property table__property, which gives a URI with the property
	 * and then the table.
	 *
	 * @param value  the value
	 * @param column the column, starting at 0
	 * @return the URI, or the value itself when it is empty or not text
	 */
	private Object getRawValue(Object value, int column) {
		String header = this.headers[column];
		if (!isText(this.columnTypes[column]) || header == null || header.isEmpty() || value.toString().isEmpty()) {
			return value;
		}
		String concept = header;
		if (header.contains("__")) {
			// the column Movie__Title gives the URI .../Concept/Title/Movie/value
			String[] parts = header.split("__");
			concept = parts[1] + "/" + parts[0];
		}
		return Constants.CONCEPT_URI + concept + "/" + value;
	}

	/**
	 * Checks whether a column holds text.
	 *
	 * @param type the JDBC type of the column, one of the constants in
	 *             {@link Types}
	 * @return true for the text types {@code VARCHAR}, {@code CHAR}, {@code NCHAR}
	 *         and {@code LONGNVARCHAR}
	 */
	private static boolean isText(int type) {
		return type == Types.LONGNVARCHAR || type == Types.VARCHAR || type == Types.CHAR || type == Types.NCHAR;
	}

	/**
	 * Gets the same names as {@link #getDisplayVariables()}.
	 */
	@Override
	public String[] getVariables() {
		return getDisplayVariables();
	}

	/**
	 * Gets the names that the values of a statement are stored under: the alias of
	 * a column in the query, or its name when it has none.
	 */
	@Override
	public String[] getDisplayVariables() {
		return this.headers;
	}

	/**
	 * Gets the names of the columns in the database.
	 */
	@Override
	public String[] getPhysicalVariables() {
		return this.rawHeaders;
	}

}
