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

import java.io.IOException;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;

/**
 * Reads the rows of a pandas query that returned a list of columns.
 * <p>
 * The frame runs the query before it creates this wrapper, so there is no
 * engine, nothing to execute and nothing to close.
 */
public class RawPandasParquetWrapper implements IRawSelectWrapper {

	private PandasParquetIterator iterator = null;

	/**
	 * Sets the rows to read.
	 *
	 * @param iterator the rows of the query
	 */
	public void setPandasParquetIterator(PandasParquetIterator iterator) {
		this.iterator = iterator;
	}

	/**
	 * Does nothing. The frame runs the query before it creates this wrapper.
	 */
	@Override
	public void execute() {
		// the frame has already run the query
	}

	/**
	 * Ignores the query. The iterator holds the query that its rows come from.
	 */
	@Override
	public void setQuery(String query) {
		// the iterator holds the query of its rows
	}

	/**
	 * Gets the pandas query that the rows come from.
	 */
	@Override
	public String getQuery() {
		return this.iterator.getQuery();
	}

	/**
	 * Ignores the engine. The rows come from a frame.
	 */
	@Override
	public void setEngine(IDatabaseEngine engine) {
		// the rows come from a frame, not from an engine
	}

	/**
	 * Returns null, because the rows come from a frame and not from an engine.
	 */
	@Override
	public IDatabaseEngine getEngine() {
		return null;
	}

	/**
	 * Checks whether the iterator has another row.
	 */
	@Override
	public boolean hasNext() {
		return this.iterator.hasNext();
	}

	/**
	 * Reads the next row from the columns in memory.
	 */
	@Override
	public IHeadersDataRow next() {
		return this.iterator.next();
	}

	/**
	 * Gets the names of the columns from the iterator.
	 */
	@Override
	public String[] getHeaders() {
		return this.iterator.getHeaders();
	}

	/**
	 * Gets the types of the columns from the iterator.
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.iterator.colTypes;
	}

	/**
	 * Gets the number of values in each column, which is the number of rows.
	 */
	@Override
	public long getNumRows() {
		return this.iterator.getInitSize();
	}

	/**
	 * Multiplies the number of rows by the number of columns.
	 */
	@Override
	public long getNumRecords() {
		return getNumRows() * getHeaders().length;
	}

	/**
	 * Does nothing. The rows can be read only once.
	 */
	@Override
	public void reset() {
		// the rows are read once
	}

	/**
	 * Does nothing. The rows are in memory, so nothing is open.
	 */
	@Override
	public void close() throws IOException {
		// the rows are in memory, so nothing is open
	}

	/**
	 * Returns false. The rows are read one at a time.
	 */
	@Override
	public boolean flushable() {
		return false;
	}

	/**
	 * Returns null, because this wrapper cannot give its rows as one text.
	 */
	@Override
	public String flush() {
		return null;
	}

}
