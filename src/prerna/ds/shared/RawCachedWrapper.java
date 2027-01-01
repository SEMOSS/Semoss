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
package prerna.ds.shared;

import java.io.IOException;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;

/**
 * Reads rows that are cached in memory.
 * <p>
 * The rows are collected before they are read, so there is no engine, nothing
 * to execute and nothing to close.
 */
public class RawCachedWrapper implements IRawSelectWrapper {

	private CachedIterator iterator = null;

	/**
	 * Says whether the cache still has to be filled.
	 *
	 * @return true until {@link CachedIterator#processCache()} marks the cache as
	 *         complete
	 */
	public boolean first() {
		return this.iterator.getFirst();
	}

	/**
	 * Gets the cached rows, and starts an empty cache when there is none.
	 *
	 * @return the cached rows
	 */
	public CachedIterator getIterator() {
		if (this.iterator == null) {
			this.iterator = new CachedIterator();
		}
		return this.iterator;
	}

	/**
	 * Sets the cached rows to read.
	 *
	 * @param iterator the cached rows
	 */
	public void setIterator(CachedIterator iterator) {
		this.iterator = iterator;
	}

	/**
	 * Does nothing. The rows are already cached.
	 */
	@Override
	public void execute() {
		// the rows are already cached
	}

	/**
	 * Ignores the query. The rows are already cached, so there is no query to run.
	 */
	@Override
	public void setQuery(String query) {
		// the rows are already cached, so there is no query to run
	}

	/**
	 * Returns null, because this wrapper has no query to run.
	 */
	@Override
	public String getQuery() {
		return null;
	}

	/**
	 * Ignores the engine. The rows come from the cache.
	 */
	@Override
	public void setEngine(IDatabaseEngine engine) {
		// the rows come from the cache, not from an engine
	}

	/**
	 * Returns null, because the rows come from the cache and not from an engine.
	 */
	@Override
	public IDatabaseEngine getEngine() {
		return null;
	}

	/**
	 * Checks whether the cache has another row.
	 */
	@Override
	public boolean hasNext() {
		return this.iterator.hasNext();
	}

	/**
	 * Reads the next row from the cache.
	 */
	@Override
	public IHeadersDataRow next() {
		return this.iterator.next();
	}

	/**
	 * Gets the names of the columns from the cache.
	 */
	@Override
	public String[] getHeaders() {
		return this.iterator.getHeaders();
	}

	/**
	 * Gets the types of the columns from the cache.
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.iterator.getColTypes();
	}

	/**
	 * Gets the number of rows that {@link CachedIterator#getInitSize()} reports.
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
	 * Does nothing. The cache keeps its own position.
	 */
	@Override
	public void reset() {
		// the cache keeps its own position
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
