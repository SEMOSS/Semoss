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

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngineWrapper;

/**
 * Holds what every wrapper keeps: the engine and query it reads, and the
 * columns of the result. It also runs the query and checks that the engine
 * returned the kind of result that the wrapper can read.
 */
public abstract class AbstractWrapper implements IEngineWrapper {

	/** The engine that runs the query. */
	protected transient IDatabaseEngine engine = null;
	/** The query, in the language of the engine. */
	protected transient String query = null;

	/** The names of the columns that a caller sees, in the order of the query. */
	protected String[] headers = null;
	/**
	 * The names of the columns as the database returned them, in the order of the
	 * query.
	 */
	protected String[] rawHeaders = null;
	// TODO: move to pixel data type
	/**
	 * The types of the columns, in the order of the query. A wrapper that finds
	 * them on the first request has null until then.
	 */
	protected SemossDataType[] types = null;
	/** The number of columns in the result. */
	protected int numColumns;

	/**
	 * The number of rows in the result. A wrapper that counts them on the first
	 * request has 0 until then.
	 */
	protected long numRows;

	/**
	 * Keeps the query, which runs when the wrapper does.
	 */
	@Override
	public void setQuery(String query) {
		this.query = query;
	}

	/**
	 * Gets the query that this wrapper was given.
	 */
	@Override
	public String getQuery() {
		return this.query;
	}

	/**
	 * Keeps the engine, which every query of this wrapper runs on.
	 */
	@Override
	public void setEngine(IDatabaseEngine engine) {
		this.engine = engine;
	}

	/**
	 * Gets the engine that this wrapper was given.
	 */
	@Override
	public IDatabaseEngine getEngine() {
		return this.engine;
	}

	/**
	 * Runs the query of this wrapper on its engine.
	 *
	 * @param <T>        the type of the result
	 * @param resultType the type of the result that the wrapper reads
	 * @return the result, never null
	 * @throws Exception if the query cannot run or returns another type of result
	 */
	protected <T> T runQuery(Class<T> resultType) throws Exception {
		return runQuery(this.query, resultType);
	}

	/**
	 * Runs a query on the engine of this wrapper. The query can be another one than
	 * the wrapper's own, such as the query that counts its rows.
	 *
	 * @param <T>        the type of the result
	 * @param query      the query, in the language of the engine
	 * @param resultType the type of the result that the wrapper reads
	 * @return the result, never null
	 * @throws Exception if the query cannot run or returns another type of result
	 */
	protected <T> T runQuery(String query, Class<T> resultType) throws Exception {
		Object result = this.engine.execQuery(query);
		// some engines log a query that fails and return null, so null is a failure
		// here and not an empty result
		if (result == null) {
			throw new IllegalArgumentException("Engine " + this.engine.getEngineId()
					+ " returned no result for the query. The engine logs the reason when a query fails");
		}
		// the wrong type means that the query is of another kind than the wrapper, such
		// as a select query for a wrapper that reads a construct query
		if (!resultType.isInstance(result)) {
			throw new IllegalArgumentException("The query returns a " + result.getClass().getSimpleName() + ", but "
					+ getClass().getSimpleName() + " reads a " + resultType.getSimpleName());
		}
		return resultType.cast(result);
	}

}
