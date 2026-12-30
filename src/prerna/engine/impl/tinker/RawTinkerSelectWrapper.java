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
package prerna.engine.impl.tinker;

import java.io.IOException;

import prerna.algorithm.api.SemossDataType;
import prerna.ds.RawGemlinSelectWrapper;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.interpreters.GremlinInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.evaluator.QueryStructExpressionIterator;
import prerna.rdf.engine.wrappers.AbstractWrapper;

/**
 * Reads a query structure from a graph engine. A Gremlin traversal finds the
 * rows, and any math in the query structure is applied to them in Java.
 */
public class RawTinkerSelectWrapper extends AbstractWrapper implements IRawSelectWrapper {

	private final SelectQueryStruct qs;
	private QueryStructExpressionIterator rows = null;

	/**
	 * Creates a wrapper that reads a query structure from the engine set on it.
	 *
	 * @param qs the query structure to read
	 */
	public RawTinkerSelectWrapper(SelectQueryStruct qs) {
		this.qs = qs;
	}

	/**
	 * Composes the traversal of the graph and applies the math of the query to its
	 * rows. Math needs all the rows, so they are read here. Without math, the rows
	 * are read one at a time later.
	 */
	@Override
	public void execute() throws Exception {
		GremlinInterpreter interpreter = (GremlinInterpreter) this.engine.getQueryInterpreter();
		interpreter.setQueryStruct(this.qs);
		RawGemlinSelectWrapper traversal = new RawGemlinSelectWrapper(interpreter, this.qs);
		traversal.execute();
		// the text of the traversal is known only once it is composed
		this.query = interpreter.getQueryString();
		this.rows = new QueryStructExpressionIterator(traversal, this.qs);
		this.rows.execute();
	}

	/**
	 * Checks whether another row is left.
	 */
	@Override
	public boolean hasNext() {
		return this.rows.hasNext();
	}

	/**
	 * Reads the next row.
	 */
	@Override
	public IHeadersDataRow next() {
		return this.rows.next();
	}

	/**
	 * Gets the names of the columns. They are known once {@link #execute()} has
	 * run.
	 */
	@Override
	public String[] getHeaders() {
		return this.rows.getHeaders();
	}

	/**
	 * Gets the types of the columns. They are known once {@link #execute()} has
	 * run.
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.rows.getTypes();
	}

	/**
	 * Counts the rows of the result. The query runs first when it has not run yet.
	 */
	@Override
	public long getNumRows() throws Exception {
		// a deferred read runs on the first request for its number of rows
		if (this.rows == null) {
			execute();
		}
		return this.rows.getNumRows();
	}

	/**
	 * Multiplies the number of rows by the number of columns.
	 */
	@Override
	public long getNumRecords() throws Exception {
		return getNumRows() * getHeaders().length;
	}

	/**
	 * Runs the traversal again and applies the math to its rows again.
	 */
	@Override
	public void reset() throws Exception {
		this.rows.reset();
	}

	/**
	 * Closes the traversal. Does nothing when the query has not run.
	 */
	@Override
	public void close() throws IOException {
		if (this.rows != null) {
			this.rows.close();
		}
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
