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

import java.util.Map;

import org.apache.jena.query.Dataset;
import org.apache.jena.query.ResultSet;

import prerna.engine.impl.rdf.RDFJenaTDBEngine;

/**
 * Reads the rows of a SPARQL select query that a Jena TDB engine runs. The rows
 * are read inside a transaction, which ends after the last row or when the
 * wrapper closes.
 */
public class RawJenaTDBSelectWrapper extends RawJenaSelectWrapper {

	/**
	 * The dataset whose transaction this wrapper started and has to end, or null
	 * when it has none to end.
	 */
	private Dataset dataset = null;

	/**
	 * Runs the select query and keeps the transaction that it started, so it can be
	 * ended later.
	 */
	@Override
	public void execute() throws Exception {
		Map<?, ?> result = runQuery(Map.class);
		this.dataset = getStartedTransaction(result);
		this.rs = (ResultSet) result.get(RDFJenaTDBEngine.QUERY_RETURN);
		setVariables(this.rs.getResultVars());
	}

	/**
	 * Checks whether there is another row, and ends the transaction after the last
	 * one.
	 */
	@Override
	public boolean hasNext() {
		// a closed wrapper has no rows, and its transaction is over, so the result
		// cannot be asked
		if (this.rs == null) {
			return false;
		}
		if (super.hasNext()) {
			return true;
		}
		close();
		return false;
	}

	/**
	 * Runs the count query. It ends the transaction of the count, but not the one
	 * that the rows of this wrapper are read in.
	 */
	@Override
	protected long runCountQuery(String countQuery) throws Exception {
		Map<?, ?> result = runQuery(countQuery, Map.class);
		Dataset started = getStartedTransaction(result);
		try {
			return readCount((ResultSet) result.get(RDFJenaTDBEngine.QUERY_RETURN));
		} finally {
			if (started != null) {
				started.end();
			}
		}
	}

	/**
	 * Finds the dataset whose transaction the query started.
	 *
	 * @param result what the engine returned for the query
	 * @return the dataset, or null when the query joined a transaction that was
	 *         already open
	 */
	private static Dataset getStartedTransaction(Map<?, ?> result) {
		return (Dataset) result.get(RDFJenaTDBEngine.DATASET_OBJECT);
	}

	/**
	 * Drops the rows and ends the transaction that this wrapper started. Closing a
	 * closed wrapper does nothing.
	 */
	@Override
	public void close() {
		this.rs = null;
		if (this.dataset != null) {
			this.dataset.end();
			this.dataset = null;
		}
	}

}
