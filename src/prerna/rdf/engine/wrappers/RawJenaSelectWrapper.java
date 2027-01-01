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

import org.apache.jena.query.QuerySolution;
import org.apache.jena.query.ResultSet;
import org.apache.jena.rdf.model.RDFNode;

import prerna.engine.api.IHeadersDataRow;
import prerna.om.HeadersDataRow;
import prerna.util.Utility;

/**
 * Reads the rows of a SPARQL select query that a Jena engine runs.
 */
public class RawJenaSelectWrapper extends AbstractRawSparqlSelectWrapper {

	/** The rows that are left to read. */
	protected ResultSet rs = null;

	/**
	 * Runs the select query and reads the names of its variables.
	 */
	@Override
	public void execute() throws Exception {
		this.rs = runQuery(ResultSet.class);
		setVariables(this.rs.getResultVars());
	}

	/**
	 * Checks whether the result has another row.
	 */
	@Override
	public boolean hasNext() {
		return this.rs.hasNext();
	}

	/**
	 * Reads the next row. The raw value is the full text of the node, and the clean
	 * value is its value or its name. Both are null when the row has no value for
	 * the variable.
	 */
	@Override
	public IHeadersDataRow next() {
		QuerySolution row = this.rs.next();
		Object[] cleanRow = new Object[this.numColumns];
		Object[] rawRow = new Object[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			RDFNode node = row.get(this.rawHeaders[i]);
			if (node != null) {
				rawRow[i] = node.toString();
				cleanRow[i] = getRealValue(node);
			}
		}
		return new HeadersDataRow(this.headers, cleanRow, rawRow);
	}

	/**
	 * Converts a node to the value that a frame holds.
	 *
	 * @param node the node, never null
	 * @return the value of a literal as a Java object, or the last part of a URI
	 */
	private static Object getRealValue(RDFNode node) {
		if (node.isLiteral()) {
			return node.asLiteral().getValue();
		}
		return Utility.getInstanceName(node.toString());
	}

	/**
	 * Runs the count query and reads the number from its only row.
	 */
	@Override
	protected long runCountQuery(String countQuery) throws Exception {
		return readCount(runQuery(countQuery, ResultSet.class));
	}

	/**
	 * Reads the number of rows from the result of a count query.
	 *
	 * @param result the result
	 * @return the number of rows
	 */
	protected static long readCount(ResultSet result) {
		return result.next().getLiteral(COUNT_VARIABLE).getLong();
	}

	/**
	 * Does nothing, because the engine keeps the data in memory and the result
	 * holds no connection.
	 */
	@Override
	public void close() throws IOException {
		// nothing to close
	}

}
