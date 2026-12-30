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

/**
 * Reads a SPARQL select query that a Jena engine runs as if it was a construct
 * query.
 */
public class JenaSelectCheater extends AbstractSelectCheater {

	/** The rows that are left to read. */
	private transient ResultSet rs = null;

	/**
	 * Runs the select query and reads the names of its variables.
	 */
	@Override
	public void execute() throws Exception {
		this.rs = runQuery(ResultSet.class);
		setVariables(this.rs.getResultVars());
	}

	/**
	 * Reads the next row. Its values are Jena nodes.
	 */
	@Override
	protected Object[] readRow() {
		if (!this.rs.hasNext()) {
			return null;
		}
		QuerySolution solution = this.rs.nextSolution();
		Object[] row = new Object[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			row[i] = solution.get(this.rawHeaders[i]);
		}
		return row;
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
