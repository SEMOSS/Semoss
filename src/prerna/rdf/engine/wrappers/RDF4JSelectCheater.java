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

import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;

/**
 * Reads a SPARQL select query that an RDF4J engine runs as if it was a
 * construct query.
 */
public class RDF4JSelectCheater extends AbstractSelectCheater {

	/** The rows that are left to read. */
	private transient TupleQueryResult tqr = null;

	/**
	 * Runs the select query and reads the names of its variables.
	 */
	@Override
	public void execute() throws Exception {
		this.tqr = runQuery(TupleQueryResult.class);
		setVariables(this.tqr.getBindingNames());
	}

	/**
	 * Reads the next row, and closes the result after the last one. The values are
	 * RDF4J values.
	 */
	@Override
	protected Object[] readRow() {
		if (!this.tqr.hasNext()) {
			this.tqr.close();
			return null;
		}
		BindingSet bindings = this.tqr.next();
		Object[] row = new Object[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			row[i] = bindings.getValue(this.rawHeaders[i]);
		}
		return row;
	}

	/**
	 * Closes the result. A wrapper that never ran has nothing to close.
	 */
	@Override
	public void close() throws IOException {
		if (this.tqr != null) {
			this.tqr.close();
		}
	}

}
