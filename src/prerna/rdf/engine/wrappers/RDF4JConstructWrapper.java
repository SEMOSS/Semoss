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

import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.query.GraphQueryResult;

import prerna.engine.api.IConstructStatement;
import prerna.engine.api.IConstructWrapper;

/**
 * Reads the statements of a SPARQL construct query that an RDF4J engine runs.
 */
public class RDF4JConstructWrapper extends AbstractWrapper implements IConstructWrapper {

	/** The statements that are left to read. */
	private transient GraphQueryResult gqr = null;

	/**
	 * Runs the construct query. The statements are read from the database as the
	 * caller asks for them.
	 */
	@Override
	public void execute() throws Exception {
		this.gqr = runQuery(GraphQueryResult.class);
	}

	/**
	 * Checks whether there is another statement, and closes the result after the
	 * last one.
	 */
	@Override
	public boolean hasNext() {
		if (this.gqr.hasNext()) {
			return true;
		}
		this.gqr.close();
		return false;
	}

	/**
	 * Reads the next statement. The object is the RDF4J value itself, so a caller
	 * can see whether it is a URI or a value.
	 */
	@Override
	public IConstructStatement next() {
		Statement triple = this.gqr.next();
		IConstructStatement statement = new ConstructStatement();
		statement.setSubject(triple.getSubject().toString());
		statement.setPredicate(triple.getPredicate().toString());
		statement.setObject(triple.getObject());
		return statement;
	}

	/**
	 * Closes the result. A wrapper that never ran has nothing to close.
	 */
	@Override
	public void close() throws IOException {
		if (this.gqr != null) {
			this.gqr.close();
		}
	}

}
