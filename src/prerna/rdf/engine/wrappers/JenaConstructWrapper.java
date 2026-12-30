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

import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.Statement;
import org.apache.jena.rdf.model.StmtIterator;

import prerna.engine.api.IConstructStatement;
import prerna.engine.api.IConstructWrapper;
import prerna.util.Utility;

/**
 * Reads the statements of a SPARQL construct query that a Jena engine runs. A
 * node without a URI gets a new id.
 */
public class JenaConstructWrapper extends AbstractWrapper implements IConstructWrapper {

	/** The statements that are left to read. */
	private transient StmtIterator si = null;

	/**
	 * Runs the construct query. Jena returns a graph in memory, and its statements
	 * are read one by one.
	 */
	@Override
	public void execute() throws Exception {
		this.si = runQuery(Model.class).listStatements();
	}

	/**
	 * Checks whether the graph has another statement.
	 */
	@Override
	public boolean hasNext() {
		return this.si.hasNext();
	}

	/**
	 * Reads the next statement. The object is the Jena node itself, so a caller can
	 * see whether it is a URI or a value. A blank node has no URI, so it gets a new
	 * id each time it is read.
	 */
	@Override
	public IConstructStatement next() {
		Statement triple = this.si.next();
		Resource subject = triple.getSubject();
		RDFNode object = triple.getObject();

		IConstructStatement statement = new ConstructStatement();
		statement.setSubject(subject.isAnon() ? Utility.getNextID() : subject.toString());
		statement.setPredicate(triple.getPredicate().toString());
		statement.setObject(object.isAnon() ? Utility.getNextID() : object);
		return statement;
	}

	/**
	 * Closes the iterator over the statements. A wrapper that never ran has nothing
	 * to close.
	 */
	@Override
	public void close() throws IOException {
		if (this.si != null) {
			this.si.close();
		}
	}

}
