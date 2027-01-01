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

import org.apache.jena.datatypes.DatatypeFormatException;
import org.apache.jena.query.QuerySolution;
import org.apache.jena.query.ResultSet;
import org.apache.jena.rdf.model.Literal;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.ISelectStatement;
import prerna.util.Utility;

/**
 * Reads a SPARQL select query that a Jena engine runs as statements with a
 * value for each variable.
 */
public class JenaSelectWrapper extends AbstractSparqlSelectWrapper {

	private static final Logger classLogger = LogManager.getLogger(JenaSelectWrapper.class);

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
	 * Checks whether the result has another row.
	 */
	@Override
	public boolean hasNext() {
		return this.rs.hasNext();
	}

	/**
	 * Reads the next row. Each variable has a converted value, which is empty text
	 * when the row has none. The raw value is the full text of the node, and is
	 * left out when the row has none.
	 */
	@Override
	public ISelectStatement next() {
		QuerySolution row = this.rs.nextSolution();
		ISelectStatement statement = new SelectStatement();
		for (int i = 0; i < this.numColumns; i++) {
			RDFNode node = row.get(this.rawHeaders[i]);
			statement.setVar(this.headers[i], getRealValue(node));
			if (node != null) {
				statement.setRawVar(this.headers[i], node.toString());
			}
		}
		return statement;
	}

	/**
	 * Converts a value of the result to a number, the text of any other literal,
	 * the last part of a URI, or a new id for a node without one.
	 *
	 * @param node the value, or null when the row has none
	 * @return the converted value, or empty text when the row has none
	 */
	private static Object getRealValue(RDFNode node) {
		if (node == null) {
			return "";
		}
		// a blank node has no URI, so there is no name to take from it
		if (node.isAnon()) {
			return Utility.getNextID();
		}
		// a URI is read as its last part, which is the name of the instance
		if (!node.isLiteral()) {
			return Utility.getInstanceName(node.toString());
		}

		Literal literal = node.asLiteral();
		// The text of a literal can be wrong for its type, such as "soon" for a date.
		// Jena only finds that out here, and the text is then returned as it is.
		try {
			if (literal.getValue() instanceof Number number) {
				return number.doubleValue();
			}
		} catch (DatatypeFormatException e) {
			classLogger.debug("The value {} does not fit its type", literal, e);
		}
		return literal.getLexicalForm();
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
