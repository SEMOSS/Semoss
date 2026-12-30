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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.datatypes.XMLDatatypeUtil;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;

import prerna.engine.api.ISelectStatement;
import prerna.util.Utility;

/**
 * Reads a SPARQL select query that an RDF4J engine runs as statements with a
 * value for each variable.
 */
public class RDF4JSelectWrapper extends AbstractSparqlSelectWrapper {

	private static final Logger classLogger = LogManager.getLogger(RDF4JSelectWrapper.class);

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
	 * Checks whether there is another row, and closes the result after the last
	 * one.
	 */
	@Override
	public boolean hasNext() {
		if (this.tqr.hasNext()) {
			return true;
		}
		this.tqr.close();
		return false;
	}

	/**
	 * Reads the next row. Each variable has a converted value, which is empty text
	 * when the row has none. The raw value is the RDF4J value itself, and is left
	 * out when the row has none.
	 */
	@Override
	public ISelectStatement next() {
		BindingSet row = this.tqr.next();
		ISelectStatement statement = new SelectStatement();
		for (int i = 0; i < this.numColumns; i++) {
			Value value = row.getValue(this.rawHeaders[i]);
			statement.setVar(this.headers[i], getRealValue(value));
			if (value != null) {
				statement.setRawVar(this.headers[i], value);
			}
		}
		return statement;
	}

	/**
	 * Converts a value of the result to a number, the text of any other literal, or
	 * the last part of a URI.
	 *
	 * @param value the value, or null when the row has none
	 * @return the converted value, or empty text when the row has none
	 */
	private static Object getRealValue(Value value) {
		if (value == null) {
			return "";
		}
		// a URI is read as its last part, which is the name of the instance
		if (!(value instanceof Literal literal)) {
			return Utility.getInstanceName(value.toString());
		}
		// The type of a literal is only a label, so its text may not be a number. It is
		// then returned as text.
		if (XMLDatatypeUtil.isNumericDatatype(literal.getDatatype())) {
			try {
				return literal.doubleValue();
			} catch (NumberFormatException e) {
				classLogger.debug("The value {} is not a number", literal, e);
			}
		}
		return literal.getLabel();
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
