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

import java.util.List;

import prerna.engine.api.ISelectWrapper;

/**
 * Reads a SPARQL select query as statements with a value for each variable. A
 * subclass runs the query and reads the values of its own RDF library.
 */
public abstract class AbstractSparqlSelectWrapper extends AbstractWrapper implements ISelectWrapper {

	/**
	 * Sets the names of the values from the variables that the query returns. The
	 * query builder names a property table__property, and anything after those two
	 * parts is left out of the display name.
	 *
	 * @param variables the names of the variables, in the order of the query
	 */
	protected void setVariables(List<String> variables) {
		this.numColumns = variables.size();
		this.rawHeaders = variables.toArray(new String[0]);
		this.headers = new String[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			// Title__Budget__1 is shown as Title__Budget, and a name with fewer parts stays
			// as it is
			String[] parts = this.rawHeaders[i].split("__");
			this.headers[i] = parts.length > 2 ? parts[0] + "__" + parts[1] : this.rawHeaders[i];
		}
	}

	/**
	 * Gets the same names as {@link #getDisplayVariables()}.
	 */
	@Override
	public String[] getVariables() {
		return getDisplayVariables();
	}

	/**
	 * Gets the names that the values of a statement are stored under.
	 */
	@Override
	public String[] getDisplayVariables() {
		return this.headers;
	}

	/**
	 * Gets the names of the variables as they are in the query.
	 */
	@Override
	public String[] getPhysicalVariables() {
		return this.rawHeaders;
	}

}
