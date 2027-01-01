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

import java.sql.SQLException;
import java.util.List;

import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;

/**
 * Reads the rows of a query on Impala. Impala returns every column name in
 * lower case, so the name of a function in the query gets its own case back.
 */
public class RawImpalaSelectWrapper extends RawRDBMSSelectWrapper {

	/**
	 * The query whose functions name the columns, or null to keep the names of the
	 * result.
	 */
	private SelectQueryStruct qs;

	/**
	 * Creates a wrapper that keeps the column names as Impala returns them.
	 */
	public RawImpalaSelectWrapper() {

	}

	/**
	 * Creates a wrapper for a structured query.
	 *
	 * @param qs the query, whose functions name the columns
	 */
	public RawImpalaSelectWrapper(SelectQueryStruct qs) {
		this.qs = qs;
	}

	/**
	 * Reads the names and types of the columns, and then gives the function in each
	 * name its own case back: {@code sum(budget)} becomes {@code Sum(budget)} when
	 * the query calls the function {@code Sum}.
	 */
	@Override
	protected void readResultMetadata() throws SQLException {
		super.readResultMetadata();
		// the text of a hard query is written by hand, so it has no selectors to take
		// the names from
		if (this.qs == null || this.qs instanceof HardSelectQueryStruct) {
			return;
		}
		// the columns are in the order of the selectors
		List<IQuerySelector> selectors = this.qs.getSelectors();
		for (int i = 0; i < this.numColumns; i++) {
			if (selectors.get(i) instanceof QueryFunctionSelector functionSelector) {
				String function = functionSelector.getFunction();
				this.rawHeaders[i] = this.rawHeaders[i].replaceFirst(function.toLowerCase(), function);
				this.headers[i] = this.headers[i].replaceFirst(function.toLowerCase(), function);
			}
		}
	}

}
