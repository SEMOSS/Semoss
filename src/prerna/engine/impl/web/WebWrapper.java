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
package prerna.engine.impl.web;

import java.util.List;
import java.util.Map;

import prerna.engine.impl.json.JsonWrapper;

/**
 * Reads the rows of a table that the web engine finds on a page.
 */
public class WebWrapper extends JsonWrapper {

	/** The rows, each an array of texts with one for each column. */
	private List<?> rows = null;

	/**
	 * Keeps the rows of the result and counts them.
	 */
	@Override
	protected void readData(Map<?, ?> result) {
		this.rows = (List<?>) result.get("ROWS");
		this.numRows = this.rows.size();
	}

	/**
	 * Returns the texts of a row as the engine read them.
	 */
	@Override
	protected Object[] readRow(int row) {
		return (Object[]) this.rows.get(row);
	}

}
