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
package prerna.engine.api;

import java.util.Iterator;

import prerna.algorithm.api.SemossDataType;

/**
 * Reads the rows that a query returns, each with a value for every column. A
 * row has clean values, which a frame can hold, and raw values, which are the
 * ones that the database returned. For example, the raw value of an RDF node is
 * its full URI, and its clean value is the last part of that URI.
 */
public interface IRawSelectWrapper extends IEngineWrapper, Iterator<IHeadersDataRow> {

	/**
	 * Gets the names of the columns. They can be read after the query runs.
	 *
	 * @return the names, in the order of the query
	 */
	String[] getHeaders();

	/**
	 * Gets the types of the columns. They can be read after the query runs.
	 *
	 * @return the types, in the order of the query
	 */
	SemossDataType[] getTypes();

	/**
	 * Counts the rows that the query returns.
	 *
	 * @return the number of rows
	 * @throws Exception if the rows cannot be counted
	 */
	long getNumRows() throws Exception;

	/**
	 * Counts the values that the query returns.
	 *
	 * @return the number of rows times the number of columns
	 * @throws Exception if the rows cannot be counted
	 */
	long getNumRecords() throws Exception;

	/**
	 * Goes back to the first row. A wrapper that does not keep its rows runs the
	 * query again.
	 *
	 * @throws Exception if the query cannot run again
	 */
	void reset() throws Exception;

	/**
	 * Checks whether the whole result can be read as text with {@link #flush()}. A
	 * caller that gets false reads the rows one by one.
	 *
	 * @return true if it can
	 */
	boolean flushable();

	/**
	 * Reads the whole result as text. Call this only when {@link #flushable()}
	 * returns true.
	 *
	 * @return the rows as a JSON array, or null when the wrapper cannot give them
	 *         as text
	 */
	String flush();

}
