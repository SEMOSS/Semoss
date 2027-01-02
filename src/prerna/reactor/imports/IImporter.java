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
package prerna.reactor.imports;

import java.util.List;

import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.nativeframe.NativeFrame;
import prerna.om.Insight;
import prerna.sablecc2.om.Join;

/**
 * Loads rows into a frame. Each type of frame has its own importer, and
 * {@link ImportFactory} picks the one for a frame.
 *
 * <p>
 * An importer is created with the frame, the query structure that describes the
 * columns, and the iterator that gives the rows. Without an iterator, the
 * importer runs the query structure to get the rows. The rows are read once and
 * their iterator is closed afterwards, so each import needs an importer of its
 * own.
 *
 * <p>
 * A {@link NativeFrame} holds a query instead of rows. Its importer adds the
 * query structure to that query, and neither reads nor closes the iterator.
 */
public interface IImporter {

	/**
	 * Adds the rows to the frame. The names and types of the columns come from the
	 * query structure.
	 *
	 * @throws Exception if the rows cannot be loaded
	 */
	void insertData() throws Exception;

	/**
	 * Adds the rows to the frame, with metadata that describes the columns already.
	 * A copy of a frame uses this to keep the metadata of the frame it is made
	 * from.
	 *
	 * @param metaData the columns of the frame with their types and relationships,
	 *                 which replaces the metadata that the frame has
	 * @throws Exception if the rows cannot be loaded
	 */
	void insertData(OwlTemporalEngineMeta metaData) throws Exception;

	/**
	 * Joins the rows with the rows that the frame has already.
	 *
	 * @param joins the columns to join on, with the type of each join
	 * @return the frame with the joined rows. This is the same frame, except when a
	 *         native frame is merged with data from outside its database. The
	 *         joined rows are then in a new R frame.
	 * @throws Exception if the rows cannot be loaded or joined
	 */
	ITableDataFrame mergeData(List<Join> joins) throws Exception;

	/**
	 * Sets the insight that the frame belongs to. The importer of a native frame
	 * needs it to create an R frame in {@link #mergeData(List)}.
	 *
	 * @param in the insight
	 */
	void setInsight(Insight in);

}
