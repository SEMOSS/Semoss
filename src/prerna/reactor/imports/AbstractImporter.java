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

import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.io.IOUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.Insight;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.sablecc2.om.Join;
import prerna.util.ArrayUtilityMethods;

/**
 * Holds what the importers of the different types of frames share: the insight,
 * closing the rows, and the handling of column names when rows are joined with
 * a frame. In a join, the left table is the frame and the right table has the
 * new rows.
 */
public abstract class AbstractImporter implements IImporter {

	private static final Logger classLogger = LogManager.getLogger(AbstractImporter.class);

	protected Insight in = null;

	@Override
	public void setInsight(Insight in) {
		this.in = in;
	}

	/**
	 * Closes the rows of an import. An import that fails, or that refuses the rows,
	 * stops before the last row, so they can still be open.
	 *
	 * @param rows  the rows
	 * @param frame the frame that the rows are for
	 */
	protected static void closeSource(Iterator<IHeadersDataRow> rows, ITableDataFrame frame) {
		if (rows instanceof Closeable source) {
			IOUtils.closeQuietly(source,
					e -> classLogger.error("Failed to close the source of frame {}", frame.getName(), e));
		}
	}

	/**
	 * Finds a name in a set without looking at upper and lower case.
	 *
	 * @param v         the name to find
	 * @param set       the names to search
	 * @param ignoreSet the names of the set to skip
	 * @return the name as the set has it, or null when it is not there
	 */
	protected static String setIgnoreCaseMatch(String v, Set<String> set, Set<String> ignoreSet) {
		for (String s : set) {
			if (ignoreSet.contains(s)) {
				continue;
			}
			if (s.equalsIgnoreCase(v)) {
				return s;
			}
		}
		return null;
	}

	/**
	 * Names the frame column of each join by its alias, which is its name in the
	 * rows that the frame returns.
	 *
	 * @param joins the joins, which have the unique name of the column
	 * @param meta  the metadata of the frame
	 * @return the joins with the alias. A column that the metadata has no alias for
	 *         keeps its name.
	 */
	protected static List<Join> getJoinsByAlias(List<Join> joins, OwlTemporalEngineMeta meta) {
		List<Join> aliasJoins = new ArrayList<>();
		for (Join join : joins) {
			String alias = meta.getAliasFromUniqueName(join.getLColumn());
			aliasJoins.add(alias == null ? join
					: new Join(alias, join.getJoinType(), join.getRColumn(), join.getComparator(),
							join.getJoinRelName()));
		}
		return aliasJoins;
	}

	/**
	 * Gets the columns of the new rows that the joins use.
	 *
	 * @param joins the joins
	 * @return the names of the columns, without the name of their table
	 */
	protected static Set<String> getRightJoinColumns(List<Join> joins) {
		Set<String> rightTableJoinCols = new HashSet<String>();
		int numJoins = joins.size();
		for (int jIdx = 0; jIdx < numJoins; jIdx++) {
			Join j = joins.get(jIdx);
			String rightTableJoinCol = j.getRColumn();
			if (rightTableJoinCol.contains("__")) {
				rightTableJoinCol = rightTableJoinCol.split("__")[1];
			}
			rightTableJoinCols.add(rightTableJoinCol);
		}
		return rightTableJoinCols;
	}

	/**
	 * Adds the new columns to the metadata of a frame after a join. A column that
	 * got another name in the join also gets that name in the query structure.
	 *
	 * @param dataframe       the frame that has the joined rows
	 * @param qs              the query structure of the new rows
	 * @param it              the iterator of the new rows, which only gives the
	 *                        names and types of the columns here and can be closed
	 * @param joins           the joins
	 * @param rightTableAlias the name in the frame for each new column that was
	 *                        renamed, by its name in the query structure
	 */
	protected static void updateMetaWithAlias(ITableDataFrame dataframe, SelectQueryStruct qs,
			Iterator<IHeadersDataRow> it, List<Join> joins, Map<String, String> rightTableAlias) {
		for (String rightCol : rightTableAlias.keySet()) {
			List<IQuerySelector> selectors = qs.getSelectors();
			int numSelectors = selectors.size();
			for (int i = 0; i < numSelectors; i++) {
				IQuerySelector selector = selectors.get(i);
				String alias = selector.getAlias();
				if (alias.equals(rightCol)) {
					selector.setAlias(rightTableAlias.get(rightCol));
				}
			}
		}
		ImportUtility.parseQueryStructToFlatTableWithJoin(dataframe, qs, dataframe.getName(), it, joins);
		dataframe.syncHeaders();
	}

	/**
	 * Checks whether a frame has all of the new columns already. The new rows can
	 * then update the rows of the frame instead of adding columns to them. A column
	 * that the frame does not have only counts when every join is on that column,
	 * because the two columns of a join can have different names.
	 *
	 * @param startHeaders the columns of the frame
	 * @param newHeaders   the columns of the new rows
	 * @param joins        the joins
	 * @return true if no column has to be added
	 */
	protected static boolean allHeadersAccounted(String[] startHeaders, String[] newHeaders, List<Join> joins) {
		int newHeadersSize = newHeaders.length;
		for (int i = 0; i < newHeadersSize; i++) {
			if (!ArrayUtilityMethods.arrayContainsValue(startHeaders, newHeaders[i])) {
				for (Join join : joins) {
					if (!newHeaders[i].equalsIgnoreCase(join.getRColumn())) {
						return false;
					}
				}
			}
		}
		return true;
	}

}
