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
package prerna.query.querystruct.evaluator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersDataRow;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.AbstractWrapper;

/**
 * Runs the functions of a query, such as a sum or an average, over the rows of
 * another wrapper.
 * <p>
 * A Gremlin traversal returns the plain rows, so the functions and the group by
 * are calculated here. A query without functions returns the rows as they are.
 */
public class QueryStructExpressionIterator extends AbstractWrapper implements IRawSelectWrapper {

	/** The calculated rows, or null when the query has no functions. */
	private List<IHeadersDataRow> processedData;
	private int processedDataSize;
	/** The position of the next calculated row. */
	private int processedDataPosition;

	/** The wrapper that reads the plain rows. */
	private IRawSelectWrapper subIt;
	private SelectQueryStruct qs;

	/**
	 * Creates the iterator over the rows of another wrapper.
	 *
	 * @param subIt the wrapper that reads the plain rows
	 * @param qs    the query with the functions to calculate
	 */
	public QueryStructExpressionIterator(IRawSelectWrapper subIt, SelectQueryStruct qs) {
		this.subIt = subIt;
		this.qs = qs;
	}

	/**
	 * Calculates the functions of the query over all the rows of the other wrapper,
	 * which must have run already. Without functions nothing is read here, and the
	 * rows come from the other wrapper one at a time.
	 */
	@Override
	public void execute() {
		// first, see that there is math that is needed
		List<IQuerySelector> selectors = this.qs.getSelectors();
		int numSelectors = selectors.size();

		List<String> uniqueSelectorNames = new ArrayList<>(numSelectors);
		List<Integer> mathIndex = new ArrayList<>(numSelectors);
		List<String> mathOperation = new ArrayList<>(numSelectors);
		List<Integer> groupByIndex = new ArrayList<>(numSelectors);
		String[] headers = new String[numSelectors];

		// note the position and the function of each column to calculate, and the name
		// of every column
		for (int i = 0; i < numSelectors; i++) {
			IQuerySelector selector = selectors.get(i);
			if (selector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.FUNCTION) {
				QueryFunctionSelector mSelector = (QueryFunctionSelector) selector;
				mathIndex.add(i);
				mathOperation.add(mSelector.getFunction());
			}
			uniqueSelectorNames.add(selector.getQueryStructName());
			headers[i] = selector.getAlias();
		}

		List<IQuerySelector> groups = this.qs.getGroupBy();
		int numGroups = groups.size();
		// find where each group by column is among the selectors
		for (int i = 0; i < numGroups; i++) {
			IQuerySelector gSelector = groups.get(i);
			groupByIndex.add(uniqueSelectorNames.indexOf(gSelector.getQueryStructName()));
		}

		if (!mathIndex.isEmpty()) {
			// we need to process through this iterator to get our results
			calculateProcessedData(headers, uniqueSelectorNames, mathIndex, mathOperation, groupByIndex);
			this.rawHeaders = headers;
			this.headers = headers;
			this.numColumns = headers.length;
			this.types = new SemossDataType[this.numColumns];
			SemossDataType[] origTypes = this.subIt.getTypes();
			for (int i = 0; i < this.numColumns; i++) {
				if (groupByIndex.contains(i)) {
					this.types[i] = SemossDataType.DOUBLE;
				} else {
					this.types[i] = origTypes[i];
				}
			}
		}
	}

	/**
	 * Reads all the rows of the other wrapper, puts them into groups, and
	 * calculates every function for each group. A group becomes one row of the
	 * result, with its group by values as text. The rows are in the order in which
	 * their groups were first read.
	 *
	 * @param retHeaders          the names of the columns in the result
	 * @param uniqueSelectorNames the names of the columns in the query
	 * @param mathIndex           the positions of the columns to calculate
	 * @param mathOperation       the function of each of these columns, in the same
	 *                            order
	 * @param groupByIndex        the positions of the group by columns
	 */
	private void calculateProcessedData(String[] retHeaders, List<String> uniqueSelectorNames, List<Integer> mathIndex,
			List<String> mathOperation, List<Integer> groupByIndex) {
		this.processedData = new ArrayList<>();
		int numSelectors = uniqueSelectorNames.size();
		int numMathIndex = mathIndex.size();
		int numGroups = groupByIndex.size();

		// the key is the text of the group by values, and each group has one
		// calculation for every function
		Map<String, List<IQueryStructExpression>> store = new LinkedHashMap<>();
		while (subIt.hasNext()) {
			Object[] dataRow = subIt.next().getValues();
			String gStr = groupByStr(dataRow, numGroups, groupByIndex);

			List<IQueryStructExpression> valuesStore = null;
			if (store.containsKey(gStr)) {
				valuesStore = store.get(gStr);
			} else {
				valuesStore = new ArrayList<>();
				for (int i = 0; i < numMathIndex; i++) {
					valuesStore.add(IQueryStructExpression.getExpression(mathOperation.get(i)));
				}
				store.put(gStr, valuesStore);
			}

			for (int counter = 0; counter < numMathIndex; counter++) {
				Integer mathColIdx = mathIndex.get(counter);
				valuesStore.get(counter).processData(dataRow[mathColIdx]);
			}
		}

		// turn each group into a row that has its columns in the order of the query
		for (String groupByStr : store.keySet()) {
			// add the group by indices
			Object[] row = new Object[numSelectors];
			if (numGroups == 1) {
				row[groupByIndex.get(0)] = groupByStr;
			} else {
				// the key has +++ between the group by values, so splitting it there gives them
				// back. The + is escaped because split reads a regular expression
				String[] split = groupByStr.split("\\+\\+\\+");
				for (int i = 0; i < numGroups; i++) {
					row[groupByIndex.get(i)] = split[i];
				}
			}

			List<IQueryStructExpression> calculations = store.get(groupByStr);
			// add the columns which had derivations
			for (int i = 0; i < numMathIndex; i++) {
				row[mathIndex.get(i)] = calculations.get(i).getOutput();
			}

			// add to processed data
			this.processedData.add(new HeadersDataRow(retHeaders, row));
		}
		this.processedDataSize = this.processedData.size();
	}

	/**
	 * Joins the group by values of a row into one text, with +++ between them. Rows
	 * with the same text belong to the same group.
	 *
	 * @param dataRow      the values of the row
	 * @param numGroups    the number of group by columns
	 * @param groupByIndex the positions of the group by columns in the row
	 * @return the text, which is empty when there is no group by
	 */
	private String groupByStr(Object[] dataRow, int numGroups, List<Integer> groupByIndex) {
		StringBuilder gStr = new StringBuilder();
		for (int i = 0; i < numGroups; i++) {
			int index = groupByIndex.get(i);
			if (i == 0) {
				gStr.append(dataRow[index]);
			} else {
				gStr.append("+++").append(dataRow[index]);

			}
		}
		return gStr.toString();
	}

	/**
	 * Checks whether another calculated row is left. When nothing was calculated,
	 * this asks the other wrapper.
	 */
	@Override
	public boolean hasNext() {
		if (processedData == null) {
			return this.subIt.hasNext();
		} else {
			if (processedDataPosition + 1 > processedDataSize) {
				return false;
			}
			return true;
		}
	}

	/**
	 * Reads the next calculated row. When nothing was calculated, this reads the
	 * next row of the other wrapper.
	 */
	@Override
	public IHeadersDataRow next() {
		if (processedData == null) {
			return this.subIt.next();
		} else {
			IHeadersDataRow nextRow = processedData.get(processedDataPosition);
			processedDataPosition++;
			return nextRow;
		}
	}

	/**
	 * Counts the calculated rows. When nothing was calculated, this counts the rows
	 * of the other wrapper.
	 */
	@Override
	public long getNumRows() throws Exception {
		if (this.numRows == 0) {
			if (processedData == null) {
				this.numRows = this.subIt.getNumRows();
			} else {
				this.numRows = processedDataSize;
			}
		}
		return this.numRows;
	}

	/**
	 * Multiplies the number of rows by the number of columns.
	 */
	@Override
	public long getNumRecords() throws Exception {
		return getNumRows() * getHeaders().length;
	}

	/**
	 * Closes the other wrapper.
	 */
	@Override
	public void close() throws IOException {
		this.subIt.close();
	}

	/**
	 * Starts the other wrapper again and calculates the functions over its rows
	 * again.
	 */
	@Override
	public void reset() throws Exception {
		close();
		this.subIt.reset();
		execute();
	}

	/**
	 * Gets the names of the calculated columns. When nothing was calculated, these
	 * are the names of the other wrapper.
	 */
	@Override
	public String[] getHeaders() {
		if (this.headers == null) {
			return this.subIt.getHeaders();
		}
		return this.headers;
	}

	/**
	 * Gets the types of the calculated columns. When nothing was calculated, these
	 * are the types of the other wrapper.
	 */
	@Override
	public SemossDataType[] getTypes() {
		if (this.types == null) {
			return this.subIt.getTypes();
		}
		return this.types;
	}

	/**
	 * Ignores the query. The rows come from the other wrapper, which has its own
	 * query.
	 */
	@Override
	public void setQuery(String query) {
	}

	/**
	 * Returns false. The rows are read one at a time.
	 */
	@Override
	public boolean flushable() {
		return false;
	}

	/**
	 * Returns null, because this wrapper cannot give its rows as one text.
	 */
	@Override
	public String flush() {
		return null;
	}

}
