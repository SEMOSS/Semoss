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
package prerna.ds;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.structure.Vertex;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersDataRow;
import prerna.query.interpreters.GremlinInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.AbstractWrapper;

/**
 * Reads the rows of a structured query from a graph. The interpreter turns the
 * query into a traversal, and each step of the traversal is a row.
 */
public class RawGemlinSelectWrapper extends AbstractWrapper implements IRawSelectWrapper {

	private final GremlinInterpreter interp;
	private final SelectQueryStruct qs;
	private final Map<String, String> nameMap;
	private final OwlTemporalEngineMeta meta;

	private GraphTraversal<?, ?> traversal = null;

	/**
	 * Creates a wrapper that reads a query from the graph of an interpreter.
	 *
	 * @param interp the interpreter that composes the traversal
	 * @param qs     the query
	 */
	public RawGemlinSelectWrapper(GremlinInterpreter interp, SelectQueryStruct qs) {
		this.interp = interp;
		this.nameMap = interp.getNameMap();
		this.qs = qs;
		this.engine = interp.getEngine();
		this.meta = interp.getMeta();
	}

	/**
	 * Composes the traversal and prepares the names and the type of each column.
	 * The graph is read only when a row is asked for.
	 */
	@Override
	public void execute() {
		this.interp.setQueryStruct(this.qs);
		this.traversal = this.interp.composeIterator();

		List<IQuerySelector> selectors = this.qs.getSelectors();
		this.numColumns = selectors.size();
		this.rawHeaders = new String[this.numColumns];
		this.headers = new String[this.numColumns];
		this.types = new SemossDataType[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			IQuerySelector selector = selectors.get(i);
			if (selector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.COLUMN) {
				setColumn(i, selector, getType(selector.getQueryStructName()));
			} else if (selector instanceof QueryFunctionSelector function) {
				// the column is named after the one that the function reads
				for (IQuerySelector innerSelector : function.getInnerSelector()) {
					if (innerSelector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.COLUMN) {
						setColumn(i, innerSelector, SemossDataType.convertStringToDataType(function.getDataType()));
					}
				}
			}
		}
	}

	/**
	 * Sets the names and the type of one column.
	 *
	 * @param column   the position of the column, starting at 0
	 * @param selector the selector that names the column
	 * @param type     the type of the values in the column
	 */
	private void setColumn(int column, IQuerySelector selector, SemossDataType type) {
		this.rawHeaders[column] = selector.getQueryStructName();
		this.headers[column] = getNodeAlias(selector.getAlias());
		this.types[column] = type;
	}

	/**
	 * Finds the name that a frame shows for a node. A node without an alias of its
	 * own has the physical name that matches it.
	 *
	 * @param node the alias in the query
	 * @return the name of the node
	 */
	private String getNodeAlias(String node) {
		if (this.meta == null) {
			return node;
		}
		return this.meta.getPhysicalName(node);
	}

	/**
	 * Finds the type of a column in the metadata of the frame or the engine.
	 *
	 * @param qsName the name of the column in the query
	 * @return the type
	 */
	private SemossDataType getType(String qsName) {
		if (this.meta == null) {
			String physicalUri = this.engine.getPhysicalUriFromPixelSelector(qsName);
			return SemossDataType.convertStringToDataType(this.engine.getDataTypes(physicalUri));
		}
		return this.meta.getHeaderTypeAsEnum(qsName);
	}

	/**
	 * Checks whether the traversal has another step, which is another row.
	 */
	@Override
	public boolean hasNext() {
		return this.traversal.hasNext();
	}

	/**
	 * Reads the next step of the traversal as a row. For a query with several
	 * columns, a step is a map from the name of each column to its node or value.
	 */
	@Override
	public IHeadersDataRow next() {
		Object step = this.traversal.next();
		Object[] values;
		if (step instanceof Map<?, ?> nodes) {
			values = new Object[this.numColumns];
			for (int i = 0; i < this.numColumns; i++) {
				values[i] = getValue(nodes.get(this.rawHeaders[i]), i);
			}
		} else {
			// a query for one column gives the node or value itself
			values = new Object[] { getValue(step, 0) };
		}
		return new HeadersDataRow(this.headers, this.rawHeaders, values);
	}

	/**
	 * Reads the value of a column.
	 *
	 * @param nodeOrValue the node that holds the value, or the value itself
	 * @param column      the column, starting at 0
	 * @return the value
	 */
	private Object getValue(Object nodeOrValue, int column) {
		if (nodeOrValue instanceof Vertex vertex) {
			return vertex.value(getNameProperty(this.rawHeaders[column]));
		}
		return nodeOrValue;
	}

	/**
	 * Finds the property that holds the name of a node.
	 *
	 * @param node the type of the node
	 * @return the name of the property
	 */
	private String getNameProperty(String node) {
		if (this.nameMap != null && this.nameMap.containsKey(node)) {
			return this.nameMap.get(node);
		}
		return TinkerFrame.TINKER_NAME;
	}

	/**
	 * Gets the names that a frame shows for the columns. They are known once
	 * {@link #execute()} has run.
	 */
	@Override
	public String[] getHeaders() {
		return this.headers;
	}

	/**
	 * Gets the types of the columns. They are known once {@link #execute()} has
	 * run.
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.types;
	}

	/**
	 * Counts the rows with a second traversal, so the rows that are being read keep
	 * their place. A count above 0 is kept for later calls.
	 */
	@Override
	public long getNumRows() throws Exception {
		if (this.numRows == 0) {
			// a traversal can be read only once, so the count needs a traversal of its own
			GraphTraversal<?, ?> rows = this.interp.copy().composeIterator();
			try (GraphTraversal<?, Long> count = rows.count()) {
				if (count.hasNext()) {
					this.numRows = count.next();
				}
			}
		}
		return this.numRows;
	}

	/**
	 * Multiplies the number of rows by the number of columns.
	 */
	@Override
	public long getNumRecords() throws Exception {
		return getNumRows() * this.numColumns;
	}

	/**
	 * Closes the traversal and composes it again, which goes back to the first row.
	 */
	@Override
	public void reset() throws IOException {
		close();
		this.interp.reset();
		this.traversal = this.interp.composeIterator();
	}

	/**
	 * Closes the traversal. Does nothing when the query has not run.
	 */
	@Override
	public void close() throws IOException {
		if (this.traversal != null) {
			try {
				this.traversal.close();
			} catch (Exception e) {
				throw new IOException("Unable to close traversal with message = " + e.getMessage(), e);
			}
		}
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
