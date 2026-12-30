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
package prerna.engine.impl.tinker;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.ds.TinkerFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.interpreters.GremlinNoEdgeBindInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;

/**
 * Reads a small graph through an engine that is only an
 * {@link IDatabaseEngine}, as the proxy that callers get for a graph database
 * is.
 */
class RawTinkerSelectWrapperUnitTests {

	private final IDatabaseEngine engine = mock(IDatabaseEngine.class);

	/**
	 * Creates a graph with three titles that have the budgets 10, 20 and 30, and an
	 * engine whose interpreter runs queries on that graph.
	 */
	@BeforeEach
	void setUp() {
		TinkerGraph graph = TinkerGraph.open();
		String[] titles = { "Alien", "Brazil", "Clue" };
		for (int i = 0; i < titles.length; i++) {
			graph.addVertex(TinkerFrame.TINKER_TYPE, "Title", TinkerFrame.TINKER_NAME, titles[i], "Budget",
					10.0 * (i + 1));
		}
		// the queries of an engine with this suffix in its id are not tracked
		when(engine.getEngineId()).thenReturn("graph_" + Constants.OWL_ENGINE_SUFFIX);
		when(engine.getDataTypes(anyString())).thenReturn("STRING");
		// the graph uses the pixel names, so the physical name of a selector is the
		// selector itself
		when(engine.getPhysicalUriFromPixelSelector(anyString())).thenAnswer(call -> call.getArgument(0));
		when(engine.getQueryInterpreter()).thenAnswer(call -> new GremlinNoEdgeBindInterpreter(graph.traversal(),
				new TreeMap<>(Map.of("Title", TinkerFrame.TINKER_TYPE)),
				new TreeMap<>(Map.of("Title", TinkerFrame.TINKER_NAME)), engine));
		when(engine.createRawSelectWrapper(any())).thenAnswer(call -> new RawTinkerSelectWrapper(call.getArgument(0)));
	}

	/**
	 * Creates a query for the names of all titles.
	 *
	 * @return the query
	 */
	private static SelectQueryStruct titles() {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("Title"));
		return qs;
	}

	/**
	 * Reads the first column of the rows that are left. The values are sorted,
	 * because the graph gives its rows in no fixed order.
	 *
	 * @param wrapper the wrapper to read
	 * @return the sorted values
	 */
	private static List<Object> firstColumn(IRawSelectWrapper wrapper) {
		List<Object> values = new ArrayList<>();
		while (wrapper.hasNext()) {
			values.add(wrapper.next().getValues()[0]);
		}
		return values.stream().sorted().toList();
	}

	/**
	 * The rows, headers and counts come from the traversal of the graph, and a
	 * reset reads the same rows again.
	 */
	@Test
	void theRowsOfTheTraversalAreRead() throws Exception {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, titles())) {
			assertArrayEquals(new String[] { "Title" }, wrapper.getHeaders());
			assertNotNull(wrapper.getQuery());
			assertEquals(List.of("Alien", "Brazil", "Clue"), firstColumn(wrapper));
			assertEquals(3, wrapper.getNumRows());
			assertEquals(3, wrapper.getNumRecords());

			wrapper.reset();
			assertEquals(List.of("Alien", "Brazil", "Clue"), firstColumn(wrapper));
		}
	}

	/**
	 * A sum in the query is calculated over all rows and gives one row with the
	 * total.
	 */
	@Test
	void theMathOfTheQueryStructureIsAppliedToTheRows() throws Exception {
		QueryFunctionSelector total = new QueryFunctionSelector();
		total.setFunction(QueryFunctionHelper.SUM);
		total.addInnerSelector(new QueryColumnSelector("Title__Budget"));
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(total);

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			assertEquals(60.0, ((Number) wrapper.next().getValues()[0]).doubleValue());
			assertFalse(wrapper.hasNext());
		}
	}

	/**
	 * A deferred read has no query text until its number of rows is asked for,
	 * which runs the traversal.
	 */
	@Test
	void aDeferredReadRunsOnTheFirstRequestForItsNumberOfRows() throws Exception {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, titles(), true)) {
			assertNull(wrapper.getQuery());
			assertEquals(3, wrapper.getNumRows());
		}
	}

	/**
	 * A wrapper that never ran closes without an error.
	 */
	@Test
	void aWrapperThatNeverRanClosesQuietly() {
		assertDoesNotThrow(new RawTinkerSelectWrapper(titles())::close);
	}

}
