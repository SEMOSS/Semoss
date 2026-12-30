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
package prerna.engine.impl.json;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.fasterxml.jackson.databind.ObjectMapper;

import net.minidev.json.JSONArray;
import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.web.WebWrapper;

/**
 * Tests the wrappers that read the rows of a JSON or web engine:
 * {@link JsonWrapper}, {@link JsonWrapper2} and {@link WebWrapper}. Such an
 * engine answers a query with a map that holds the headers, the types, the data
 * and the number of rows.
 */
class JsonWrapperUnitTests {

	private static final String[] HEADERS = { "NAME", "SIZE" };

	/**
	 * Creates a JSON array.
	 *
	 * @param values the values, in order
	 * @return the array
	 */
	private static JSONArray array(Object... values) {
		JSONArray array = new JSONArray();
		array.addAll(Arrays.asList(values));
		return array;
	}

	/**
	 * Creates the map that an engine returns for a query with two columns and two
	 * rows.
	 *
	 * @param dataKey the key that the wrapper reads the data from
	 * @param data    the data, in the form that the wrapper reads
	 * @return the result of the query
	 */
	private static Map<String, Object> result(String dataKey, Object data) {
		Map<String, Object> result = new Hashtable<>();
		result.put("HEADERS", HEADERS);
		result.put("TYPES", new String[] { "STRING", "DOUBLE" });
		result.put(dataKey, data);
		result.put("COUNT", 2);
		return result;
	}

	/**
	 * Lists each wrapper with the same two rows in the form that it reads.
	 *
	 * @return the pairs of a wrapper and a query result
	 * @throws Exception if the JSON text cannot be parsed
	 */
	private static Stream<Arguments> wrappersAndTheResultsTheyRead() throws Exception {
		return Stream.of(
				// JsonWrapper reads one array for each column, and the other two read one array
				// for each row
				Arguments.of(new JsonWrapper(),
						result("DATA", new JSONArray[] { array("first", "second"), array(1.5, 2.5) })),
				Arguments.of(new JsonWrapper2(),
						result("DATA", new ObjectMapper().readTree("[[\"first\", 1.5], [\"second\", 2.5]]"))),
				Arguments.of(new WebWrapper(),
						result("ROWS", List.of(new String[] { "first", "1.5" }, new String[] { "second", "2.5" }))));
	}

	/**
	 * Runs a query through a wrapper, on an engine that answers it with the given
	 * result.
	 *
	 * @param wrapper the wrapper
	 * @param result  the result that the engine returns
	 * @throws Exception if the wrapper cannot read the result
	 */
	private static void run(IRawSelectWrapper wrapper, Map<String, Object> result) throws Exception {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		when(engine.execQuery("query")).thenReturn(result);
		wrapper.setEngine(engine);
		wrapper.setQuery("query");
		wrapper.execute();
	}

	/**
	 * Reads the rows that are left in a wrapper.
	 *
	 * @param wrapper the wrapper
	 * @return the values of each row as text
	 */
	private static List<String> readRows(IRawSelectWrapper wrapper) {
		List<String> rows = new ArrayList<>();
		wrapper.forEachRemaining(row -> rows.add(Arrays.toString(row.getValues())));
		return rows;
	}

	/**
	 * Every wrapper gives the headers, types, counts and rows of its result, fails
	 * when it is read past the last row, and gives the same rows again after a
	 * reset.
	 *
	 * @param wrapper the wrapper
	 * @param result  the result that the engine returns
	 * @throws Exception if the wrapper cannot run the query
	 */
	@ParameterizedTest
	@MethodSource("wrappersAndTheResultsTheyRead")
	void rowsAreReadAgainAfterAReset(IRawSelectWrapper wrapper, Map<String, Object> result) throws Exception {
		run(wrapper, result);
		List<String> expected = List.of("[first, 1.5]", "[second, 2.5]");
		assertArrayEquals(HEADERS, wrapper.getHeaders());
		assertArrayEquals(new SemossDataType[] { SemossDataType.STRING, SemossDataType.DOUBLE }, wrapper.getTypes());
		assertEquals(2, wrapper.getNumRows());
		assertEquals(4, wrapper.getNumRecords());

		assertEquals(expected, readRows(wrapper));
		assertFalse(wrapper.hasNext());
		assertThrows(NoSuchElementException.class, wrapper::next);
		wrapper.reset();
		assertEquals(expected, readRows(wrapper));
	}

	/**
	 * A cell that holds many values is read as one text, joined with an underscore
	 * or with the separator of the result, and a cell without values is an empty
	 * text.
	 */
	@Test
	void aCellWithMoreValuesIsJoined() throws Exception {
		Map<String, Object> result = result("DATA",
				new JSONArray[] { array(array("a", "b"), array()), array(1.5, 2.5) });
		JsonWrapper wrapper = new JsonWrapper();
		run(wrapper, result);
		assertEquals(List.of("[a_b, 1.5]", "[, 2.5]"), readRows(wrapper));

		result.put("SEPARATOR", "; ");
		run(wrapper, result);
		assertEquals(List.of("[a; b, 1.5]", "[, 2.5]"), readRows(wrapper));
	}

	/**
	 * A cell that holds a JSON object or array is read as its JSON text.
	 */
	@Test
	void aCellThatHoldsJsonIsReadAsItsText() throws Exception {
		JsonWrapper2 wrapper = new JsonWrapper2();
		run(wrapper, result("DATA", new ObjectMapper().readTree("[[{\"a\": 1}, 1.5], [[1, 2], 2.5]]")));
		assertEquals(List.of("[{\"a\":1}, 1.5]", "[[1,2], 2.5]"), readRows(wrapper));
	}

}
