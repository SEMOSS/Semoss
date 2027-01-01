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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.ds.r.RIterator;
import prerna.engine.api.IDatabaseEngine;
import prerna.query.querystruct.SelectQueryStruct;

/**
 * The engine here is only an {@link IDatabaseEngine}, as the proxy that callers
 * get for an R database is.
 */
class RawRSelectWrapperUnitTests {

	private final IDatabaseEngine engine = mock(IDatabaseEngine.class);
	private final RIterator rows = mock(RIterator.class);

	/**
	 * Answers the query with a mocked iterator that describes two columns and seven
	 * rows.
	 *
	 * @throws Exception if the engine mock cannot be set up
	 */
	@BeforeEach
	void setUp() throws Exception {
		when(engine.execQuery("query")).thenReturn(rows);
		when(rows.getHeaders()).thenReturn(new String[] { "Title", "Budget" });
		when(rows.getColTypes()).thenReturn(new String[] { "character", "numeric" });
		when(rows.getTotalNumRows()).thenReturn(7);
	}

	/**
	 * Creates a wrapper that has its engine and query, but did not run yet.
	 *
	 * @param qs the query structure, or null when there is only query text
	 * @return the wrapper
	 */
	private RawRSelectWrapper wrapper(SelectQueryStruct qs) {
		RawRSelectWrapper wrapper = new RawRSelectWrapper(qs);
		wrapper.setEngine(engine);
		wrapper.setQuery("query");
		return wrapper;
	}

	/**
	 * The query structure is applied before the headers are read, because it can
	 * change them, and it is applied again after a reset.
	 */
	@Test
	void theQueryStructureIsAppliedBeforeTheColumnsAreRead() throws Exception {
		SelectQueryStruct qs = new SelectQueryStruct();
		RawRSelectWrapper wrapper = wrapper(qs);
		wrapper.execute();

		var order = inOrder(rows);
		order.verify(rows).applyQueryStruct(qs);
		order.verify(rows).getHeaders();
		assertSame(rows, wrapper.getOutput());

		// a reset reads the same rows again
		wrapper.reset();
		verify(rows, times(2)).applyQueryStruct(qs);
	}

	/**
	 * Without a query structure, nothing is applied to the rows, so all of them are
	 * read.
	 */
	@Test
	void queryTextReadsEveryRowAndColumn() throws Exception {
		wrapper(null).execute();
		verify(rows, never()).applyQueryStruct(any());
	}

	/**
	 * The first request for a count runs the query, and the counts after it do not
	 * run it again.
	 */
	@Test
	void aDeferredReadRunsOnTheFirstRequestForItsNumberOfRows() throws Exception {
		RawRSelectWrapper wrapper = wrapper(new SelectQueryStruct());
		verify(engine, never()).execQuery(any());
		// seven rows with two columns
		assertEquals(14, wrapper.getNumRecords());
		assertEquals(7, wrapper.getNumRows());
		verify(engine).execQuery("query");
	}

	/**
	 * A wrapper that never ran closes without an error.
	 */
	@Test
	void aWrapperThatNeverRanClosesQuietly() {
		assertDoesNotThrow(wrapper(null)::close);
	}

}
