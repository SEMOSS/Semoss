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
package prerna.ds.r;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.util.Utility;

/**
 * Tests {@link RIterator}, which runs an R query into a temp variable and reads
 * the rows from it.
 * <p>
 * No R process runs in these tests. A mocked {@link RFrameBuilder} answers
 * every call, and the random part of the variable name is fixed, so the temp
 * variable is always {@code tempabc123}.
 */
class RIteratorUnitTests {

	private MockedStatic<Utility> utilityMock;
	private RFrameBuilder mockBuilder;
	private AbstractRJavaTranslator mockTranslator;

	/**
	 * Fixes the name of the temp variable and creates the mocks that stand in for
	 * R.
	 */
	@BeforeEach
	void setUp() {
		utilityMock = mockStatic(Utility.class);
		// the name of the temp variable is the word temp and these six characters
		utilityMock.when(() -> Utility.getRandomString(6)).thenReturn("abc123");

		mockTranslator = mock(AbstractRJavaTranslator.class);
		mockBuilder = mock(RFrameBuilder.class);
		when(mockBuilder.getRJavaTranslator()).thenReturn(mockTranslator);
	}

	/**
	 * Ends the static mock of {@link Utility}, which stays active on the thread
	 * until it is closed.
	 */
	@AfterEach
	void tearDown() {
		utilityMock.close();
	}

	/**
	 * Creates an iterator without a query structure, on a builder that describes
	 * the result of the query.
	 *
	 * @param rQuery   the R query
	 * @param numRows  the number of rows that the query finds
	 * @param headers  the names of the columns
	 * @param colTypes the R types of the columns, in the order of the headers
	 * @return the iterator, which already ran its query
	 */
	private RIterator createIterator(String rQuery, int numRows, String[] headers, String[] colTypes) {
		when(mockBuilder.getNumRows("tempabc123")).thenReturn(numRows);
		when(mockBuilder.getColumnNames("tempabc123")).thenReturn(headers);
		// the types are asked for with an R selection of the same columns
		when(mockBuilder.getColumnTypes("tempabc123[," + RSyntaxHelper.createStringRColVec(headers) + "]"))
				.thenReturn(colTypes);
		return new RIterator(mockBuilder, rQuery);
	}

	/**
	 * Creates an iterator with a query structure, on a builder that describes a
	 * result with one text column.
	 *
	 * @param rQuery  the R query
	 * @param numRows the number of rows that the query finds
	 * @param qs      the query structure, which supplies the names of the columns
	 * @return the iterator, which already ran its query
	 */
	private RIterator createIteratorWithQs(String rQuery, int numRows, SelectQueryStruct qs) {
		when(mockBuilder.getNumRows("tempabc123")).thenReturn(numRows);
		// headers will come from qs.getHeaderInfo()
		String[] headers = { "col1" };
		when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });
		return new RIterator(mockBuilder, rQuery, qs);
	}

	/**
	 * Covers the R calls that the constructor makes when it receives no query
	 * structure.
	 */
	@Nested
	class ConstructorWithoutQsTests {
		/**
		 * The constructor runs the query once, as an assignment to the temp variable.
		 */
		@Test
		void constructor_callsEvalRWithTempVarQuery() {
			createIterator("datatable", 0, new String[] { "col1" }, new String[] { "character" });
			verify(mockBuilder).evalR("tempabc123 <- {datatable}");
		}

		/**
		 * The constructor asks R for the number of rows in the temp variable.
		 */
		@Test
		void constructor_queriesNumRows() {
			createIterator("datatable", 10, new String[] { "col1" }, new String[] { "character" });
			verify(mockBuilder).getNumRows("tempabc123");
		}

		/**
		 * The constructor reads the names of the columns from the temp variable.
		 */
		@Test
		void constructor_queriesColumnNames() {
			createIterator("datatable", 5, new String[] { "col1", "col2" }, new String[] { "character", "integer" });
			verify(mockBuilder).getColumnNames("tempabc123");
		}

		/**
		 * The constructor asks R for the types of the columns that it found.
		 */
		@Test
		void constructor_queriesColumnTypes() {
			String[] headers = { "col1" };
			createIterator("datatable", 5, headers, new String[] { "character" });
			verify(mockBuilder).getColumnTypes("tempabc123[," + RSyntaxHelper.createStringRColVec(headers) + "]");
		}
	}

	/**
	 * Covers a query structure that is applied after the query ran.
	 */
	@Nested
	class ApplyQueryStructTests {
		/**
		 * Applying a query structure limits the rows and sets the names of the columns
		 * without running the query again.
		 */
		@Test
		void applyQueryStruct_readsLikeAQueryThatStartedWithIt() {
			// the query structure skips one row, keeps the next two, and has a single
			// column named Title
			SelectQueryStruct qs = mock(SelectQueryStruct.class);
			when(qs.getHeaderInfo()).thenReturn(List.of(Map.of("alias", "Title")));
			when(qs.getLimit()).thenReturn(2L);
			when(qs.getOffset()).thenReturn(1L);
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(5);
			when(mockBuilder.getColumnNames("tempabc123")).thenReturn(new String[] { "title", "extra" });
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });
			String limitSyntax = RSyntaxHelper.determineLimitOffsetSyntax("tempabc123", 5, 2, 1);

			RIterator it = new RIterator(mockBuilder, "query");
			verify(mockBuilder, never()).evalR(limitSyntax);
			it.applyQueryStruct(qs);

			// the query runs once, and its rows are then limited
			verify(mockBuilder).evalR("tempabc123 <- {query}");
			verify(mockBuilder).evalR(limitSyntax);
			assertSame(qs, it.getQs());
			assertArrayEquals(new String[] { "Title" }, it.getHeaders());
			// the total stays the number of rows that the query found
			assertEquals(5, it.getTotalNumRows());
		}
	}

	/**
	 * Covers the constructor with a query structure, which can set the names of the
	 * columns, the limit and the offset.
	 */
	@Nested
	class ConstructorWithQsTests {
		/**
		 * The names of the columns are the aliases in the header info of the query
		 * structure.
		 */
		@Test
		void constructorWithQs_usesHeaderInfoFromQs() {
			SelectQueryStruct qs = mock(SelectQueryStruct.class);
			List<Map<String, Object>> headerInfo = new ArrayList<>();
			Map<String, Object> h1 = new HashMap<>();
			h1.put("alias", "Title");
			headerInfo.add(h1);
			Map<String, Object> h2 = new HashMap<>();
			h2.put("alias", "Genre");
			headerInfo.add(h2);
			when(qs.getHeaderInfo()).thenReturn(headerInfo);
			// a limit of -1 and an offset of 0 keep every row
			when(qs.getLimit()).thenReturn(-1L);
			when(qs.getOffset()).thenReturn(0L);
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(5);
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character", "character" });

			RIterator it = new RIterator(mockBuilder, "query", qs);

			assertArrayEquals(new String[] { "Title", "Genre" }, it.getHeaders());
		}

		/**
		 * For a {@link HardSelectQueryStruct}, which holds the text of a query, the
		 * names of the columns come from R.
		 */
		@Test
		void constructorWithHardSelectQueryStruct_usesBuilderColumnNames() {
			HardSelectQueryStruct qs = mock(HardSelectQueryStruct.class);
			when(qs.getLimit()).thenReturn(-1L);
			when(qs.getOffset()).thenReturn(0L);
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(3);
			when(mockBuilder.getColumnNames("tempabc123")).thenReturn(new String[] { "a", "b" });
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "integer", "character" });

			RIterator it = new RIterator(mockBuilder, "query", qs);

			assertArrayEquals(new String[] { "a", "b" }, it.getHeaders());
		}

		/**
		 * An offset past the last row leaves no rows to read.
		 */
		@Test
		void constructorWithQs_offsetExceedsRows_setsNumRowsToZero() {
			SelectQueryStruct qs = mock(SelectQueryStruct.class);
			List<Map<String, Object>> headerInfo = new ArrayList<>();
			Map<String, Object> h1 = new HashMap<>();
			h1.put("alias", "col1");
			headerInfo.add(h1);
			when(qs.getHeaderInfo()).thenReturn(headerInfo);
			when(qs.getLimit()).thenReturn(-1L);
			when(qs.getOffset()).thenReturn(100L);
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(5);
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });

			RIterator it = new RIterator(mockBuilder, "query", qs);

			assertFalse(it.hasNext());
		}

		/**
		 * A limit runs a second R call, which cuts the rows of the temp variable.
		 */
		@Test
		void constructorWithQs_withLimitAndOffset_callsDetermineLimitOffsetSyntax() {
			SelectQueryStruct qs = mock(SelectQueryStruct.class);
			List<Map<String, Object>> headerInfo = new ArrayList<>();
			Map<String, Object> h1 = new HashMap<>();
			h1.put("alias", "col1");
			headerInfo.add(h1);
			when(qs.getHeaderInfo()).thenReturn(headerInfo);
			when(qs.getLimit()).thenReturn(10L);
			when(qs.getOffset()).thenReturn(0L);
			// the first count is for the rows of the query, and the second one is for the
			// rows that the limit leaves
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(50).thenReturn(10);
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });

			RIterator it = new RIterator(mockBuilder, "query", qs);

			// Should have called evalR with the limit/offset syntax
			verify(mockBuilder, atLeast(2)).evalR(anyString());
		}
	}

	/**
	 * Covers what hasNext answers, and the clean up after the last row.
	 */
	@Nested
	class HasNextTests {
		/**
		 * There is a next row while the query has rows that are not read yet.
		 */
		@Test
		void hasNext_true_whenRowsRemain() {
			RIterator it = createIterator("dt", 5, new String[] { "col1" }, new String[] { "character" });
			assertTrue(it.hasNext());
		}

		/**
		 * There is no next row when the query found none.
		 */
		@Test
		void hasNext_false_whenNoRows() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			assertFalse(it.hasNext());
		}

		/**
		 * Finding no more rows runs a second R call, which is the clean up.
		 */
		@Test
		void hasNext_false_callsCleanUp() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			it.hasNext();
			// cleanUp calls evalR with rm(tempVar);gc();
			verify(mockBuilder, atLeast(2)).evalR(anyString());
		}
	}

	/**
	 * Covers how the rows are read from R, one at a time or many at once.
	 */
	@Nested
	class NextTests {
		/**
		 * When only one row is left, it is read on its own and returned with the names
		 * of the columns.
		 */
		@Test
		void next_singleRow_callsGetDataRow() {
			String[] headers = { "col1" };
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(1);
			when(mockBuilder.getColumnNames("tempabc123")).thenReturn(headers);
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });
			when(mockBuilder.getDataRow("tempabc123[1]", headers)).thenReturn(new Object[] { "value1" });

			RIterator it = new RIterator(mockBuilder, "dt");

			IHeadersDataRow row = it.next();
			assertArrayEquals(headers, row.getHeaders());
			assertArrayEquals(new Object[] { "value1" }, row.getValues());
		}

		/**
		 * Several rows are read from R with one call and then returned one by one in
		 * their order.
		 */
		@Test
		void next_multipleRows_callsGetBulkDataRow() {
			String[] headers = { "col1" };
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(3);
			when(mockBuilder.getColumnNames("tempabc123")).thenReturn(headers);
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });

			List<Object[]> bulkData = new ArrayList<>();
			bulkData.add(new Object[] { "val1" });
			bulkData.add(new Object[] { "val2" });
			bulkData.add(new Object[] { "val3" });
			// R counts rows from 1, so this selection holds all three rows
			when(mockBuilder.getBulkDataRow("tempabc123[1:3]", headers)).thenReturn(bulkData);

			RIterator it = new RIterator(mockBuilder, "dt");

			IHeadersDataRow row1 = it.next();
			assertArrayEquals(new Object[] { "val1" }, row1.getValues());

			IHeadersDataRow row2 = it.next();
			assertArrayEquals(new Object[] { "val2" }, row2.getValues());

			IHeadersDataRow row3 = it.next();
			assertArrayEquals(new Object[] { "val3" }, row3.getValues());
		}

		/**
		 * There is no next row after the only row was read.
		 */
		@Test
		void next_afterAllRowsConsumed_hasNextReturnsFalse() {
			String[] headers = { "col1" };
			when(mockBuilder.getNumRows("tempabc123")).thenReturn(1);
			when(mockBuilder.getColumnNames("tempabc123")).thenReturn(headers);
			when(mockBuilder.getColumnTypes(anyString())).thenReturn(new String[] { "character" });
			when(mockBuilder.getDataRow("tempabc123[1]", headers)).thenReturn(new Object[] { "value1" });

			RIterator it = new RIterator(mockBuilder, "dt");

			it.next();
			assertFalse(it.hasNext());
		}
	}

	/**
	 * Covers the getters and setters, and the values that they start with.
	 */
	@Nested
	class GetSetTests {
		/**
		 * The headers are the names of the columns that the constructor read.
		 */
		@Test
		void getHeaders_returnsInitializedHeaders() {
			String[] headers = { "col1", "col2" };
			RIterator it = createIterator("dt", 5, headers, new String[] { "character", "integer" });
			assertArrayEquals(headers, it.getHeaders());
		}

		/**
		 * Headers that are set replace the ones that the constructor read.
		 */
		@Test
		void setHeaders_overridesHeaders() {
			RIterator it = createIterator("dt", 5, new String[] { "col1" }, new String[] { "character" });
			String[] newHeaders = { "newCol" };
			it.setHeaders(newHeaders);
			assertArrayEquals(newHeaders, it.getHeaders());
		}

		/**
		 * The types are the R types that the constructor read.
		 */
		@Test
		void getColTypes_returnsInitializedTypes() {
			String[] types = { "character", "integer" };
			RIterator it = createIterator("dt", 5, new String[] { "col1", "col2" }, types);
			assertArrayEquals(types, it.getColTypes());
		}

		/**
		 * Types that are set replace the ones that the constructor read.
		 */
		@Test
		void setColTypes_overridesTypes() {
			RIterator it = createIterator("dt", 5, new String[] { "col1" }, new String[] { "character" });
			String[] newTypes = { "numeric" };
			it.setColTypes(newTypes);
			assertArrayEquals(newTypes, it.getColTypes());
		}

		/**
		 * The total number of rows is the count that R gave for the query.
		 */
		@Test
		void getTotalNumRows_returnsOriginalRowCount() {
			RIterator it = createIterator("dt", 42, new String[] { "col1" }, new String[] { "character" });
			assertEquals(42, it.getTotalNumRows());
		}

		/**
		 * There is no query structure when the constructor received none.
		 */
		@Test
		void getQs_nullWhenNotProvided() {
			RIterator it = createIterator("dt", 5, new String[] { "col1" }, new String[] { "character" });
			assertNull(it.getQs());
		}

		/**
		 * The name of the temp variable is the word temp and the random characters.
		 */
		@Test
		void getTempVarName_returnsGeneratedName() {
			RIterator it = createIterator("dt", 5, new String[] { "col1" }, new String[] { "character" });
			assertEquals("tempabc123", it.getTempVarName());
		}

		/**
		 * The query text is null until it is set, because the constructor does not
		 * store its R query there.
		 */
		@Test
		void getQuery_nullByDefault() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			assertNull(it.getQuery());
		}

		/**
		 * The query text that is set is the one that is returned.
		 */
		@Test
		void setQuery_setsQuery() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			it.setQuery("myQuery");
			assertEquals("myQuery", it.getQuery());
		}
	}

	/**
	 * Covers columns whose dates were converted to text, which report the type they
	 * had before that.
	 */
	@Nested
	class SetConvertedDatesTests {
		/**
		 * A null map of converted dates is accepted without an error.
		 */
		@Test
		void setConvertedDates_null_doesNotThrow() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			assertDoesNotThrow(() -> it.setConvertedDates(null));
		}

		/**
		 * An empty map of converted dates leaves the types of the columns as they are.
		 */
		@Test
		void setConvertedDates_empty_doesNotModifyTypes() {
			String[] types = { "character" };
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, types);
			it.setConvertedDates(new HashMap<>());
			assertArrayEquals(new String[] { "character" }, it.getColTypes());
		}

		/**
		 * A column in the map gets the type from the map, and the other columns keep
		 * their type.
		 */
		@Test
		void setConvertedDates_updatesMatchingColumnTypes() {
			String[] headers = { "dateCol", "strCol" };
			String[] types = { "character", "character" };
			RIterator it = createIterator("dt", 0, headers, types);

			Map<String, SemossDataType> converted = new HashMap<>();
			converted.put("dateCol", SemossDataType.DATE);
			it.setConvertedDates(converted);

			assertEquals("DATE", it.getColTypes()[0]);
			assertEquals("character", it.getColTypes()[1]);
		}

		/**
		 * A name in the map that is not a column of the result changes nothing.
		 */
		@Test
		void setConvertedDates_noMatch_doesNotModify() {
			String[] headers = { "col1" };
			String[] types = { "character" };
			RIterator it = createIterator("dt", 0, headers, types);

			Map<String, SemossDataType> converted = new HashMap<>();
			converted.put("otherCol", SemossDataType.DATE);
			it.setConvertedDates(converted);

			assertEquals("character", it.getColTypes()[0]);
		}
	}

	/**
	 * Covers other R variables that are removed together with the temp variable.
	 */
	@Nested
	class AddVarForCleanupTests {
		/**
		 * Clean up removes a variable that was added for it in the same R call as the
		 * temp variable.
		 */
		@Test
		void addVarForCleanup_includesVarInCleanUp() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			it.addVarForCleanup("extraVar");
			it.cleanUp();

			// cleanUp should include both tempabc123 and extraVar
			verify(mockBuilder, atLeastOnce()).evalR(
					argThat(s -> s.contains("rm(tempabc123)") && s.contains("rm(extraVar)") && s.contains("gc();")));
		}
	}

	/**
	 * Covers the R call that frees what the iterator used.
	 */
	@Nested
	class CleanUpTests {
		/**
		 * Clean up removes the temp variable and runs the garbage collector of R.
		 */
		@Test
		void cleanUp_removeTempVarAndCallGc() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			it.cleanUp();

			verify(mockBuilder, atLeastOnce()).evalR(argThat(s -> s.contains("rm(tempabc123)") && s.contains("gc();")));
		}

		/**
		 * Clean up removes the temp variable and every variable that was added for it.
		 */
		@Test
		void cleanUp_multipleVars_removesAll() {
			RIterator it = createIterator("dt", 0, new String[] { "col1" }, new String[] { "character" });
			it.addVarForCleanup("var1");
			it.addVarForCleanup("var2");
			it.cleanUp();

			verify(mockBuilder, atLeastOnce()).evalR(argThat(s -> s.contains("rm(tempabc123)") && s.contains("rm(var1)")
					&& s.contains("rm(var2)") && s.contains("gc();")));
		}
	}

	/**
	 * Covers the JSON text of the whole result.
	 */
	@Nested
	class GetJsonOfResultsTests {
		/**
		 * The JSON is the text that R returns when it converts the temp variable with
		 * jsonlite.
		 */
		@Test
		void getJsonOfResults_callsTranslatorGetString() {
			String[] headers = { "col1" };
			RIterator it = createIterator("dt", 5, headers, new String[] { "character" });
			when(mockTranslator.getString(anyString())).thenReturn("{\"values\":[]}");

			String json = it.getJsonOfResults();

			assertEquals("{\"values\":[]}", json);
			verify(mockTranslator).getString(argThat(s -> s.contains("jsonlite:::toJSON") && s.contains("tempabc123")));
		}
	}
}
