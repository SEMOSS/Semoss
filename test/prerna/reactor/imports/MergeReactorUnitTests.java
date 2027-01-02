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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.ds.nativeframe.NativeFrame;
import prerna.ds.py.PandasFrame;
import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.ds.r.RDataTable;
import prerna.ds.rdbms.h2.H2Frame;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.masterdatabase.utility.MetadataUtility;
import prerna.om.HeadersDataRow;
import prerna.om.Insight;
import prerna.query.interpreters.sql.SqlInterpreter;
import prerna.query.querystruct.AbstractQueryStruct.QUERY_STRUCT_TYPE;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.frame.r.util.RJavaTranslatorFactory;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

class MergeReactorUnitTests {

	@TempDir
	Path cacheDir;

	private Connection connection;
	private IRDBMSEngine movies;
	private IRDBMSEngine otherDatabase;
	private Insight insight;
	private AbstractRJavaTranslator r;
	private WrapperManager queries;

	private MockedStatic<MetadataUtility> metadata;
	private MockedStatic<MasterDatabaseUtility> columnTypes;
	private MockedStatic<WrapperManager> wrapperManager;
	private MockedStatic<Utility> utility;
	private MockedStatic<RJavaTranslatorFactory> rEnabled;
	private MockedStatic<PyUtils> pyEnabled;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:");
		try (Statement statement = connection.createStatement()) {
			statement.execute("CREATE TABLE MOVIE (Title VARCHAR, Studio VARCHAR)");
			statement.execute("INSERT INTO MOVIE VALUES ('Alien', 'Fox'), ('Brazil', 'Universal')");
			statement.execute("CREATE TABLE RATING (Film VARCHAR, Score INT)");
			statement.execute("INSERT INTO RATING VALUES ('Alien', 9), ('Casablanca', 10)");
		}
		movies = database("movies");
		otherDatabase = database("other");

		r = mock(AbstractRJavaTranslator.class);
		insight = mock(Insight.class);
		when(insight.getRJavaTranslator(any(Logger.class))).thenReturn(r);
		when(insight.getVarStore()).thenReturn(new VarStore());

		metadata = mockStatic(MetadataUtility.class);
		metadata.when(() -> MetadataUtility.ignoreConceptData(anyString())).thenReturn(true);
		columnTypes = mockStatic(MasterDatabaseUtility.class);
		columnTypes.when(() -> MasterDatabaseUtility.getBasicDataType(any(), any(), any())).thenReturn("STRING");
		utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		utility.when(Utility::getInsightCacheDir).thenReturn(cacheDir.toString());
		rEnabled = mockStatic(RJavaTranslatorFactory.class);
		pyEnabled = mockStatic(PyUtils.class, CALLS_REAL_METHODS);
		pyEnabled.when(PyUtils::pyEnabled).thenReturn(false);
	}

	@AfterEach
	void tearDown() throws SQLException {
		if (wrapperManager != null) {
			wrapperManager.close();
		}
		pyEnabled.close();
		rEnabled.close();
		utility.close();
		columnTypes.close();
		metadata.close();
		connection.close();
	}

	@Test
	void aQueryOnTheSameDatabaseIsJoinedByTheDatabase() throws Exception {
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		when(insight.getCurrentFrame()).thenReturn(frame);

		ITableDataFrame merged = merge(frame, ratingQuery(movies));

		assertEquals("movieFrame", merged.getName());
		assertEquals(List.of("Alien, Fox, 9"), rowsOf(merged));
		verify(insight).setCurrentFrame(merged);
		assertSame(merged, insight.getVarStore().get("movieFrame").getValue());
	}

	@Test
	void theFrameOfTheMergeIsJoinedAlsoWhenAnotherOneIsCurrent() throws Exception {
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		NativeFrame ratings = nativeFrame("ratingFrame", ratingQuery(movies));
		when(insight.getCurrentFrame()).thenReturn(ratings);
		SelectQueryStruct allRatings = new SelectQueryStruct();
		allRatings.setQsType(QUERY_STRUCT_TYPE.FRAME);
		allRatings.setFrame(ratings);

		ITableDataFrame merged = merge(frame, allRatings);

		assertEquals("movieFrame", merged.getName());
		assertEquals(List.of("Alien, Fox, 9"), rowsOf(merged));
	}

	@Test
	void aQueryOnAnotherDatabaseIsJoinedInR() throws Exception {
		rEnabled.when(RJavaTranslatorFactory::rEnabled).thenReturn(true);
		pyEnabled.when(PyUtils::pyEnabled).thenReturn(true);
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		when(insight.getCurrentFrame()).thenReturn(frame);
		IRawSelectWrapper newRows = ratingRows();
		runQueriesWith(newRows);

		ITableDataFrame merged = merge(frame, ratingQuery(otherDatabase));

		assertInstanceOf(RDataTable.class, merged);
		assertEquals("movieFrame", merged.getName());
		verify(r).executeEmptyR(contains("by.x = c(\"Movie_Title\"), by.y = c(\"Film_Name\")"));
		verify(newRows, atLeastOnce()).close();
		verify(insight).setCurrentFrame(merged);
	}

	@Test
	void aQueryOnAnotherDatabaseIsJoinedInPythonWithoutR() throws Exception {
		pyEnabled.when(PyUtils::pyEnabled).thenReturn(true);
		PyTranslator python = mock(PyTranslator.class);
		when(python.getLong(anyString())).thenReturn(1L);
		when(insight.getPyTranslator()).thenReturn(python);
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		runQueriesWith(ratingRows());

		ITableDataFrame merged = merge(frame, ratingQuery(otherDatabase));

		assertInstanceOf(PandasFrame.class, merged);
		assertEquals("movieFrame", merged.getName());
		verify(python).runScript(contains("left_on=['Movie_Title'], right_on=['Film_Name']"));
	}

	@Test
	void aQueryOnAnotherDatabaseIsJoinedInAGridWithoutRAndPython() throws Exception {
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		when(insight.getCurrentFrame()).thenReturn(frame);
		runQueriesWith(ratingRows());

		ITableDataFrame merged = merge(frame, ratingQuery(otherDatabase));

		try {
			assertInstanceOf(H2Frame.class, merged);
			assertEquals("movieFrame", merged.getName());
			assertEquals(List.of("Alien, Fox, 9"), gridRows((H2Frame) merged, "Movie_Title", "Studio", "Score"));
			verify(insight).setCurrentFrame(merged);
		} finally {
			merged.close();
		}
	}

	@Test
	void aFailedJoinClosesTheNewFrame() throws Exception {
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		IRawSelectWrapper newRows = ratingRows();
		when(newRows.hasNext()).thenThrow(new IllegalStateException("The query failed"));
		runQueriesWith(newRows);

		assertThrows(SemossPixelException.class, () -> merge(frame, ratingQuery(otherDatabase)));

		assertEquals(0, cacheDir.toFile().list().length);
	}

	@Test
	void rowsOverTheSizeLimitKeepTheirOwnError() throws Exception {
		NativeFrame frame = nativeFrame("movieFrame", movieQuery());
		IRawSelectWrapper newRows = ratingRows();
		runQueriesWith(newRows);

		try (MockedStatic<FrameSizeRetrictions> limits = mockStatic(FrameSizeRetrictions.class)) {
			SemossPixelException error = assertThrows(SemossPixelException.class,
					() -> merge(frame, ratingQuery(otherDatabase)));

			assertEquals(PixelOperationType.FRAME_SIZE_LIMIT_EXCEEDED, error.getNoun().getOpType().get(0));
		}
		verify(newRows).close();
	}

	private IRDBMSEngine database(String id) {
		IRDBMSEngine database = mock(IRDBMSEngine.class);
		when(database.getEngineId()).thenReturn(id);
		when(database.getQueryInterpreter()).thenAnswer(call -> new SqlInterpreter());
		try {
			when(database.getPreparedStatement(anyString()))
					.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		} catch (SQLException e) {
			throw new IllegalStateException(e);
		}
		return database;
	}

	private SelectQueryStruct movieQuery() {
		return query(movies, column("MOVIE", "Title", "Movie_Title"), column("MOVIE", "Studio", "Studio"));
	}

	private SelectQueryStruct ratingQuery(IRDBMSEngine database) {
		return query(database, column("RATING", "Film", "Film_Name"), column("RATING", "Score", "Score"));
	}

	private static SelectQueryStruct query(IRDBMSEngine database, QueryColumnSelector... columns) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.setQsType(QUERY_STRUCT_TYPE.ENGINE);
		qs.setEngineId(database.getEngineId());
		qs.setEngine(database);
		for (QueryColumnSelector column : columns) {
			qs.addSelector(column);
		}
		return qs;
	}

	private static QueryColumnSelector column(String table, String column, String alias) {
		QueryColumnSelector selector = new QueryColumnSelector(table + "__" + column);
		selector.setAlias(alias);
		return selector;
	}

	private static NativeFrame nativeFrame(String name, SelectQueryStruct qs) {
		NativeFrame frame = new NativeFrame(name);
		new NativeImporter(frame, qs).insertData();
		return frame;
	}

	/**
	 * Gives the new rows for the other database, and rows of the movies for the
	 * first one.
	 */
	private void runQueriesWith(IRawSelectWrapper newRows) throws Exception {
		queries = mock(WrapperManager.class);
		wrapperManager = mockStatic(WrapperManager.class, CALLS_REAL_METHODS);
		WrapperManager real = WrapperManager.getInstance();
		when(queries.getRawWrapper(any(), any(SelectQueryStruct.class)))
				.thenAnswer(call -> call.getArgument(0) == otherDatabase ? newRows : movieRows());
		when(queries.getRawWrapper(any(), anyString()))
				.thenAnswer(call -> real.getRawWrapper(call.getArgument(0), call.<String>getArgument(1)));
		wrapperManager.when(WrapperManager::getInstance).thenReturn(queries);
	}

	private static IRawSelectWrapper movieRows() {
		return rows(new String[] { "Movie_Title", "Studio" }, new Object[] { "Alien", "Fox" },
				new Object[] { "Brazil", "Universal" });
	}

	private static IRawSelectWrapper ratingRows() {
		return rows(new String[] { "Film_Name", "Score" }, new Object[] { "Alien", "9" },
				new Object[] { "Casablanca", "10" });
	}

	private static IRawSelectWrapper rows(String[] headers, Object[]... values) {
		Iterator<Object[]> remaining = List.of(values).iterator();
		IRawSelectWrapper rows = mock(IRawSelectWrapper.class);
		when(rows.getHeaders()).thenReturn(headers);
		when(rows.getTypes()).thenReturn(new SemossDataType[] { SemossDataType.STRING, SemossDataType.STRING });
		when(rows.hasNext()).thenAnswer(call -> remaining.hasNext());
		when(rows.next()).thenAnswer(call -> new HeadersDataRow(headers, remaining.next()));
		return rows;
	}

	private static List<String> gridRows(H2Frame grid, String... columns) throws Exception {
		List<String> rows = new ArrayList<>();
		String sql = "SELECT " + String.join(", ", columns) + " FROM " + grid.getName();
		try (IRawSelectWrapper result = grid.query(sql)) {
			while (result.hasNext()) {
				rows.add(Arrays.stream(result.next().getValues()).map(String::valueOf)
						.collect(Collectors.joining(", ")));
			}
		}
		return rows;
	}

	private ITableDataFrame merge(ITableDataFrame frame, SelectQueryStruct qs) {
		MergeReactor reactor = new MergeReactor();
		reactor.In();
		reactor.setInsight(insight);
		reactor.getNounStore().makeGenRowStruct("frame").add(new NounMetadata(frame, PixelDataType.FRAME));
		reactor.getNounStore().makeGenRowStruct("qs").add(new NounMetadata(qs, PixelDataType.QUERY_STRUCT));
		reactor.getNounStore().makeGenRowStruct("joins")
				.add(new NounMetadata(new Join("Movie_Title", "inner.join", "Film_Name"), PixelDataType.JOIN));
		return (ITableDataFrame) reactor.execute().getValue();
	}

	private List<String> rowsOf(ITableDataFrame frame) throws SQLException {
		String sql = assertInstanceOf(NativeFrame.class, frame).getQueryStruct().getCustomFrom();
		List<String> rows = new ArrayList<>();
		try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
			while (result.next()) {
				List<String> row = new ArrayList<>();
				for (int i = 1; i <= result.getMetaData().getColumnCount(); i++) {
					row.add(result.getString(i));
				}
				rows.add(String.join(", ", row));
			}
		}
		return rows;
	}
}
