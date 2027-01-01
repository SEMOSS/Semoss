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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngineWrapper;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.json.JsonAPIEngine;
import prerna.engine.impl.json.JsonAPIEngine2;
import prerna.engine.impl.json.JsonWrapper;
import prerna.engine.impl.json.JsonWrapper2;
import prerna.engine.impl.r.RNativeEngine;
import prerna.engine.impl.rdbms.MultiRDBMSNativeEngine;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.rdf.EclipseRDF4JFileEngine;
import prerna.engine.impl.rdf.InMemoryJenaEngine;
import prerna.engine.impl.rdf.InMemoryRDF4JEngine;
import prerna.engine.impl.rdf.RDFFileJenaEngine;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.engine.impl.rdf.RDFJenaTDBEngine;
import prerna.engine.impl.rdf.RemoteJenaEngine;
import prerna.engine.impl.tinker.RawTinkerSelectWrapper;
import prerna.engine.impl.tinker.TinkerEngine;
import prerna.engine.impl.web.WebScrapeEngine;
import prerna.engine.impl.web.WebWrapper;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryOpaqueSelector;
import prerna.usertracking.UserQueryTrackingThread;
import prerna.util.Constants;
import prerna.util.JdbcTestDatabase;

/**
 * Tests how {@link WrapperManager} gets a wrapper from an engine, runs the
 * query with it, and records the query for user tracking.
 */
class WrapperManagerUnitTests {

	/**
	 * Creates a query with one column and a filter on it. The filter value has a
	 * quote, which shows whether a value is bound or written into the SQL text.
	 *
	 * @return the query
	 */
	private SelectQueryStruct query() {
		SelectQueryStruct query = new SelectQueryStruct();
		query.addSelector(new QueryColumnSelector("ITEMS__V", "label"));
		query.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ITEMS__V", "==", "O'Brien"));
		return query;
	}

	/**
	 * Creates a mocked engine with an id whose queries are not tracked.
	 *
	 * @return the engine
	 */
	private static IDatabaseEngine untrackedEngine() {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		when(engine.getEngineId()).thenReturn("test_" + Constants.OWL_ENGINE_SUFFIX);
		return engine;
	}

	/**
	 * Lists each engine with the wrapper that it creates for each kind of read, or
	 * null when it does not support that read.
	 *
	 * @return the engine and its raw, select, construct and select as construct
	 *         wrappers
	 */
	private static Stream<Arguments> enginesAndTheirWrappers() {
		return Stream.of(
				arguments(new RDBMSNativeEngine(), RawRDBMSSelectWrapper.class, RDBMSSelectWrapper.class, null,
						RDBMSSelectCheater.class),
				arguments(new MultiRDBMSNativeEngine(), RawRDBMSSelectWrapper.class, RDBMSSelectWrapper.class, null,
						RDBMSSelectCheater.class),
				arguments(new RDFFileRDF4JEngine(), RawRDF4JSelectWrapper.class, RDF4JSelectWrapper.class,
						RDF4JConstructWrapper.class, RDF4JSelectCheater.class),
				arguments(new InMemoryRDF4JEngine(), RawRDF4JSelectWrapper.class, RDF4JSelectWrapper.class,
						RDF4JConstructWrapper.class, RDF4JSelectCheater.class),
				arguments(new EclipseRDF4JFileEngine(), RawRDF4JSelectWrapper.class, null, null, null),
				arguments(new InMemoryJenaEngine(), RawJenaSelectWrapper.class, JenaSelectWrapper.class,
						JenaConstructWrapper.class, JenaSelectCheater.class),
				arguments(new RDFFileJenaEngine(), RawJenaSelectWrapper.class, JenaSelectWrapper.class,
						JenaConstructWrapper.class, JenaSelectCheater.class),
				arguments(new RemoteJenaEngine(), RawJenaSelectWrapper.class, JenaSelectWrapper.class,
						JenaConstructWrapper.class, JenaSelectCheater.class),
				arguments(new RDFJenaTDBEngine(), RawJenaTDBSelectWrapper.class, null, null, null),
				arguments(new JsonAPIEngine(), JsonWrapper.class, null, null, null),
				arguments(new JsonAPIEngine2(), JsonWrapper2.class, null, null, null),
				arguments(new WebScrapeEngine(), WebWrapper.class, null, null, null),
				arguments(new RNativeEngine(), RawRSelectWrapper.class, null, null, null),
				arguments(new TinkerEngine(), null, null, null, null));
	}

	/**
	 * Checks that an engine creates a new wrapper of the expected class on every
	 * call, or refuses the read.
	 *
	 * @param expected the class of the wrapper, or null when the engine does not
	 *                 support the read
	 * @param create   the method of the engine that creates the wrapper
	 */
	private static void assertCreates(Class<?> expected, Supplier<? extends IEngineWrapper> create) {
		if (expected == null) {
			assertThrows(UnsupportedOperationException.class, create::get);
			return;
		}
		IEngineWrapper wrapper = create.get();
		assertSame(expected, wrapper.getClass());
		// a wrapper reads through the engine it is given, so it starts without one
		assertNull(wrapper.getEngine());
		assertNotSame(wrapper, create.get());
	}

	/**
	 * Each engine creates the wrappers that can read its own results, and refuses
	 * every other kind of read. The engines are never opened, so they are not
	 * closed either.
	 *
	 * @param engine            the engine
	 * @param raw               the class of the wrapper for rows, or null
	 * @param select            the class of the wrapper for statements, or null
	 * @param construct         the class of the wrapper for a construct query, or
	 *                          null
	 * @param selectAsConstruct the class of the wrapper that reads a select as
	 *                          triples, or null
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("enginesAndTheirWrappers")
	void eachEngineCreatesTheWrappersForItsOwnResults(IDatabaseEngine engine, Class<?> raw, Class<?> select,
			Class<?> construct, Class<?> selectAsConstruct) {
		SelectQueryStruct qs = query();
		assertCreates(raw, engine::createRawSelectWrapper);
		assertCreates(select, engine::createSelectWrapper);
		assertCreates(construct, engine::createConstructWrapper);
		assertCreates(selectAsConstruct, engine::createSelectAsConstructWrapper);
		// a graph has no query text, so it is read from the query structure alone
		assertCreates(engine instanceof TinkerEngine ? RawTinkerSelectWrapper.class : raw,
				() -> engine.createRawSelectWrapper(qs));
	}

	/**
	 * Each kind of read uses the wrapper that the engine creates for it, and runs
	 * the query with it.
	 */
	@Test
	void theEngineSuppliesTheWrapperForEachKindOfRead() throws Exception {
		IDatabaseEngine engine = untrackedEngine();
		IRawSelectWrapper raw = mock(IRawSelectWrapper.class);
		ISelectWrapper select = mock(ISelectWrapper.class);
		IConstructWrapper construct = mock(IConstructWrapper.class);
		IConstructWrapper selectAsConstruct = mock(IConstructWrapper.class);
		when(engine.createRawSelectWrapper()).thenReturn(raw);
		when(engine.createSelectWrapper()).thenReturn(select);
		when(engine.createConstructWrapper()).thenReturn(construct);
		when(engine.createSelectAsConstructWrapper()).thenReturn(selectAsConstruct);

		WrapperManager manager = WrapperManager.getInstance();
		assertSame(raw, manager.getRawWrapper(engine, "query"));
		assertSame(select, manager.getSWrapper(engine, "query"));
		assertSame(construct, manager.getCWrapper(engine, "query"));
		assertSame(selectAsConstruct, manager.getChWrapper(engine, "query"));

		// each supplied wrapper is given the engine and the query and then runs
		verify(raw).setEngine(engine);
		verify(raw).setQuery("query");
		verify(raw).execute();
		verify(select).execute();
		verify(construct).execute();
		verify(selectAsConstruct).execute();
	}

	/**
	 * A query structure runs as the text that the interpreter of the engine
	 * composes, and a deferred read only prepares it.
	 */
	@Test
	void aQueryStructureRunsAsTheQueryThatItsEngineComposes() throws Exception {
		IDatabaseEngine engine = untrackedEngine();
		IRawSelectWrapper raw = mock(IRawSelectWrapper.class);
		IQueryInterpreter interpreter = mock(IQueryInterpreter.class);
		SelectQueryStruct qs = query();
		when(engine.createRawSelectWrapper(qs)).thenReturn(raw);
		when(engine.getQueryInterpreter()).thenReturn(interpreter);
		when(interpreter.composeQuery()).thenReturn("composed query");

		WrapperManager manager = WrapperManager.getInstance();
		assertSame(raw, manager.getRawWrapper(engine, qs, true));
		verify(interpreter).setQueryStruct(qs);
		verify(raw).setEngine(engine);
		verify(raw).setQuery("composed query");
		verify(raw, never()).execute();

		// the call that is not deferred runs the wrapper
		assertSame(raw, manager.getRawWrapper(engine, qs));
		verify(raw).execute();
	}

	/**
	 * A query that has no text before it runs is tracked with the text that its
	 * wrapper has after the run.
	 */
	@Test
	void aQueryWithNoTextUntilItRunsIsTrackedByTheTextOfItsWrapper() throws Exception {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		IRawSelectWrapper raw = mock(IRawSelectWrapper.class);
		SelectQueryStruct qs = query();
		when(engine.getEngineId()).thenReturn("graph");
		when(engine.createRawSelectWrapper(qs)).thenReturn(raw);
		// this interpreter composes no text, as the one of a graph database does
		when(engine.getQueryInterpreter()).thenReturn(mock(IQueryInterpreter.class));
		when(raw.getQuery()).thenReturn("traversal");

		try (var trackers = mockConstruction(UserQueryTrackingThread.class)) {
			WrapperManager.getInstance().getRawWrapper(engine, qs);
			verify(trackers.constructed().getFirst()).setQuery("traversal");
		}
	}

	/**
	 * A read that an engine does not support is refused, and the error names the
	 * class of the engine.
	 */
	@Test
	void aReadThatTheEngineDoesNotSupportIsRefusedByName() {
		// the mock runs the default methods of the interface, which support no read
		IDatabaseEngine engine = mock(IDatabaseEngine.class, CALLS_REAL_METHODS);
		doReturn("test_" + Constants.OWL_ENGINE_SUFFIX).when(engine).getEngineId();

		WrapperManager manager = WrapperManager.getInstance();
		for (Executable read : List.<Executable>of(() -> manager.getRawWrapper(engine, "query"),
				() -> manager.getRawWrapper(engine, query()), () -> manager.getSWrapper(engine, "query"),
				() -> manager.getCWrapper(engine, "query"), () -> manager.getChWrapper(engine, "query"))) {
			String message = assertThrows(UnsupportedOperationException.class, read).getMessage();
			assertTrue(message.contains(engine.getClass().getName()), message);
		}
	}

	/**
	 * A deferred prepared read uses no connection until it runs, and each run and
	 * count is tracked once with SQL that has no values in it.
	 */
	@Test
	void deferredReadsCountAndResetTrackTemplatesOnlyWhenExecuted() throws Exception {
		try (var db = new JdbcTestDatabase(); var trackers = mockConstruction(UserQueryTrackingThread.class)) {
			db.execute("CREATE TABLE ITEMS (V VARCHAR)", "INSERT INTO ITEMS VALUES ('O''Brien')");
			when(db.engine.isBasic()).thenReturn(true);
			when(db.engine.getEngineId()).thenReturn("catalog-tracking-test");
			when(db.engine.getDatabaseZoneId()).thenReturn(ZoneOffset.UTC);
			try (var wrapper = WrapperManager.getInstance().getPreparedWrapper(db.engine, query(), true, 2)) {
				assertInstanceOf(RawPreparedRDBMSSelectWrapper.class, wrapper);
				verify(db.engine, never()).getConnection();
				assertTrue(trackers.constructed().isEmpty());
				wrapper.execute();
				assertEquals(1, wrapper.getNumRows());
				assertEquals(1, wrapper.getNumRows()); // Cached counts are not separate queries.
				assertEquals("O'Brien", wrapper.next().getValues()[0]);
				wrapper.reset();
				// the first run, the count and the run after the reset
				assertEquals(3, trackers.constructed().size());
				for (var tracker : trackers.constructed()) {
					verify(tracker).setQuery(argThat(sql -> sql.contains("?") && !sql.contains("O'Brien")));
					verify(tracker).setStartTimeNow();
					verify(tracker).setEndTimeNow();
					verify(tracker, never()).setFailed();
					verify(tracker, timeout(1000)).run();
				}
			}
		}
	}

	/**
	 * A failure while a query is prepared or its rows are counted is tracked as
	 * failed, and the open transaction is rolled back.
	 *
	 * @param stage the step that fails: prepare or count
	 * @throws Exception if the test database fails
	 */
	@ParameterizedTest
	@ValueSource(strings = { "prepare", "count" })
	void failuresAreTrackedAndReleaseReadResources(String stage) throws Exception {
		try (var db = new JdbcTestDatabase(); var trackers = mockConstruction(UserQueryTrackingThread.class)) {
			db.execute("CREATE TABLE ITEMS (V VARCHAR)");
			when(db.engine.isBasic()).thenReturn(true);
			when(db.engine.getEngineId()).thenReturn("catalog-tracking-test");
			// turns off auto commit, so a read opens a transaction
			db.manual();
			if (stage.equals("prepare")) {
				doThrow(new SQLException("prepare failed")).when(db.connection).prepareStatement(anyString());
				assertThrows(SQLException.class,
						() -> WrapperManager.getInstance().getPreparedWrapper(db.engine, query()));
			} else {
				try (var wrapper = WrapperManager.getInstance().getPreparedWrapper(db.engine, query())) {
					assertInstanceOf(RawPreparedRDBMSSelectWrapper.class, wrapper);
					doThrow(new SQLException("count failed")).when(db.connection)
							.prepareStatement(startsWith("SELECT COUNT"));
					assertThrows(IllegalArgumentException.class, wrapper::getNumRows);
				}
			}
			// the last tracker belongs to the statement that failed
			verify(trackers.constructed().getLast()).setFailed();
			verify(trackers.constructed().getLast()).setEndTimeNow();
			verify(db.connection, atLeastOnce()).rollback();
		}
	}

	/**
	 * The queries of the databases that the platform uses itself are not tracked,
	 * and neither are those of an engine without an id.
	 *
	 * @param engineId the id of the engine, or null
	 * @throws Exception if the test database fails
	 */
	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { Constants.SECURITY_DB, Constants.USER_TRACKING_DB, "test_" + Constants.OWL_ENGINE_SUFFIX,
			"test_" + Constants.RDBMS_INSIGHTS_ENGINE_SUFFIX })
	void internalQueriesDoNotCreateTrackingLoops(String engineId) throws Exception {
		try (var db = new JdbcTestDatabase(); var trackers = mockConstruction(UserQueryTrackingThread.class)) {
			when(db.engine.getEngineId()).thenReturn(engineId);
			assertNull(WrapperManager.preparedQueryTracker(db.engine, "SELECT ?"));
			assertTrue(trackers.constructed().isEmpty());
		}
	}

	/**
	 * A query that cannot be compiled to a prepared statement is refused before a
	 * connection is taken.
	 */
	@Test
	void unsupportedStructuresFailBeforeAcquiringAConnection() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SelectQueryStruct invalid = query();
			invalid.addSelector(new QueryOpaqueSelector());
			assertThrows(IllegalArgumentException.class,
					() -> WrapperManager.getInstance().getPreparedWrapper(db.engine, invalid));
			verify(db.engine, never()).getConnection();
		}
	}

	/**
	 * A failure to save the tracking of a query is not thrown to the reader, and a
	 * query without a tracker is accepted.
	 */
	@Test
	void trackingCompletionFailureDoesNotDiscardASuccessfulRead() throws Exception {
		var tracker = mock(UserQueryTrackingThread.class);
		doThrow(new IllegalStateException("tracking unavailable")).when(tracker).setEndTimeNow();
		assertDoesNotThrow(() -> WrapperManager.finishPreparedQueryTracking(tracker));
		assertDoesNotThrow(() -> WrapperManager.finishPreparedQueryTracking(null));
	}
}
