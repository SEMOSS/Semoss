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

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngineWrapper;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.om.ThreadStore;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.sql.ParameterizedSqlInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.usertracking.UserQueryTrackingThread;
import prerna.util.Constants;
import prerna.util.SystemDefaultEngines;

/**
 * Runs queries on database engines and hands back the wrapper that iterates
 * over the results. The engine creates the wrapper, since it knows the types
 * its queries return ({@link IDatabaseEngine#createRawSelectWrapper()}). This
 * class sets the engine and the query on it, runs it, and records the query for
 * user tracking.
 * <p>
 * The caller of every method closes the wrapper it gets. When a query fails,
 * this class closes the wrapper and throws, so the caller has nothing to close.
 */
public final class WrapperManager {

	private static final Logger classLogger = LogManager.getLogger(WrapperManager.class);
	private static final WrapperManager MANAGER = new WrapperManager();

	/** The platform's own databases, whose queries are not tracked. */
	private static final Set<String> UNTRACKED_DATABASES = findUntrackedDatabases();

	/**
	 * Creates the one manager. Callers get it from {@link #getInstance()}.
	 */
	private WrapperManager() {

	}

	/**
	 * Gets the manager, which every caller shares.
	 *
	 * @return the manager
	 */
	public static WrapperManager getInstance() {
		return MANAGER;
	}

	/**
	 * Collects the ids of the platform's own databases, and the id of the database
	 * that holds the metadata of a frame.
	 *
	 * @return the ids
	 */
	private static Set<String> findUntrackedDatabases() {
		Set<String> databases = new HashSet<>(SystemDefaultEngines.getIgnoreDatabaseOwlList());
		databases.add(Constants.OWL_TEMPORAL_ENGINE_META);
		return Set.copyOf(databases);
	}

	/**
	 * Checks whether the queries on an engine are recorded for user tracking. The
	 * platform's own databases, the metadata of an engine and the insights of a
	 * project are not.
	 *
	 * @param engineId the id of the engine, or null when it has none
	 * @return true if the queries are recorded
	 */
	private static boolean isTracked(String engineId) {
		return engineId != null && !UNTRACKED_DATABASES.contains(engineId)
		// the ids of these two kinds of database are made from the id of an engine or
		// project and one of these endings
				&& !engineId.endsWith(Constants.OWL_ENGINE_SUFFIX)
				&& !engineId.endsWith(Constants.RDBMS_INSIGHTS_ENGINE_SUFFIX);
	}

	/**
	 * Compiles structured SQL and executes it in a prepared wrapper with no JDBC
	 * statement timeout. The caller must close the returned wrapper.
	 *
	 * @param engine relational engine supplying the dialect and connections
	 * @param qs     structured SELECT containing the values to bind
	 * @return an executed wrapper exposing the usual rows, headers, and types
	 * @throws Exception if compilation, execution, or result initialization fails
	 */
	public RawPreparedRDBMSSelectWrapper getPreparedWrapper(IRDBMSEngine engine, SelectQueryStruct qs)
			throws Exception {
		return getPreparedWrapper(engine, qs, false, 0);
	}

	/**
	 * Creates a prepared wrapper retaining SQL templates and bindings for data,
	 * count, and reset. Deferred execution acquires no connection until execute is
	 * called; otherwise execution starts immediately. The caller must close the
	 * wrapper after use.
	 *
	 * @param engine         relational engine supplying the dialect and connections
	 * @param qs             structured SELECT containing the values to bind
	 * @param delayExecution true to compile now and execute later
	 * @param timeoutSeconds non-negative timeout for data and count statements;
	 *                       zero disables the JDBC statement timeout
	 * @return a prepared wrapper, executed unless delayExecution is true
	 * @throws Exception if arguments are invalid or compilation/execution fails
	 */
	public RawPreparedRDBMSSelectWrapper getPreparedWrapper(IRDBMSEngine engine, SelectQueryStruct qs,
			boolean delayExecution, int timeoutSeconds) throws Exception {
		var compiled = new ParameterizedSqlInterpreter(engine).compile(qs);
		var wrapper = RawPreparedRDBMSSelectWrapper.prepareParameterized(engine, compiled, timeoutSeconds);
		// a delayed wrapper is compiled already, and the caller runs it
		if (!delayExecution) {
			wrapper.execute();
		}
		return wrapper;
	}

	/**
	 * Creates the tracker that records one run of a prepared query. The wrapper
	 * asks for it when the query runs, so a reset and a delayed read are recorded
	 * too, each with its own time.
	 *
	 * @param engine   the engine that the query runs on
	 * @param template the SQL with a question mark for each value, so the values
	 *                 are not recorded
	 * @return the tracker, or null when the queries of the engine are not recorded
	 */
	static UserQueryTrackingThread preparedQueryTracker(IDatabaseEngine engine, String template) {
		String engineId = engine.getEngineId();
		if (!isTracked(engineId)) {
			return null;
		}
		var tracker = new UserQueryTrackingThread(ThreadStore.getUser(), engineId);
		tracker.setQuery(template);
		return tracker;
	}

	/**
	 * Saves the record of a prepared query that ended. The record is saved on its
	 * own thread. A failure to start that is only logged, because the query itself
	 * is done.
	 *
	 * @param tracker the tracker, or null when the query is not recorded
	 */
	static void finishPreparedQueryTracking(UserQueryTrackingThread tracker) {
		if (tracker != null) {
			try {
				tracker.setEndTimeNow();
				Thread.ofVirtual().start(tracker);
			} catch (RuntimeException failure) {
				classLogger.warn("Unable to finish prepared query tracking", failure);
			}
		}
	}

	/**
	 * Runs a structured query on an engine. The caller must close the wrapper.
	 *
	 * @param engine the engine to read
	 * @param qs     the query
	 * @return the wrapper that iterates over the rows
	 * @throws Exception if the query cannot be composed or cannot run
	 */
	public IRawSelectWrapper getRawWrapper(IDatabaseEngine engine, SelectQueryStruct qs) throws Exception {
		return getRawWrapper(engine, qs, false);
	}

	/**
	 * Composes a structured query for an engine, and runs it unless the caller runs
	 * it later. The caller must close the wrapper.
	 *
	 * @param engine              the engine to read
	 * @param qs                  the query
	 * @param delayExecIfPossible true to leave {@link IRawSelectWrapper#execute()}
	 *                            to the caller
	 * @return the wrapper that iterates over the rows
	 * @throws Exception if the query cannot be composed or cannot run
	 */
	public IRawSelectWrapper getRawWrapper(IDatabaseEngine engine, SelectQueryStruct qs, boolean delayExecIfPossible)
			throws Exception {
		// the query is composed inside prepareWrapper, which closes the wrapper when
		// that fails
		return prepareWrapper(engine, engine.createRawSelectWrapper(qs), () -> {
			IQueryInterpreter interpreter = engine.getQueryInterpreter();
			interpreter.setQueryStruct(qs);
			return interpreter.composeQuery();
		}, delayExecIfPossible);
	}

	/**
	 * Runs a query on an engine. The caller must close the wrapper.
	 *
	 * @param engine the engine to read
	 * @param query  the query, in the language of the engine
	 * @return the wrapper that iterates over the rows
	 * @throws Exception if the query cannot run
	 */
	public IRawSelectWrapper getRawWrapper(IDatabaseEngine engine, String query) throws Exception {
		return prepareWrapper(engine, engine.createRawSelectWrapper(), () -> query, false);
	}

	/**
	 * Gives a wrapper its engine and query and runs it, and records the query for
	 * user tracking. The wrapper is closed when any of this fails.
	 *
	 * @param engine         the engine to read
	 * @param wrapper        the wrapper that the engine created
	 * @param composeQuery   composes the text of the query
	 * @param delayExecution true to leave the wrapper for the caller to run
	 * @return the wrapper
	 * @throws Exception if the query cannot be composed or cannot run
	 */
	private static IRawSelectWrapper prepareWrapper(IDatabaseEngine engine, IRawSelectWrapper wrapper,
			Supplier<String> composeQuery, boolean delayExecution) throws Exception {
		String engineId = engine.getEngineId();
		User user = ThreadStore.getUser();
		String userName = User.getSingleLogginName(user);
		boolean tracked = isTracked(engineId);
		// reads of the platform's own databases are only in the debug log
		Level logLevel = tracked ? Level.INFO : Level.DEBUG;
		// a delayed query has no run to record yet
		UserQueryTrackingThread tracker = tracked && !delayExecution ? new UserQueryTrackingThread(user, engineId)
				: null;

		String query = null;
		try {
			query = composeQuery.get();
			wrapper.setEngine(engine);
			wrapper.setQuery(query);
			if (delayExecution) {
				classLogger.log(logLevel, "{} Delayed query execution on {}", userName, engineId);
				return wrapper;
			}

			classLogger.log(logLevel, "{} Running query on {}", userName, engineId);
			long start = System.currentTimeMillis();
			if (tracker != null) {
				tracker.setQuery(query);
				tracker.setStartTimeNow();
			}
			wrapper.execute();
			if (tracker != null) {
				tracker.setEndTimeNow();
				if (query == null) {
					// a graph traversal has its text only after it runs
					tracker.setQuery(wrapper.getQuery());
				}
			}
			classLogger.log(logLevel, "{} Running query on {} finished execution time = {}ms", userName, engineId,
					System.currentTimeMillis() - start);
			return wrapper;
		} catch (Exception e) {
			// the caller gets the failure and no wrapper, so the wrapper is closed here
			if (tracker != null) {
				tracker.setFailed();
			}
			handleFailedQuery(engine, wrapper, query, e);
			throw e;
		} finally {
			if (tracker != null) {
				// the record is saved whether the query worked or not, on its own thread
				Thread.ofVirtual().start(tracker);
			}
		}
	}

	/**
	 * Logs a query that failed and closes its wrapper, which no caller receives. A
	 * failure to close is only logged, so the caller sees why the query failed.
	 *
	 * @param engine  the engine that the query ran on
	 * @param wrapper the wrapper to close
	 * @param query   the text of the query, or null when it could not be composed
	 * @param failure the reason that the query failed
	 */
	private static void handleFailedQuery(IDatabaseEngine engine, IEngineWrapper wrapper, String query,
			Exception failure) {
		classLogger.error("Failed to run a query on engine {} (database type {}). Query = {}", engine.getEngineId(),
				engine.getDatabaseType(), query, failure);
		try {
			wrapper.close();
		} catch (IOException | RuntimeException e) {
			classLogger.error("Failed to close {} after its query failed on engine {}",
					wrapper.getClass().getSimpleName(), engine.getEngineId(), e);
		}
	}

	/**
	 * Runs a select query and reads its rows as statements. The caller must close
	 * the wrapper.
	 *
	 * @param engine the engine to read
	 * @param query  the query, in the language of the engine
	 * @return the wrapper that iterates over the statements
	 * @throws UnsupportedOperationException if the engine cannot be read this way
	 * @deprecated use {@link #getRawWrapper(IDatabaseEngine, String)}
	 */
	@Deprecated
	public ISelectWrapper getSWrapper(IDatabaseEngine engine, String query) {
		return runWrapper(engine, engine.createSelectWrapper(), query);
	}

	/**
	 * Runs a construct query and reads its subjects, predicates and objects. The
	 * caller must close the wrapper.
	 *
	 * @param engine the engine to read
	 * @param query  the query, in the language of the engine
	 * @return the wrapper that iterates over the statements
	 * @throws UnsupportedOperationException if the engine cannot be read this way
	 * @deprecated the platform does not use construct queries, and nothing replaces
	 *             this method
	 */
	@Deprecated
	public IConstructWrapper getCWrapper(IDatabaseEngine engine, String query) {
		return runWrapper(engine, engine.createConstructWrapper(), query);
	}

	/**
	 * Runs a select query and reads its rows as subjects, predicates and objects.
	 * The caller must close the wrapper.
	 *
	 * @param engine the engine to read
	 * @param query  the query, in the language of the engine
	 * @return the wrapper that iterates over the statements
	 * @throws UnsupportedOperationException if the engine cannot be read this way
	 * @deprecated use {@link #getRawWrapper(IDatabaseEngine, String)}
	 */
	@Deprecated
	public IConstructWrapper getChWrapper(IDatabaseEngine engine, String query) {
		return runWrapper(engine, engine.createSelectAsConstructWrapper(), query);
	}

	/**
	 * Gives a wrapper its engine and query and runs it. The wrapper is closed when
	 * the query fails.
	 *
	 * @param <T>     the type of the wrapper
	 * @param engine  the engine to read
	 * @param wrapper the wrapper that the engine created
	 * @param query   the query, in the language of the engine
	 * @return the wrapper
	 * @throws RuntimeException if the query cannot run
	 */
	private static <T extends IEngineWrapper> T runWrapper(IDatabaseEngine engine, T wrapper, String query) {
		wrapper.setEngine(engine);
		wrapper.setQuery(query);
		try {
			wrapper.execute();
			return wrapper;
		} catch (RuntimeException e) {
			handleFailedQuery(engine, wrapper, query, e);
			throw e;
		} catch (Exception e) {
			handleFailedQuery(engine, wrapper, query, e);
			// the methods that call this declare no exception, so a checked one is wrapped
			throw new IllegalArgumentException("Unable to run the query. Detailed message = " + e.getMessage(), e);
		}
	}

}
