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
package prerna.reactor.scheduler;

import java.sql.Connection;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Brings a scheduler database started on a release from before the run history
 * kept a result and a job name on each row, or before SMSS_JOB_RECIPES lost its
 * UI_STATE column, to the tables {@link SchedulerOwlCreator} declares:
 * <ul>
 * <li>The runs kept with no result take one from what they do keep, in a stage
 * of startup before it serves requests ({@link #fillRunResults(Connection)}): a
 * run marked a success succeeded, a run with a failed step failed, and any
 * other run is one the scheduler endpoint failed, as SUCCESS was false only for
 * a run the endpoint did not answer with success before runs kept their
 * steps.</li>
 * <li>SMSS_JOB_RECIPES drops UI_STATE when it has it, as startup makes the
 * tables
 * ({@link #dropUiStateColumn(IRDBMSEngine, AbstractSqlQueryUtil, List)}), and
 * an OWL that still describes the column is made again.</li>
 * <li>The runs kept with no job name take the name of their job when the job
 * exists, on a virtual thread that starts once startup has added the Quartz
 * keys, so startup does not wait for it
 * ({@link #fillRunJobNamesInBackground(IRDBMSEngine)}). Each job's rows are
 * named in a commit of their own that first locks the job's SMSS_JOB_RECIPES
 * row, as recording a run does, so the two take turns. The runs of a job
 * deleted before keep no name.</li>
 * </ul>
 * The fills change only the rows with nothing in the column, so servers that
 * start together, and a later start after a stop, finish the rows left.
 *
 * @deprecated 2026-12-09. Serves scheduler databases started on releases from
 *             before SMSS_AUDIT_TRAIL kept EXECUTION_RESULT and JOB_NAME on
 *             each row, and before SMSS_JOB_RECIPES lost UI_STATE. Remove it,
 *             with its calls in {@link SchedulerDatabaseUtility} and
 *             {@link SchedulerOwlCreator}, once no such database is left.
 */
@Deprecated
final class SchedulerRunColumnsAndUiStateMigration {

	private static final Logger classLogger = LogManager.getLogger(SchedulerRunColumnsAndUiStateMigration.class);

	private static final String THREAD_NAME = "scheduler-run-job-name-migration";

	/** The SMSS_JOB_RECIPES column that a release from before kept. */
	@Deprecated
	static final String UI_STATE = "UI_STATE";

	// before a run kept its steps, SUCCESS was false only for a run the scheduler
	// endpoint did not answer with success
	private static final String FILL_RUN_RESULT_QUERY = """
			UPDATE SMSS_AUDIT_TRAIL SET EXECUTION_RESULT = \
			CASE WHEN SUCCESS = ? THEN 'SUCCESS' \
			WHEN FAILED_STEP_COUNT > 0 THEN 'FAILED' \
			ELSE 'ENDPOINT_ERROR' END \
			WHERE EXECUTION_RESULT IS NULL""";

	// the jobs that exist and have runs kept with no job name
	private static final String JOBS_WITH_UNNAMED_RUNS_QUERY = """
			SELECT DISTINCT SMSS_JOB_RECIPES.JOB_ID FROM SMSS_JOB_RECIPES \
			WHERE EXISTS (SELECT 1 FROM SMSS_AUDIT_TRAIL \
			WHERE SMSS_AUDIT_TRAIL.JOB_ID = SMSS_JOB_RECIPES.JOB_ID \
			AND SMSS_AUDIT_TRAIL.JOB_NAME IS NULL)""";
	// an update that changes nothing and locks the job's row until the commit, as
	// recording a run of the job does first
	private static final String LOCK_JOB_RECIPE_QUERY = "UPDATE SMSS_JOB_RECIPES SET JOB_NAME = JOB_NAME WHERE JOB_ID = ?";
	private static final String SELECT_JOB_NAME_QUERY = "SELECT JOB_NAME FROM SMSS_JOB_RECIPES WHERE JOB_ID = ?";
	private static final String FILL_RUN_JOB_NAME_QUERY = """
			UPDATE SMSS_AUDIT_TRAIL SET JOB_NAME = ? \
			WHERE JOB_ID = ? AND JOB_NAME IS NULL""";

	private SchedulerRunColumnsAndUiStateMigration() {

	}

	/**
	 * Gives every run in SMSS_AUDIT_TRAIL that keeps no result one, from what the
	 * run does keep: a run marked a success succeeded, a run with a failed step
	 * failed, and any other run is one the scheduler endpoint failed.
	 *
	 * @param conn the connection of the startup stage this runs in
	 * @throws Exception when the runs cannot be updated
	 */
	@Deprecated
	static void fillRunResults(Connection conn) throws Exception {
		int filled = QueryExecutionUtility.executeUpdate(conn, FILL_RUN_RESULT_QUERY,
				statement -> statement.setBoolean(1, true));
		if (filled > 0) {
			classLogger.info("Filled the result of {} runs in SMSS_AUDIT_TRAIL", filled);
		}
	}

	/**
	 * Drops UI_STATE from SMSS_JOB_RECIPES when the table has it.
	 *
	 * @param schedulerDb   the scheduler database
	 * @param queryUtil     the scheduler database's query util
	 * @param recipeColumns the columns SMSS_JOB_RECIPES has, upper case
	 * @throws Exception when the column cannot be dropped
	 */
	@Deprecated
	static void dropUiStateColumn(IRDBMSEngine schedulerDb, AbstractSqlQueryUtil queryUtil, List<String> recipeColumns)
			throws Exception {
		if (recipeColumns.contains(UI_STATE)) {
			String sql = queryUtil.alterTableDropColumn(SchedulerConstants.SMSS_JOB_RECIPES, UI_STATE);
			classLogger.info("Running sql: {}", sql);
			schedulerDb.insertData(sql);
		}
	}

	/**
	 * Starts naming the runs kept with no job name
	 * ({@link #fillRunJobNames(IRDBMSEngine)}) on a virtual thread, so startup does
	 * not wait for it.
	 *
	 * @param schedulerDb the scheduler database
	 */
	@Deprecated
	static void fillRunJobNamesInBackground(IRDBMSEngine schedulerDb) {
		Thread.ofVirtual().name(THREAD_NAME).start(() -> fillRunJobNames(schedulerDb));
	}

	/**
	 * Gives the runs kept with no job name the name of their job, for the jobs that
	 * exist. Each job's rows are named in a commit of their own that first locks
	 * the job's SMSS_JOB_RECIPES row, as recording a run of the job does, so the
	 * two take turns and neither waits on the other's rows. A job whose rows cannot
	 * be named is logged and the next start tries it again; the runs of a deleted
	 * job keep no name.
	 *
	 * @param schedulerDb the scheduler database
	 * @return how many runs were named
	 */
	@Deprecated
	static int fillRunJobNames(IRDBMSEngine schedulerDb) {
		List<String> jobIds;
		try {
			jobIds = QueryExecutionUtility.queryList(schedulerDb, JOBS_WITH_UNNAMED_RUNS_QUERY,
					QueryExecutionUtility.NO_PARAMETERS, result -> result.getString(1));
		} catch (Exception e) {
			classLogger.warn("Unable to read the jobs whose runs keep no job name", e);
			return 0;
		}
		if (jobIds.isEmpty()) {
			return 0;
		}
		classLogger.info("Filling the job name of the runs of {} jobs", jobIds.size());
		int named = 0;
		for (String jobId : jobIds) {
			try {
				named += QueryExecutionUtility.write(schedulerDb, conn -> nameRunsOfJob(conn, jobId));
			} catch (Exception e) {
				classLogger.warn("Unable to fill the job name of the runs of job '{}'", jobId, e);
			}
		}
		classLogger.info("Filled the job name of {} runs", named);
		return named;
	}

	/**
	 * Gives the runs of one job kept with no job name the job's name, in the
	 * caller's transaction, once the job's SMSS_JOB_RECIPES row is locked.
	 *
	 * @param conn  the connection whose transaction the caller owns
	 * @param jobId the job's id
	 * @return how many runs were named; 0 when the job has no row
	 * @throws Exception when the rows cannot be locked, read or updated
	 */
	@Deprecated
	private static int nameRunsOfJob(Connection conn, String jobId) throws Exception {
		QueryExecutionUtility.executeUpdate(conn, LOCK_JOB_RECIPE_QUERY, statement -> statement.setString(1, jobId));
		String jobName = QueryExecutionUtility.queryOne(conn, SELECT_JOB_NAME_QUERY,
				statement -> statement.setString(1, jobId), result -> result.getString(1));
		if (jobName == null) {
			return 0;
		}
		return QueryExecutionUtility.executeUpdate(conn, FILL_RUN_JOB_NAME_QUERY, statement -> {
			statement.setString(1, jobName);
			statement.setString(2, jobId);
		});
	}
}
