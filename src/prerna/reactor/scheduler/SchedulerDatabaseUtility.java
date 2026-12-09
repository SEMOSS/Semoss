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

import static prerna.reactor.scheduler.SchedulerConstants.BIGINT;
import static prerna.reactor.scheduler.SchedulerConstants.BLOB_DATA;
import static prerna.reactor.scheduler.SchedulerConstants.BOOL_PROP_1;
import static prerna.reactor.scheduler.SchedulerConstants.BOOL_PROP_2;
import static prerna.reactor.scheduler.SchedulerConstants.CALENDAR;
import static prerna.reactor.scheduler.SchedulerConstants.CALENDAR_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.CHECKIN_INTERVAL;
import static prerna.reactor.scheduler.SchedulerConstants.COLLABORATION_ROUTINES_GROUP;
import static prerna.reactor.scheduler.SchedulerConstants.CRON_EXPRESSION;
import static prerna.reactor.scheduler.SchedulerConstants.CRON_TIMEZONE;
import static prerna.reactor.scheduler.SchedulerConstants.DEC_PROP_1;
import static prerna.reactor.scheduler.SchedulerConstants.DEC_PROP_2;
import static prerna.reactor.scheduler.SchedulerConstants.DESCRIPTION;
import static prerna.reactor.scheduler.SchedulerConstants.END_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.ENTRY_ID;
import static prerna.reactor.scheduler.SchedulerConstants.ERROR_MESSAGE;
import static prerna.reactor.scheduler.SchedulerConstants.EXECUTION_DELTA;
import static prerna.reactor.scheduler.SchedulerConstants.EXECUTION_DUE;
import static prerna.reactor.scheduler.SchedulerConstants.EXECUTION_END;
import static prerna.reactor.scheduler.SchedulerConstants.EXECUTION_RESULT;
import static prerna.reactor.scheduler.SchedulerConstants.EXECUTION_START;
import static prerna.reactor.scheduler.SchedulerConstants.EXECUTION_TRIGGER;
import static prerna.reactor.scheduler.SchedulerConstants.EXEC_ID;
import static prerna.reactor.scheduler.SchedulerConstants.FAILED_STEP_COUNT;
import static prerna.reactor.scheduler.SchedulerConstants.FIRED_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.INSTANCE_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.INT_PROP_1;
import static prerna.reactor.scheduler.SchedulerConstants.INT_PROP_2;
import static prerna.reactor.scheduler.SchedulerConstants.IS_DURABLE;
import static prerna.reactor.scheduler.SchedulerConstants.IS_LATEST;
import static prerna.reactor.scheduler.SchedulerConstants.IS_NONCONCURRENT;
import static prerna.reactor.scheduler.SchedulerConstants.IS_UPDATE_DATA;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_CATEGORY;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_CLASS_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_DATA;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_GROUP;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_ID;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_TAG;
import static prerna.reactor.scheduler.SchedulerConstants.JOB_TAGS;
import static prerna.reactor.scheduler.SchedulerConstants.LAST_CHECKIN_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.LOCK_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.MAX_WAIT_MINUTES;
import static prerna.reactor.scheduler.SchedulerConstants.LONG_PROP_1;
import static prerna.reactor.scheduler.SchedulerConstants.LONG_PROP_2;
import static prerna.reactor.scheduler.SchedulerConstants.MISFIRE_INSTR;
import static prerna.reactor.scheduler.SchedulerConstants.NEXT_FIRE_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.NOT_NULL;
import static prerna.reactor.scheduler.SchedulerConstants.NUMERIC_13_4;
import static prerna.reactor.scheduler.SchedulerConstants.PIXEL_RECIPE;
import static prerna.reactor.scheduler.SchedulerConstants.PIXEL_RECIPE_PARAMETERS;
import static prerna.reactor.scheduler.SchedulerConstants.PREV_FIRE_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.PRIORITY;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_BLOB_TRIGGERS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_CALENDARS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_CRON_TRIGGERS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_FIRED_TRIGGERS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_JOB_DETAILS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_LOCKS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_PAUSED_TRIGGER_GRPS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_SCHEDULER_STATE;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_SIMPLE_TRIGGERS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_SIMPROP_TRIGGERS;
import static prerna.reactor.scheduler.SchedulerConstants.QRTZ_TRIGGERS;
import static prerna.reactor.scheduler.SchedulerConstants.REPEAT_COUNT;
import static prerna.reactor.scheduler.SchedulerConstants.REPEAT_INTERVAL;
import static prerna.reactor.scheduler.SchedulerConstants.REQUESTED_BY;
import static prerna.reactor.scheduler.SchedulerConstants.REQUESTED_BY_TYPE;
import static prerna.reactor.scheduler.SchedulerConstants.REQUESTS_RECOVERY;
import static prerna.reactor.scheduler.SchedulerConstants.SCHEDULER_OUTPUT;
import static prerna.reactor.scheduler.SchedulerConstants.SCHED_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.SCHED_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.SKIPPED_COUNT;
import static prerna.reactor.scheduler.SchedulerConstants.SKIP_REASON;
import static prerna.reactor.scheduler.SchedulerConstants.SMALLINT;
import static prerna.reactor.scheduler.SchedulerConstants.SMSS_AUDIT_TRAIL;
import static prerna.reactor.scheduler.SchedulerConstants.SMSS_EXECUTION;
import static prerna.reactor.scheduler.SchedulerConstants.SMSS_JOB_RECIPES;
import static prerna.reactor.scheduler.SchedulerConstants.SMSS_JOB_TAGS;
import static prerna.reactor.scheduler.SchedulerConstants.START_TIME;
import static prerna.reactor.scheduler.SchedulerConstants.STATE;
import static prerna.reactor.scheduler.SchedulerConstants.STEP_COUNT;
import static prerna.reactor.scheduler.SchedulerConstants.STR_PROP_1;
import static prerna.reactor.scheduler.SchedulerConstants.STR_PROP_2;
import static prerna.reactor.scheduler.SchedulerConstants.STR_PROP_3;
import static prerna.reactor.scheduler.SchedulerConstants.SUCCESS;
import static prerna.reactor.scheduler.SchedulerConstants.TIMES_TRIGGERED;
import static prerna.reactor.scheduler.SchedulerConstants.TIME_ZONE_ID;
import static prerna.reactor.scheduler.SchedulerConstants.TRIGGER_GROUP;
import static prerna.reactor.scheduler.SchedulerConstants.TRIGGER_NAME;
import static prerna.reactor.scheduler.SchedulerConstants.TRIGGER_ON_LOAD;
import static prerna.reactor.scheduler.SchedulerConstants.TRIGGER_STATE;
import static prerna.reactor.scheduler.SchedulerConstants.TRIGGER_TYPE;
import static prerna.reactor.scheduler.SchedulerConstants.USER_ID;
import static prerna.reactor.scheduler.SchedulerConstants.USER_TYPE;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_120;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_16;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_200;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_2000;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_250;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_255;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_40;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_512;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_8;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_80;
import static prerna.reactor.scheduler.SchedulerConstants.VARCHAR_95;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.quartz.CronExpression;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.impl.matchers.GroupMatcher;

import prerna.auth.utils.RowsWithNoLoginTypeBackfill;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IRDBMSEngine;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * Provides scheduler persistence and Quartz lifecycle operations backed by the
 * SEMOSS scheduler database.
 *
 * <p>
 * Callers use this utility for parameterized recipe, tag, execution, and audit
 * operations. The logical database schema remains owned by
 * {@link SchedulerOwlCreator}.
 */
public class SchedulerDatabaseUtility {

	private static final Logger classLogger = LogManager.getLogger(SchedulerDatabaseUtility.class);
	public static final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();

	// keys of a listed job: when it last ran and when it runs next, as ISO
	// instants, how its last run went, since when a run of it is going, and the
	// state of its cron trigger
	private static final String LAST_RUN_AT = "lastRunAt";
	private static final String NEXT_RUN_AT = "nextRunAt";
	private static final String LAST_RUN_RESULT = "lastRunResult";
	private static final String LAST_RUN_DURATION_MS = "lastRunDurationMs";
	private static final String LAST_RUN_ERROR = "lastRunError";
	private static final String RUNNING_SINCE = "runningSince";
	private static final String TRIGGER_STATE_KEY = "triggerState";

	// the column of a listed job that holds when its oldest run still going started
	private static final String RUNNING_SINCE_COLUMN = "RUNNING_SINCE";

	// keys of a row of the run history page: the job and whether it is deleted,
	// when the run was due, started and ended as ISO instants, how long it took,
	// how it ended, what started it and who asked for it, what its pixel's steps
	// did, for run times a schedule dropped how many and why, and what the run
	// returned
	private static final String RUN_JOB_ID = "jobId";
	private static final String RUN_JOB_NAME = "jobName";
	private static final String RUN_JOB_GROUP = "jobGroup";
	private static final String RUN_JOB_DELETED = "jobDeleted";
	private static final String RUN_DUE_AT = "dueAt";
	private static final String RUN_STARTED_AT = "startedAt";
	private static final String RUN_ENDED_AT = "endedAt";
	private static final String RUN_DURATION_MS = "durationMs";
	private static final String RUN_RESULT = "result";
	private static final String RUN_TRIGGER = "trigger";
	private static final String RUN_REQUESTER_ID = "requesterId";
	private static final String RUN_REQUESTER_TYPE = "requesterType";
	private static final String RUN_STEP_COUNT = "stepCount";
	private static final String RUN_FAILED_STEP_COUNT = "failedStepCount";
	private static final String RUN_ERROR_MESSAGE = "errorMessage";
	private static final String RUN_SKIPPED_COUNT = "skippedCount";
	private static final String RUN_SKIP_REASON = "skipReason";
	private static final String RUN_OUTPUT = "output";

	// the column of a run history row that holds the id of its job's
	// SMSS_JOB_RECIPES row, which is null when the job is deleted
	private static final String SAVED_JOB_ID_COLUMN = "SAVED_JOB_ID";

	// ----------------------------------------------------------------------------
	// SQL queries
	// All non-DDL queries used by this utility live here so the schema interactions
	// can be reviewed in a single place. DDL/migration statements that depend on
	// queryUtil and conditional logic remain inline with their callers.
	// ----------------------------------------------------------------------------

	// SMSS_JOB_RECIPES / job listing - used by createJobQuery to assemble the
	// SELECT shared by retrieveJobsForProject, retrieveUsersJobsForProject,
	// retrieveUsersJobs, retrieveAllJobs and retrieveJobPage. RUNNING_SINCE reads
	// QRTZ_FIRED_TRIGGERS, where Quartz keeps a row for each run while it is going
	// and clears the rows a stopped scheduler left behind
	private static final String BASE_JOB_DETAILS_QUERY = """
			SELECT SMSS_JOB_RECIPES.USER_ID, \
			SMSS_JOB_RECIPES.USER_TYPE, \
			SMSS_JOB_RECIPES.JOB_ID, \
			SMSS_JOB_RECIPES.JOB_NAME, \
			SMSS_JOB_RECIPES.JOB_GROUP, \
			SMSS_JOB_RECIPES.CRON_EXPRESSION, \
			SMSS_JOB_RECIPES.CRON_TIMEZONE, \
			SMSS_JOB_RECIPES.PIXEL_RECIPE, \
			SMSS_JOB_RECIPES.PIXEL_RECIPE_PARAMETERS, \
			SMSS_JOB_RECIPES.TRIGGER_ON_LOAD, \
			SMSS_JOB_RECIPES.MAX_WAIT_MINUTES, \
			QRTZ_TRIGGERS.NEXT_FIRE_TIME, \
			SMSS_AUDIT_TRAIL.EXECUTION_START, \
			SMSS_AUDIT_TRAIL.EXECUTION_DELTA, \
			SMSS_AUDIT_TRAIL.EXECUTION_RESULT, \
			SMSS_AUDIT_TRAIL.ERROR_MESSAGE, \
			QRTZ_TRIGGERS.TRIGGER_STATE, \
			QRTZ_TRIGGERS.MISFIRE_INSTR, \
			QRTZ_JOB_DETAILS.IS_NONCONCURRENT, \
			(SELECT MIN(QRTZ_FIRED_TRIGGERS.FIRED_TIME) FROM QRTZ_FIRED_TRIGGERS \
			WHERE QRTZ_FIRED_TRIGGERS.JOB_NAME = SMSS_JOB_RECIPES.JOB_ID \
			AND QRTZ_FIRED_TRIGGERS.JOB_GROUP = SMSS_JOB_RECIPES.JOB_GROUP \
			AND QRTZ_FIRED_TRIGGERS.STATE = 'EXECUTING') AS RUNNING_SINCE""";

	// QRTZ_TRIGGERS join reads the job's cron trigger only, as a run started now
	// adds a one-time trigger for the same job; QRTZ_JOB_DETAILS join reads whether
	// the job runs one at a time; SMSS_AUDIT_TRAIL join fetches the previous run
	// based on IS_LATEST, which the run times a schedule dropped never take
	private static final String JOIN_JOB_DETAILS_QUERY = """
			LEFT OUTER JOIN QRTZ_TRIGGERS \
			ON SMSS_JOB_RECIPES.JOB_ID = QRTZ_TRIGGERS.JOB_NAME \
			AND SMSS_JOB_RECIPES.JOB_GROUP = QRTZ_TRIGGERS.JOB_GROUP \
			AND QRTZ_TRIGGERS.TRIGGER_TYPE = 'CRON' \
			LEFT OUTER JOIN QRTZ_JOB_DETAILS \
			ON SMSS_JOB_RECIPES.JOB_ID = QRTZ_JOB_DETAILS.JOB_NAME \
			AND SMSS_JOB_RECIPES.JOB_GROUP = QRTZ_JOB_DETAILS.JOB_GROUP \
			LEFT OUTER JOIN SMSS_AUDIT_TRAIL \
			ON SMSS_JOB_RECIPES.JOB_ID = SMSS_AUDIT_TRAIL.JOB_ID \
			AND SMSS_AUDIT_TRAIL.IS_LATEST=? """;

	// SMSS_EXECUTION CRUD
	private static final String INSERT_EXECUTION_QUERY = "INSERT INTO SMSS_EXECUTION (EXEC_ID, JOB_ID, JOB_GROUP) VALUES (?,?,?)";
	private static final String SELECT_EXECUTION_BY_ID_QUERY = "SELECT JOB_ID, JOB_GROUP FROM SMSS_EXECUTION WHERE EXEC_ID = ?";
	private static final String DELETE_EXECUTION_QUERY = "DELETE FROM SMSS_EXECUTION WHERE EXEC_ID = ?";

	// SMSS_AUDIT_TRAIL CRUD
	// an update that changes nothing and locks the job's SMSS_JOB_RECIPES row until
	// the write that records a run commits. Two runs of one job that end together
	// each clear the job's latest run and add theirs; with the row locked they take
	// turns, so the second clears the first's and the job keeps one latest run
	private static final String LOCK_JOB_RECIPE_QUERY = "UPDATE SMSS_JOB_RECIPES SET JOB_NAME = JOB_NAME WHERE JOB_ID = ?";
	// the job's name, which each run row keeps so a run of a job deleted later is
	// still named
	private static final String SELECT_JOB_NAME_QUERY = "SELECT JOB_NAME FROM SMSS_JOB_RECIPES WHERE JOB_ID = ?";
	private static final String CLEAR_AUDIT_TRAIL_LATEST_QUERY = "UPDATE SMSS_AUDIT_TRAIL SET IS_LATEST=? WHERE JOB_ID=?";
	private static final String INSERT_AUDIT_TRAIL_QUERY = """
			INSERT INTO SMSS_AUDIT_TRAIL \
			(JOB_ID, JOB_GROUP, JOB_NAME, EXECUTION_START, EXECUTION_END, EXECUTION_DELTA, SUCCESS, IS_LATEST, \
			SCHEDULER_OUTPUT, EXECUTION_DUE, EXECUTION_TRIGGER, STEP_COUNT, FAILED_STEP_COUNT, ERROR_MESSAGE, \
			EXECUTION_RESULT, REQUESTED_BY, REQUESTED_BY_TYPE) \
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""";
	private static final String INSERT_SKIPPED_RUN_QUERY = """
			INSERT INTO SMSS_AUDIT_TRAIL \
			(JOB_ID, JOB_GROUP, JOB_NAME, EXECUTION_START, EXECUTION_END, IS_LATEST, EXECUTION_DUE, \
			EXECUTION_TRIGGER, EXECUTION_RESULT, SKIPPED_COUNT, SKIP_REASON) \
			VALUES (?,?,?,?,?,?,?,?,?,?,?)""";
	// a row with a skipped count holds run times a schedule dropped, and is no run
	private static final String COUNT_RUNS_GOING_AT_QUERY = """
			SELECT COUNT(*) FROM SMSS_AUDIT_TRAIL \
			WHERE JOB_ID = ? AND JOB_GROUP = ? \
			AND EXECUTION_START <= ? AND EXECUTION_END >= ? \
			AND SKIPPED_COUNT IS NULL""";

	// SMSS_JOB_RECIPES CRUD
	private static final String INSERT_JOB_RECIPES_QUERY = """
			INSERT INTO SMSS_JOB_RECIPES \
			(USER_ID, USER_TYPE, JOB_ID, JOB_NAME, JOB_GROUP, CRON_EXPRESSION, CRON_TIMEZONE, \
			PIXEL_RECIPE, PIXEL_RECIPE_PARAMETERS, JOB_CATEGORY, TRIGGER_ON_LOAD, MAX_WAIT_MINUTES) \
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""";
	private static final String UPDATE_JOB_RECIPES_QUERY = """
			UPDATE SMSS_JOB_RECIPES SET \
			USER_ID = ?, USER_TYPE = ?, JOB_NAME = ?, JOB_GROUP = ?, \
			CRON_EXPRESSION = ?, CRON_TIMEZONE = ?, \
			PIXEL_RECIPE = ?, PIXEL_RECIPE_PARAMETERS = ?, \
			JOB_CATEGORY = ?, TRIGGER_ON_LOAD = ?, MAX_WAIT_MINUTES = ? \
			WHERE JOB_ID = ? AND JOB_GROUP = ?""";
	private static final String DELETE_JOB_RECIPES_QUERY = "DELETE FROM SMSS_JOB_RECIPES WHERE JOB_ID =? AND JOB_GROUP=?";
	private static final String EXISTS_JOB_RECIPES_QUERY = "SELECT COUNT(JOB_ID) FROM SMSS_JOB_RECIPES WHERE JOB_ID =? AND JOB_GROUP=?";
	private static final String SELECT_JOB_CATEGORY_QUERY = "SELECT JOB_CATEGORY FROM SMSS_JOB_RECIPES WHERE JOB_ID = ? AND JOB_GROUP = ?";
	private static final String SELECT_PROJECT_JOB_IDS_QUERY = "SELECT JOB_ID FROM SMSS_JOB_RECIPES WHERE JOB_GROUP=?";
	private static final String DELETE_PROJECT_JOB_RECIPES_QUERY = "DELETE FROM SMSS_JOB_RECIPES WHERE JOB_GROUP=?";
	private static final String SELECT_TRIGGER_ON_LOAD_QUERY = "SELECT * FROM SMSS_JOB_RECIPES WHERE TRIGGER_ON_LOAD=?";

	// SMSS_JOB_TAGS CRUD
	private static final String DELETE_JOB_TAGS_QUERY = "DELETE FROM SMSS_JOB_TAGS WHERE JOB_ID=?";
	private static final String INSERT_JOB_TAGS_QUERY = "INSERT INTO SMSS_JOB_TAGS (JOB_ID, JOB_TAG) VALUES (?,?)";

	// The scheduler page's reads (AdminListScheduledJobs, AdminScheduledJobSummary,
	// AdminSchedulerHistory and AdminSchedulerStats) leave out the jobs of
	// COLLABORATION_ROUTINES_GROUP and their runs; each of these conditions takes
	// that group. A run reads its job's SMSS_JOB_RECIPES row (RUN_JOB), which a
	// deleted job has none of, so a run is named and grouped by its job when the
	// job exists, and else by the name and group the run keeps
	private static final String JOB_IS_NOT_A_ROUTINE = "SMSS_JOB_RECIPES.JOB_GROUP <> ?";
	private static final String RUN_ROWS = """
			 FROM SMSS_AUDIT_TRAIL RUN_ROW \
			LEFT OUTER JOIN SMSS_JOB_RECIPES RUN_JOB ON RUN_JOB.JOB_ID = RUN_ROW.JOB_ID""";
	private static final String RUN_JOB_NAME_SQL = "COALESCE(RUN_JOB.JOB_NAME, RUN_ROW.JOB_NAME)";
	private static final String RUN_JOB_GROUP_SQL = "COALESCE(RUN_JOB.JOB_GROUP, RUN_ROW.JOB_GROUP)";
	private static final String RUN_IS_NOT_A_ROUTINE = RUN_JOB_GROUP_SQL + " <> ?";
	// the rows that started in a window, as the stats and the run history read them
	private static final String RUN_STARTED_SINCE = "RUN_ROW.EXECUTION_START >= ?";

	// AdminSchedulerStats queries - audit-trail aggregation + worst-job streak,
	// each row with its job's name
	private static final String SCHEDULER_AUDIT_STATS_QUERY = "SELECT RUN_ROW.JOB_ID, RUN_ROW.EXECUTION_START, "
			+ "RUN_ROW.EXECUTION_RESULT, RUN_ROW.SKIPPED_COUNT, RUN_ROW.EXECUTION_DELTA, " + RUN_JOB_NAME_SQL
			+ " AS JOB_NAME" + RUN_ROWS + " WHERE " + RUN_STARTED_SINCE + " AND " + RUN_IS_NOT_A_ROUTINE
			+ " ORDER BY RUN_ROW.JOB_ID, RUN_ROW.EXECUTION_START DESC";

	// AdminSchedulerStats queries - current Quartz triggers
	private static final String OVERDUE_TRIGGER_COUNT_QUERY = """
			SELECT COUNT(*) FROM QRTZ_TRIGGERS \
			WHERE NEXT_FIRE_TIME > 0 AND NEXT_FIRE_TIME < ? \
			AND TRIGGER_STATE NOT IN ('PAUSED', 'PAUSED_BLOCKED', 'COMPLETE') \
			AND JOB_GROUP <> ?""";
	private static final String NEXT_SCHEDULED_RUN_QUERY = """
			SELECT MIN(NEXT_FIRE_TIME) FROM QRTZ_TRIGGERS \
			WHERE NEXT_FIRE_TIME > ? \
			AND TRIGGER_STATE NOT IN ('PAUSED', 'PAUSED_BLOCKED', 'COMPLETE') \
			AND JOB_GROUP <> ?""";

	// AdminListScheduledJobs, AdminScheduledJobSummary and AdminSchedulerHistory
	// queries. The database narrows, orders and pages the jobs and the runs. The
	// job conditions read the tables JOIN_JOB_DETAILS_QUERY joins, the job's cron
	// trigger (QRTZ_TRIGGERS) and its last run (SMSS_AUDIT_TRAIL), and give a job
	// the states the scheduler page shows: a trigger neither paused nor in ERROR
	// runs the job; a job with no trigger or an ERROR one, or whose last run did
	// not succeed, needs attention; a fired trigger still EXECUTING is a run going
	private static final String JOB_IS_ACTIVE = """
			(QRTZ_TRIGGERS.TRIGGER_STATE IS NOT NULL AND QRTZ_TRIGGERS.TRIGGER_STATE <> 'ERROR' \
			AND QRTZ_TRIGGERS.TRIGGER_STATE NOT LIKE 'PAUSED%')""";
	private static final String JOB_IS_PAUSED = "QRTZ_TRIGGERS.TRIGGER_STATE LIKE 'PAUSED%'";
	private static final String JOB_NEEDS_ATTENTION = """
			(QRTZ_TRIGGERS.TRIGGER_STATE IS NULL OR QRTZ_TRIGGERS.TRIGGER_STATE = 'ERROR' \
			OR SMSS_AUDIT_TRAIL.EXECUTION_RESULT IN ('FAILED', 'ENDPOINT_ERROR'))""";
	private static final String JOB_IS_RUNNING = """
			EXISTS (SELECT 1 FROM QRTZ_FIRED_TRIGGERS \
			WHERE QRTZ_FIRED_TRIGGERS.JOB_NAME = SMSS_JOB_RECIPES.JOB_ID \
			AND QRTZ_FIRED_TRIGGERS.JOB_GROUP = SMSS_JOB_RECIPES.JOB_GROUP \
			AND QRTZ_FIRED_TRIGGERS.STATE = 'EXECUTING')""";
	// a search matches a job's name, id or project id, or one of its tags, with the
	// LIKE characters in the text escaped by LIKE_ESCAPE; the projects whose name
	// matches are added by group, as the security database holds the names
	private static final String LIKE_ESCAPE = "!";
	private static final String JOB_SEARCH_CONDITION = searchCondition("SMSS_JOB_RECIPES.JOB_NAME",
			"SMSS_JOB_RECIPES.JOB_ID", "SMSS_JOB_RECIPES.JOB_GROUP", "SMSS_JOB_RECIPES.JOB_ID");
	// a search of the run history matches a run of a job that exists as the job
	// list matches the job, and a run of a deleted job by the name and group the
	// run keeps and its job's id
	private static final String RUN_SEARCH_CONDITION = searchCondition(RUN_JOB_NAME_SQL, "RUN_ROW.JOB_ID",
			RUN_JOB_GROUP_SQL, "RUN_JOB.JOB_ID");
	// the most values one IN list holds: Oracle takes no more than 1000, so a
	// longer list is written as several joined by OR
	static final int IN_LIST_SIZE = 1000;
	// when the schedule runs a job next; a job whose schedule is not running, or
	// whose trigger Quartz is firing now, has no time
	private static final String NEXT_RUN_TIME = "CASE WHEN " + JOB_IS_ACTIVE
			+ " AND QRTZ_TRIGGERS.NEXT_FIRE_TIME > 0 THEN QRTZ_TRIGGERS.NEXT_FIRE_TIME END";
	private static final String JOB_NAME_ORDER = "LOWER(SMSS_JOB_RECIPES.JOB_NAME)";
	private static final String JOB_ID_ORDER = "SMSS_JOB_RECIPES.JOB_ID";
	private static final String COUNT_JOBS_QUERY = "SELECT COUNT(*) FROM SMSS_JOB_RECIPES " + JOIN_JOB_DETAILS_QUERY;
	// the jobs with a run going are counted by a COUNT_JOBS_QUERY of their own, as
	// SQL Server takes no subquery, such as the EXISTS of JOB_IS_RUNNING, inside an
	// aggregate
	private static final String JOB_COUNTS_QUERY = "SELECT COUNT(*), SUM(CASE WHEN " + JOB_IS_ACTIVE
			+ " THEN 1 ELSE 0 END), SUM(CASE WHEN " + JOB_IS_PAUSED + " THEN 1 ELSE 0 END), SUM(CASE WHEN "
			+ JOB_NEEDS_ATTENTION + " THEN 1 ELSE 0 END) FROM SMSS_JOB_RECIPES " + JOIN_JOB_DETAILS_QUERY;
	private static final String JOB_GROUP_COUNTS_QUERY = "SELECT JOB_GROUP, COUNT(*) FROM SMSS_JOB_RECIPES WHERE "
			+ "JOB_GROUP <> ? GROUP BY JOB_GROUP";
	// the groups of the jobs and the groups the runs ran in, deleted jobs' runs too
	private static final String JOB_AND_RUN_GROUPS_QUERY = """
			SELECT JOB_GROUP FROM SMSS_JOB_RECIPES WHERE JOB_GROUP <> ? \
			UNION SELECT JOB_GROUP FROM SMSS_AUDIT_TRAIL WHERE JOB_GROUP <> ?""";
	// a row joins the run history as a run ends or as a schedule drops run times
	private static final String HISTORY_UPDATED_AT_QUERY = "SELECT MAX(RUN_ROW.EXECUTION_END)" + RUN_ROWS + " WHERE "
			+ RUN_IS_NOT_A_ROUTINE;
	// the run history page reads the rows, runs and dropped run times, of the jobs
	// that exist and of deleted jobs
	private static final String RUN_PAGE_COLUMNS = """
			RUN_ROW.EXECUTION_DUE, RUN_ROW.EXECUTION_START, RUN_ROW.EXECUTION_END, RUN_ROW.EXECUTION_DELTA, \
			RUN_ROW.EXECUTION_RESULT, RUN_ROW.EXECUTION_TRIGGER, RUN_ROW.REQUESTED_BY, RUN_ROW.REQUESTED_BY_TYPE, \
			RUN_ROW.STEP_COUNT, RUN_ROW.FAILED_STEP_COUNT, RUN_ROW.ERROR_MESSAGE, RUN_ROW.SKIPPED_COUNT, \
			RUN_ROW.SKIP_REASON, RUN_ROW.SCHEDULER_OUTPUT""";
	private static final String RUN_PAGE_QUERY = "SELECT RUN_ROW.JOB_ID, RUN_JOB.JOB_ID AS " + SAVED_JOB_ID_COLUMN
			+ ", " + RUN_JOB_NAME_SQL + " AS JOB_NAME, " + RUN_JOB_GROUP_SQL + " AS JOB_GROUP, " + RUN_PAGE_COLUMNS
			+ RUN_ROWS;
	// the runs of the jobs in a state now, found by the job details query, so a run
	// matches the job states the job list shows; a deleted job is in no state
	private static final String RUN_JOB_IDS_CONDITION = "RUN_ROW.JOB_ID IN (SELECT SMSS_JOB_RECIPES.JOB_ID FROM SMSS_JOB_RECIPES "
			+ JOIN_JOB_DETAILS_QUERY;
	// newest first. Rows that started at the same time go by job, and the rows of
	// one job that started and ended at the same time, such as two runs a database
	// keeps to the second, go by when they were due, how they ended, the run times
	// they dropped and what started them, so every read gives the rows in one order
	// and a page never repeats or skips a row of the page before it
	private static final String RUN_PAGE_ORDER = """
			 ORDER BY RUN_ROW.EXECUTION_START DESC, RUN_ROW.JOB_ID, RUN_ROW.EXECUTION_END DESC, \
			RUN_ROW.EXECUTION_DUE DESC, RUN_ROW.EXECUTION_RESULT, RUN_ROW.SKIPPED_COUNT, RUN_ROW.EXECUTION_TRIGGER""";

	// the keys of the Quartz tables, added at startup in this order; the foreign
	// keys come after the primary keys they reference
	private static final String QUARTZ_TRIGGER_KEY = "SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP";
	private static final List<QuartzConstraint> QUARTZ_PRIMARY_KEYS = List.of(
			QuartzConstraint.primaryKey("QRTZ_CALENDARS", "SCHED_NAME, CALENDAR_NAME"),
			QuartzConstraint.primaryKey("QRTZ_CRON_TRIGGERS", QUARTZ_TRIGGER_KEY),
			QuartzConstraint.primaryKey("QRTZ_FIRED_TRIGGERS", "SCHED_NAME, ENTRY_ID"),
			QuartzConstraint.primaryKey("QRTZ_PAUSED_TRIGGER_GRPS", "SCHED_NAME, TRIGGER_GROUP"),
			QuartzConstraint.primaryKey("QRTZ_SCHEDULER_STATE", "SCHED_NAME, INSTANCE_NAME"),
			QuartzConstraint.primaryKey("QRTZ_LOCKS", "SCHED_NAME, LOCK_NAME"),
			QuartzConstraint.primaryKey("QRTZ_JOB_DETAILS", "SCHED_NAME, JOB_NAME, JOB_GROUP"),
			QuartzConstraint.primaryKey("QRTZ_SIMPLE_TRIGGERS", QUARTZ_TRIGGER_KEY),
			QuartzConstraint.primaryKey("QRTZ_SIMPROP_TRIGGERS", QUARTZ_TRIGGER_KEY),
			QuartzConstraint.primaryKey("QRTZ_TRIGGERS", QUARTZ_TRIGGER_KEY));
	private static final List<QuartzConstraint> QUARTZ_FOREIGN_KEYS = List.of(
			QuartzConstraint.foreignKey("QRTZ_CRON_TRIGGERS", QUARTZ_TRIGGER_KEY, "QRTZ_TRIGGERS").onDeleteCascade(),
			QuartzConstraint.foreignKey("QRTZ_SIMPLE_TRIGGERS", QUARTZ_TRIGGER_KEY, "QRTZ_TRIGGERS").onDeleteCascade(),
			QuartzConstraint.foreignKey("QRTZ_SIMPROP_TRIGGERS", QUARTZ_TRIGGER_KEY, "QRTZ_TRIGGERS").onDeleteCascade(),
			QuartzConstraint.foreignKey("QRTZ_TRIGGERS", "SCHED_NAME, JOB_NAME, JOB_GROUP", "QRTZ_JOB_DETAILS"));

	// ----------------------------------------------------------------------------

	static AbstractSqlQueryUtil queryUtil;

	/**
	 * How many scheduled jobs there are, and how many are in each state the
	 * scheduler page counts. A job can be in more than one, such as a running job
	 * whose last run failed.
	 *
	 * @param all       every job
	 * @param active    the jobs whose schedule is running
	 * @param paused    the jobs whose schedule is paused
	 * @param attention the jobs that need someone to look at them
	 * @param running   the jobs with a run going
	 */
	public record ScheduledJobCounts(long all, long active, long paused, long attention, long running) {
	}

	private SchedulerDatabaseUtility() {
		throw new IllegalStateException("Utility class");
	}

	/**
	 * Bootstraps the scheduler subsystem: loads the OWL if needed, creates every
	 * Quartz and SMSS scheduler table and its keys through {@link #initialize()},
	 * then starts the Quartz scheduler. Called once at server startup.
	 *
	 * @throws Exception when the OWL cannot be remade or the scheduler database
	 *                   cannot be reached
	 */
	public static void startServer() throws Exception {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		queryUtil = schedulerDb.getQueryUtil();

		SchedulerOwlCreator owlCreator = new SchedulerOwlCreator(queryUtil);
		if (owlCreator.needsRemake(schedulerDb)) {
			owlCreator.remakeOwl(schedulerDb);
		}

		initialize();

		Scheduler scheduler = SchedulerFactorySingleton.getInstance().getScheduler();
		try {
			if (!scheduler.isStarted()) {
				classLogger.info("Scheduler is not active. Starting up scheduler...");
				scheduler.start();
			}
		} catch (SchedulerException e) {
			classLogger.error("Failed to start scheduler: {}", e.getMessage(), e);
		}
	}

	/**
	 * Creates the Quartz and SMSS scheduler tables (idempotent) and adds primary
	 * and foreign key constraints. Safe to call on every startup; statements are
	 * gated by IF NOT EXISTS or by metadata lookups depending on the rdbms. Jobs
	 * kept with no owner login type take the type of their owner id's oldest login
	 * ({@link RowsWithNoLoginTypeBackfill}).
	 *
	 * <p>
	 * Each DDL statement runs and commits on its own through the engine, with no
	 * transaction across statements, since several dialects commit DDL implicitly.
	 * The metadata lookups share one connection, and the work runs on it in four
	 * stages through {@link QueryExecutionUtility#writeInStages}, each logged as it
	 * starts and committed when it finishes: the tables, the login type fill, the
	 * run result fill, then the constraints.
	 *
	 * @throws Exception when a stage fails, or the lookup connection cannot be
	 *                   acquired, committed or released
	 */
	public static void initialize() throws Exception {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		String database = schedulerDb.getDatabase();
		String schema = schedulerDb.getSchema();
		// the Quartz and SMSS tables, with the Quartz integer columns repaired
		JdbcStage.Work tables = conn -> {
			createQuartzTables(conn, database, schema);
			repairQuartzIntegerColumns(conn, database, schema);
			createSemossTables(conn, database, schema);
		};
		// the jobs kept with no owner login type take the type of their id's oldest
		// login
		JdbcStage.Work loginTypes = conn -> RowsWithNoLoginTypeBackfill.fillBeforeServing(schedulerDb, SMSS_JOB_RECIPES,
				USER_ID, USER_TYPE);
		// the runs kept with no result take one from what they do keep
		JdbcStage.Work runResults = SchedulerRunColumnsAndUiStateMigration::fillRunResults;
		// the Quartz primary and foreign keys
		JdbcStage.Work constraints = conn -> {
			addConstraints(QUARTZ_PRIMARY_KEYS, conn, database, schema);
			addConstraints(QUARTZ_FOREIGN_KEYS, conn, database, schema);
		};
		QueryExecutionUtility.writeInStages(schedulerDb,
				new JdbcStage("tables", "Creating the Quartz and SMSS scheduler tables", tables),
				new JdbcStage("login types", "Filling the owner login types of jobs stored without one", loginTypes),
				new JdbcStage("run results", "Filling the result of runs stored without one", runResults),
				new JdbcStage("constraints", "Adding the Quartz primary and foreign keys", constraints));
		// once every key exists, so no fill holds the rows a key waits on
		SchedulerRunColumnsAndUiStateMigration.fillRunJobNamesInBackground(schedulerDb);
	}

	/**
	 * @return the scheduler database engine resolved via
	 *         {@link SystemEngineRegistry}
	 */
	public static IRDBMSEngine getSchedulerDB() {
		return SystemEngineRegistry.getSchedulerDb();
	}

	/**
	 * @return the rdbms-specific {@link AbstractSqlQueryUtil} for the scheduler db
	 */
	public static AbstractSqlQueryUtil getQueryUtil() {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		return schedulerDb.getQueryUtil();
	}

	/**
	 * Records a new scheduler execution attempt in SMSS_EXECUTION. The execId is
	 * the in-flight handle used by the rest of the scheduler runtime to look up the
	 * owning job.
	 *
	 * @param execId   unique execution id for this run
	 * @param jobId    Quartz job id
	 * @param jobGroup Quartz job group
	 * @return true on success, false if the insert failed (error logged)
	 */
	public static boolean insertIntoExecutionTable(String execId, String jobId, String jobGroup) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			QueryExecutionUtility.executeUpdate(schedulerDb, INSERT_EXECUTION_QUERY, statement -> {
				statement.setString(1, execId);
				statement.setString(2, jobId);
				statement.setString(3, jobGroup);
			});
			return true;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to insert into SMSS_EXECUTION for execId '{}', jobId '{}', jobGroup '{}': {}",
					execId, jobId, jobGroup, e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Looks up the (jobId, jobGroup) pair owning the given execId.
	 *
	 * @param execId execution id to look up
	 * @return a two-element array {jobId, jobGroup} when the execId exists, or null
	 *         when not found / on query failure
	 */
	public static String[] executionIdExists(String execId) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			return QueryExecutionUtility.queryOne(schedulerDb, SELECT_EXECUTION_BY_ID_QUERY,
					statement -> statement.setString(1, execId), rs -> {
						String jobId = rs.getString(1);
						String jobGroup = rs.getString(2);
						return new String[] { jobId, jobGroup };
					});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to look up execution id '{}' in SMSS_EXECUTION: {}", execId, e.getMessage(), e);
			return null;
		}
	}

	/**
	 * Deletes the execution row matching the given execId. Called after a job run
	 * finishes (success or failure) to release the in-flight handle.
	 *
	 * @param execId execution id to remove
	 * @return true on success, false on SQL failure (error logged)
	 */
	public static boolean removeExecutionId(String execId) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			QueryExecutionUtility.executeUpdate(schedulerDb, DELETE_EXECUTION_QUERY,
					statement -> statement.setString(1, execId));
			return true;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to remove execution id '{}' from SMSS_EXECUTION: {}", execId, e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Records a completed job run in SMSS_AUDIT_TRAIL. In one transaction it locks
	 * the job's SMSS_JOB_RECIPES row, so runs of one job that end together record
	 * one at a time, clears IS_LATEST on any prior rows for the same jobId, then
	 * inserts the new row with IS_LATEST=true so the latest run can be located by a
	 * single indexed lookup. The row keeps the job's name, so the run stays named
	 * once the job is deleted. SUCCESS is true for a run whose result is
	 * {@link JobRunResult#SUCCESS}.
	 *
	 * @param run the finished run
	 * @return true on success, false on SQL failure (error logged)
	 */
	public static boolean insertIntoAuditTrailTable(JobRun run) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		String jobId = run.jobId();
		String jobGroup = run.jobGroup();

		Timestamp startTimeStamp = toUtcTimestamp(run.startedAt());
		Timestamp endTimeStamp = toUtcTimestamp(run.endedAt());
		Timestamp dueTimeStamp = toUtcTimestamp(run.dueAt());

		try {
			return QueryExecutionUtility.write(schedulerDb, conn -> {
				// lock the job's row, then read its name
				String jobName;
				try {
					QueryExecutionUtility.executeUpdate(conn, LOCK_JOB_RECIPE_QUERY,
							statement -> statement.setString(1, jobId));
					jobName = readJobName(conn, jobId);
				} catch (SQLException e) {
					classLogger.error("Failed to lock the SMSS_JOB_RECIPES row of jobId '{}': {}", jobId,
							e.getMessage(), e);
					throw e;
				}
				// update is_latest to false for all the existing records of this job id
				try {
					QueryExecutionUtility.executeUpdate(conn, CLEAR_AUDIT_TRAIL_LATEST_QUERY,
							updateAuditTrailStatement -> {
								updateAuditTrailStatement.setBoolean(1, false);
								updateAuditTrailStatement.setString(2, jobId);
							});
				} catch (SQLException e) {
					classLogger.error("Failed to clear IS_LATEST flag in SMSS_AUDIT_TRAIL for jobId '{}': {}", jobId,
							e.getMessage(), e);
					throw e;
				}
				// now insert the new record with is_latest as true
				try {
					QueryExecutionUtility.executeUpdate(conn, INSERT_AUDIT_TRAIL_QUERY, statement -> {
						int index = 1;
						statement.setString(index++, jobId);
						statement.setString(index++, jobGroup);
						statement.setString(index++, jobName);
						statement.setTimestamp(index++, startTimeStamp);
						statement.setTimestamp(index++, endTimeStamp);
						statement.setString(index++, String.valueOf(run.endedAt() - run.startedAt()));
						statement.setBoolean(index++, run.result() == JobRunResult.SUCCESS);
						statement.setBoolean(index++, true);
						queryUtil.setNullableLargeText(statement, index++, run.output());
						statement.setTimestamp(index++, dueTimeStamp);
						statement.setString(index++, run.trigger().name());
						statement.setObject(index++, run.steps().stepCount(), Types.INTEGER);
						statement.setObject(index++, run.steps().failedStepCount(), Types.INTEGER);
						statement.setString(index++, run.steps().errorMessage());
						statement.setString(index++, run.result().name());
						JobRunRequester requester = run.requester();
						statement.setString(index++, requester == null ? null : requester.userId());
						statement.setString(index++, requester == null ? null : requester.userType());
					});
				} catch (SQLException e) {
					classLogger.error("Failed to insert audit trail row for jobId '{}', jobGroup '{}': {}", jobId,
							jobGroup, e.getMessage(), e);
					throw e;
				}

				return true;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to record scheduler audit for job '{}'", jobId, e);
			return false;
		}
	}

	/**
	 * Records the run times a job's schedule dropped in SMSS_AUDIT_TRAIL, as one
	 * row whose result is {@link JobRunResult#SKIPPED}. The row starts and ends
	 * when the times were dropped, is due at the first of them, and is never the
	 * job's latest run, which stays the last run that started. The row keeps the
	 * job's name, so it stays named once the job is deleted.
	 *
	 * @param skipped the dropped run times
	 * @return true on success, false on SQL failure (error logged)
	 */
	public static boolean insertSkippedJobRun(SkippedJobRun skipped) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		Timestamp skippedAt = toUtcTimestamp(skipped.skippedAt());
		Timestamp dueAt = toUtcTimestamp(skipped.dueAt());
		try {
			return QueryExecutionUtility.write(schedulerDb, conn -> {
				String jobName = readJobName(conn, skipped.jobId());
				QueryExecutionUtility.executeUpdate(conn, INSERT_SKIPPED_RUN_QUERY, statement -> {
					int index = 1;
					statement.setString(index++, skipped.jobId());
					statement.setString(index++, skipped.jobGroup());
					statement.setString(index++, jobName);
					statement.setTimestamp(index++, skippedAt);
					statement.setTimestamp(index++, skippedAt);
					statement.setBoolean(index++, false);
					statement.setTimestamp(index++, dueAt);
					statement.setString(index++, JobRunTrigger.SCHEDULE.name());
					statement.setString(index++, JobRunResult.SKIPPED.name());
					statement.setInt(index++, skipped.count());
					statement.setString(index++, skipped.reason().name());
				});
				return true;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to record the skipped runs of job '{}', jobGroup '{}': {}", skipped.jobId(),
					skipped.jobGroup(), e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Says whether a run of a job was going at a moment, as the finished runs
	 * SMSS_AUDIT_TRAIL keeps tell.
	 *
	 * @param jobId    the job's id
	 * @param jobGroup the job's group
	 * @param moment   the moment, in epoch milliseconds
	 * @return true when a run started at or before the moment and ended at or after
	 *         it; false when none did or the runs cannot be read (error logged)
	 */
	public static boolean jobRunWasGoingAt(String jobId, String jobGroup, long moment) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		Timestamp at = toUtcTimestamp(moment);
		try {
			Long runs = QueryExecutionUtility.queryOne(schedulerDb, COUNT_RUNS_GOING_AT_QUERY, statement -> {
				statement.setString(1, jobId);
				statement.setString(2, jobGroup);
				statement.setTimestamp(3, at);
				statement.setTimestamp(4, at);
			}, rs -> rs.getLong(1));
			return runs != null && runs > 0;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to read the runs of job '{}', jobGroup '{}': {}", jobId, jobGroup, e.getMessage(),
					e);
			return false;
		}
	}

	/**
	 * Reads the name of a job, which a row of its run history keeps.
	 *
	 * @param conn  the connection of the write that records the row
	 * @param jobId the job's id
	 * @return the job's name, or null when the job has no SMSS_JOB_RECIPES row
	 * @throws Exception when the name cannot be read
	 */
	private static String readJobName(Connection conn, String jobId) throws Exception {
		return QueryExecutionUtility.queryOne(conn, SELECT_JOB_NAME_QUERY, statement -> statement.setString(1, jobId),
				rs -> rs.getString(1));
	}

	/**
	 * Gives a moment as the UTC timestamp SMSS_AUDIT_TRAIL keeps.
	 *
	 * @param epochMillis the moment, in epoch milliseconds
	 * @return the timestamp
	 */
	private static Timestamp toUtcTimestamp(long epochMillis) {
		return Utility.getSqlTimestampUTC(LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC));
	}

	/**
	 * Gives an instant as the UTC timestamp SMSS_AUDIT_TRAIL keeps.
	 *
	 * @param instant the instant
	 * @return the timestamp
	 */
	private static Timestamp toUtcTimestamp(Instant instant) {
		return Utility.getSqlTimestampUTC(LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
	}

	/**
	 * Inserts a new row into SMSS_JOB_RECIPES describing a scheduled job, then
	 * upserts its tags via {@link #updateJobTags(String, List)}. Called by
	 * {@code ScheduleJobReactor} after the corresponding Quartz job is added.
	 *
	 * @param userId           user id of the login that owns the schedule
	 * @param userType         login type of that login, such as {@code NATIVE}
	 * @param jobId            unique job id
	 * @param jobName          user-facing job name
	 * @param jobGroup         job group (typically the project/app id)
	 * @param cronExpression   cron expression
	 * @param cronTimeZone     time zone the cron expression is interpreted in
	 * @param recipe           pixel recipe to execute (stored as BLOB)
	 * @param recipeParameters pixel parameters (stored as BLOB)
	 * @param jobCategory      job category (e.g. "Default")
	 * @param triggerOnLoad    fire the job on every server startup
	 * @param maxWaitMinutes   the job's wait limit in minutes, or null for none;
	 *                         see {@link JobRunWaitLimit}
	 * @param jobTags          tags to associate with this job, or null for none
	 * @return true on success, false on SQL failure (error logged)
	 */
	public static boolean insertIntoJobRecipesTable(String userId, String userType, String jobId, String jobName,
			String jobGroup, String cronExpression, TimeZone cronTimeZone, String recipe, String recipeParameters,
			String jobCategory, boolean triggerOnLoad, Integer maxWaitMinutes, List<String> jobTags) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();

		try {
			return QueryExecutionUtility.write(schedulerDb, conn -> {
				QueryExecutionUtility.executeUpdate(conn, INSERT_JOB_RECIPES_QUERY, statement -> {
					int index = 1;
					statement.setString(index++, userId);
					queryUtil.setNullableString(statement, index++, userType);
					statement.setString(index++, jobId);
					statement.setString(index++, jobName);
					statement.setString(index++, jobGroup);
					statement.setString(index++, cronExpression);
					statement.setString(index++, cronTimeZone.getID());
					queryUtil.handleInsertionOfBlob(conn, statement, recipe, index++);
					queryUtil.handleInsertionOfBlob(conn, statement, recipeParameters, index++);
					statement.setString(index++, jobCategory);
					statement.setBoolean(index++, triggerOnLoad);
					statement.setObject(index++, maxWaitMinutes, Types.INTEGER);
				});
				updateJobTags(conn, jobId, jobTags);
				return true;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to insert SMSS_JOB_RECIPES row for jobId '{}', jobGroup '{}': {}", jobId,
					jobGroup, e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Replaces the tags associated with a job. Deletes every row in SMSS_JOB_TAGS
	 * for the jobId, then bulk-inserts the new set in a single batch. A null
	 * jobTags list only clears existing tags.
	 *
	 * @param jobId   job whose tags should be replaced
	 * @param jobTags new tag values (may be null to clear); each tag is trimmed
	 * @return true on success, false on SQL failure (error logged)
	 */
	public static boolean updateJobTags(String jobId, List<String> jobTags) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			QueryExecutionUtility.write(schedulerDb, conn -> {
				updateJobTags(conn, jobId, jobTags);
				return null;
			});
			return true;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to replace scheduler tags for job '{}'", jobId, e);
			return false;
		}
	}

	private static void updateJobTags(Connection conn, String jobId, List<String> jobTags) throws SQLException {

		// first we delete old tags
		try (PreparedStatement statement = conn.prepareStatement(DELETE_JOB_TAGS_QUERY)) {
			statement.setString(1, jobId);
			statement.execute();
		} catch (SQLException e) {
			classLogger.error("Failed to delete existing tags from SMSS_JOB_TAGS for jobId '{}': {}", jobId,
					e.getMessage(), e);
			throw e;
		}

		if (jobTags == null) {
			return;
		}

		// bulk insert for the job tags
		try (PreparedStatement statement = conn.prepareStatement(INSERT_JOB_TAGS_QUERY)) {
			for (String jobTag : jobTags) {
				statement.setString(1, jobId);
				statement.setString(2, jobTag.trim());
				statement.addBatch();
			}
			statement.executeBatch();
		} catch (SQLException e) {
			classLogger.error("Failed to bulk insert tags into SMSS_JOB_TAGS for jobId '{}': {}", jobId, e.getMessage(),
					e);
			throw e;
		}
	}

	/**
	 * Updates an existing SMSS_JOB_RECIPES row in place (matched by the original
	 * jobId and jobGroup) and refreshes its tags. Called by
	 * {@code EditScheduledJobReactor} when an existing schedule is rewritten.
	 *
	 * @param userId           user id of the login that owns the schedule
	 * @param userType         login type of that login, such as {@code NATIVE}
	 * @param jobId            stable job id used as the WHERE-clause anchor
	 * @param jobName          new user-facing name
	 * @param jobGroup         new job group
	 * @param cronExpression   new cron expression
	 * @param cronTimeZone     new cron time zone
	 * @param recipe           new pixel recipe (stored as BLOB)
	 * @param recipeParameters new pixel parameters (stored as BLOB)
	 * @param jobCategory      new job category
	 * @param triggerOnLoad    new trigger-on-load flag
	 * @param maxWaitMinutes   the job's wait limit in minutes, or null for none
	 * @param existingJobGroup prior job group used in the WHERE clause
	 * @param jobTags          new set of tags (may be null to clear)
	 * @return true when the row was updated; false when no row matches the jobId
	 *         and existingJobGroup, or on SQL failure (error logged)
	 */
	public static boolean updateJobRecipesTable(String userId, String userType, String jobId, String jobName,
			String jobGroup, String cronExpression, TimeZone cronTimeZone, String recipe, String recipeParameters,
			String jobCategory, boolean triggerOnLoad, Integer maxWaitMinutes, String existingJobGroup,
			List<String> jobTags) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();

		try {
			return QueryExecutionUtility.write(schedulerDb, conn -> {
				int updated = QueryExecutionUtility.executeUpdate(conn, UPDATE_JOB_RECIPES_QUERY, statement -> {
					int index = 1;
					statement.setString(index++, userId);
					queryUtil.setNullableString(statement, index++, userType);
					statement.setString(index++, jobName);
					statement.setString(index++, jobGroup);
					statement.setString(index++, cronExpression);
					statement.setString(index++, cronTimeZone.getID());
					queryUtil.handleInsertionOfBlob(conn, statement, recipe, index++);
					queryUtil.handleInsertionOfBlob(conn, statement, recipeParameters, index++);
					statement.setString(index++, jobCategory);
					statement.setBoolean(index++, triggerOnLoad);
					statement.setObject(index++, maxWaitMinutes, Types.INTEGER);

					// where clause filters
					statement.setString(index++, jobId);
					statement.setString(index++, existingJobGroup);
				});
				if (updated == 0) {
					classLogger.error("No SMSS_JOB_RECIPES row to update for jobId '{}', existingJobGroup '{}'", jobId,
							existingJobGroup);
					return false;
				}
				updateJobTags(conn, jobId, jobTags);
				return true;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update SMSS_JOB_RECIPES for jobId '{}', existingJobGroup '{}': {}", jobId,
					existingJobGroup, e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Deletes the SMSS_JOB_RECIPES row matching the (jobId, jobGroup) pair and the
	 * job's SMSS_JOB_TAGS rows in one transaction. Its SMSS_AUDIT_TRAIL rows stay
	 * as the job's run history. The caller removes the Quartz job first, so a job
	 * Quartz can still run keeps its row and stays listed.
	 *
	 * @param jobId    job id
	 * @param jobGroup job group
	 * @return true on success, including when no row matches; false on SQL failure
	 *         (error logged)
	 */
	public static boolean removeFromJobRecipesTable(String jobId, String jobGroup) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			QueryExecutionUtility.write(schedulerDb, conn -> {
				int removed = QueryExecutionUtility.executeUpdate(conn, DELETE_JOB_RECIPES_QUERY, statement -> {
					statement.setString(1, jobId);
					statement.setString(2, jobGroup);
				});
				// tags are keyed by the job id alone, so they go only with the job's own row
				if (removed > 0) {
					QueryExecutionUtility.executeUpdate(conn, DELETE_JOB_TAGS_QUERY,
							statement -> statement.setString(1, jobId));
				}
				return null;
			});
			return true;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to delete SMSS_JOB_RECIPES row for jobId '{}', jobGroup '{}': {}", jobId,
					jobGroup, e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Removes every future Quartz job and stored recipe owned by a project job
	 * group. Scheduler audit rows remain available for operational history.
	 *
	 * @param projectId project id used as the Quartz job group
	 * @throws IllegalStateException when Quartz or scheduler-database cleanup fails
	 */
	public static void removeJobsForProject(String projectId) {
		if (projectId == null || projectId.isBlank()) {
			throw new IllegalArgumentException("Project id is required to remove scheduled jobs");
		}

		String jobGroup = projectId.trim();
		Scheduler scheduler = SchedulerFactorySingleton.getInstance().getScheduler();
		try {
			Set<JobKey> jobKeys = scheduler.getJobKeys(GroupMatcher.jobGroupEquals(jobGroup));
			if (!jobKeys.isEmpty() && !scheduler.deleteJobs(new ArrayList<>(jobKeys))) {
				throw new IllegalStateException("Quartz did not remove every scheduled job for project " + jobGroup);
			}
		} catch (SchedulerException e) {
			classLogger.error("Failed to remove Quartz jobs for project '{}': {}", jobGroup, e.getMessage(), e);
			throw new IllegalStateException("Failed to remove scheduled jobs for project " + jobGroup, e);
		}

		removeProjectJobRecords(jobGroup);
	}

	private static void removeProjectJobRecords(String jobGroup) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			QueryExecutionUtility.write(schedulerDb, conn -> {

				List<String> jobIds = new ArrayList<>();
				try (PreparedStatement select = conn.prepareStatement(SELECT_PROJECT_JOB_IDS_QUERY)) {
					select.setString(1, jobGroup);
					try (ResultSet result = select.executeQuery()) {
						while (result.next()) {
							jobIds.add(result.getString(1));
						}
					}
				}

				if (!jobIds.isEmpty()) {
					QueryExecutionUtility.executeBatch(conn, DELETE_JOB_TAGS_QUERY, jobIds, (deleteTags, jobId) -> {
						deleteTags.setString(1, jobId);
					});
				}

				QueryExecutionUtility.executeUpdate(conn, DELETE_PROJECT_JOB_RECIPES_QUERY,
						deleteRecipes -> deleteRecipes.setString(1, jobGroup));
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {

			classLogger.error("Failed to remove scheduler records for project '{}': {}", jobGroup, e.getMessage(), e);
			throw new IllegalStateException("Failed to remove scheduler records for project " + jobGroup, e);
		}
	}

	/**
	 * @param jobId    job id
	 * @param jobGroup job group
	 * @return true if a SMSS_JOB_RECIPES row exists for the pair; false when
	 *         missing or on SQL failure
	 */
	public static boolean existsInJobRecipesTable(String jobId, String jobGroup) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			return QueryExecutionUtility.read(schedulerDb, conn -> {
				try (PreparedStatement statement = conn.prepareStatement(EXISTS_JOB_RECIPES_QUERY)) {
					statement.setString(1, jobId);
					statement.setString(2, jobGroup);
					try (ResultSet result = statement.executeQuery()) {
						while (result.next()) {
							int count = result.getInt(1);
							if (count == 0) {
								return false;
							}
						}
					}
				}
				return true;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to check existence in SMSS_JOB_RECIPES for jobId '{}', jobGroup '{}': {}", jobId,
					jobGroup, e.getMessage(), e);
			return false;
		}
	}

	/**
	 * Reads the category a job's SMSS_JOB_RECIPES row keeps, so an edit of the job
	 * keeps it.
	 *
	 * @param jobId    job id
	 * @param jobGroup job group
	 * @return the job's category, or null when no row matches or the row keeps none
	 * @throws Exception when the row cannot be read
	 */
	public static String retrieveJobCategory(String jobId, String jobGroup) throws Exception {
		return QueryExecutionUtility.queryOne(SystemEngineRegistry.getSchedulerDb(), SELECT_JOB_CATEGORY_QUERY,
				statement -> {
					statement.setString(1, jobId);
					statement.setString(2, jobGroup);
				}, rs -> rs.getString(1));
	}

	/**
	 * Returns every scheduled job belonging to a single project (jobGroup),
	 * optionally narrowed to those carrying any of the supplied tags. The rows are
	 * read as described in {@link #readJobDetails(Map, String, String...)}; a
	 * failed read is logged and the jobs read before it are returned.
	 *
	 * @param appId   project id (matched against SMSS_JOB_RECIPES.JOB_GROUP)
	 * @param jobTags optional tag filter; pass null to skip tag filtering
	 * @return map keyed by Quartz JobKey toString -> flattened job-details map
	 */
	public static Map<String, Map<String, String>> retrieveJobsForProject(String appId, List<String> jobTags) {
		Map<String, Map<String, String>> jobMap = new HashMap<>();
		try {
			readJobDetails(jobMap, createJobQuery("WHERE SMSS_JOB_RECIPES.JOB_GROUP=?", jobTags), appId);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to retrieve scheduled jobs for project '{}': {}", appId, e.getMessage(), e);
		}
		return jobMap;
	}

	/**
	 * Returns the scheduled jobs owned by one login within a single project,
	 * optionally narrowed by tags. The rows are read as described in
	 * {@link #readJobDetails(Map, String, String...)}; a failed read is logged and
	 * the jobs read before it are returned.
	 *
	 * @param appId    project id (matched against JOB_GROUP)
	 * @param userId   owner id (matched against USER_ID)
	 * @param userType owner login type (matched against USER_TYPE, where a job with
	 *                 none matches too); null matches the id under any login type
	 * @param jobTags  optional tag filter; pass null to skip tag filtering
	 * @return map keyed by Quartz JobKey toString -> flattened job-details map
	 */
	public static Map<String, Map<String, String>> retrieveUsersJobsForProject(String appId, String userId,
			String userType, List<String> jobTags) {
		Map<String, Map<String, String>> jobMap = new HashMap<>();
		try {
			readJobDetails(jobMap,
					createJobQuery(" WHERE " + ownerCondition(userType) + " AND SMSS_JOB_RECIPES.JOB_GROUP=?", jobTags),
					ownerValues(userId, userType, appId));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to retrieve scheduled jobs for user '{}' in project '{}': {}", userId, appId,
					e.getMessage(), e);
		}
		return jobMap;
	}

	/**
	 * Returns every scheduled job owned by one login across all projects,
	 * optionally narrowed by tags. The rows are read as described in
	 * {@link #readJobDetails(Map, String, String...)}; a failed read is logged and
	 * the jobs read before it are returned.
	 *
	 * @param userId   owner id (matched against USER_ID)
	 * @param userType owner login type (matched against USER_TYPE, where a job with
	 *                 none matches too); null matches the id under any login type
	 * @param jobTags  optional tag filter; pass null to skip tag filtering
	 * @return map keyed by Quartz JobKey toString -> flattened job-details map
	 */
	public static Map<String, Map<String, String>> retrieveUsersJobs(String userId, String userType,
			List<String> jobTags) {
		Map<String, Map<String, String>> jobMap = new HashMap<>();
		try {
			readJobDetails(jobMap, createJobQuery(" WHERE " + ownerCondition(userType), jobTags),
					ownerValues(userId, userType));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to retrieve scheduled jobs for user '{}': {}", userId, e.getMessage(), e);
		}
		return jobMap;
	}

	/**
	 * The condition on a job's owner: the id and the login type, or the id alone
	 * when no type is given. {@link #ownerValues} gives its values.
	 *
	 * @param userType the owner's login type, or null
	 * @return the condition, with a parameter for the id and one for the type when
	 *         it is given
	 */
	private static String ownerCondition(String userType) {
		return userType == null ? "SMSS_JOB_RECIPES.USER_ID=?"
				: "SMSS_JOB_RECIPES.USER_ID=? AND SMSS_JOB_RECIPES.USER_TYPE=?";
	}

	/**
	 * The values of {@link #ownerCondition}, in order, then the values of the
	 * conditions after it.
	 *
	 * @param userId   the owner's id
	 * @param userType the owner's login type, or null
	 * @param others   the values of the conditions after the owner's
	 * @return the values to bind, in order
	 */
	private static String[] ownerValues(String userId, String userType, String... others) {
		List<String> values = new ArrayList<>();
		values.add(userId);
		if (userType != null) {
			values.add(userType);
		}
		values.addAll(List.of(others));
		return values.toArray(String[]::new);
	}

	/**
	 * Reads the rows of a {@link #createJobQuery(String, List)} query into the
	 * caller's map in one read on the shared executor. The IS_LATEST flag is bound
	 * first, then each filter value in order.
	 *
	 * <p>
	 * A JDBC failure, including one reading a LOB column, ends the read and
	 * propagates; the jobs added before it stay in the map. A failure reading the
	 * content of one LOB field is logged by
	 * {@link #fillJobDetailsMap(Map, ResultSet)} and leaves only that field empty.
	 *
	 * @param jobMap       accumulator keyed by Quartz JobKey toString
	 * @param query        the assembled job-details query
	 * @param filterValues values for the query's WHERE placeholders, in order
	 * @throws Exception when the connection cannot be acquired or the read fails
	 */
	private static void readJobDetails(Map<String, Map<String, String>> jobMap, String query, String... filterValues)
			throws Exception {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		QueryExecutionUtility.read(schedulerDb, conn -> {
			try (PreparedStatement statement = conn.prepareStatement(query)) {
				int index = 1;
				// always have the is_latest value
				statement.setBoolean(index++, true);
				for (String filterValue : filterValues) {
					statement.setString(index++, filterValue);
				}
				try (ResultSet result = statement.executeQuery()) {
					while (result.next()) {
						fillJobDetailsMap(jobMap, result);
					}
				}
			}
			return null;
		});
	}

	/**
	 * Assembles the SELECT shared by {@code retrieveJobsForProject},
	 * {@code retrieveUsersJobsForProject}, {@code retrieveUsersJobs},
	 * {@link #retrieveAllJobs(List)} and
	 * {@link #retrieveJobPage(ScheduledJobFilter, ScheduledJobOrder, long, long)}
	 * on top of {@link #BASE_JOB_DETAILS_QUERY} and
	 * {@link #JOIN_JOB_DETAILS_QUERY}. The caller supplies a WHERE fragment and an
	 * optional set of required tags; the helper injects a group_concat sub-select
	 * for JOB_TAGS and appends a tag-membership filter when {@code jobTags} is
	 * non-null.
	 *
	 * @param where   additional WHERE clause to AND-in (may be null)
	 * @param jobTags required tags; non-null adds an "any-of-these tags" filter
	 * @return the fully-assembled SQL
	 */
	public static String createJobQuery(String where, List<String> jobTags) {
		StringBuilder queryBuilder = new StringBuilder();
		queryBuilder.append(BASE_JOB_DETAILS_QUERY);
		// add the job tags
		// this depends on how group_concat is defined based on the rdbms type
		queryBuilder.append(", (SELECT ").append(queryUtil.processGroupByFunction("JOB_TAG", ",", true))
				.append(" FROM SMSS_JOB_TAGS WHERE SMSS_JOB_TAGS.JOB_ID=SMSS_JOB_RECIPES.JOB_ID) AS JOB_TAGS ");
		if (jobTags == null) {
			queryBuilder.append("FROM SMSS_JOB_RECIPES ");
		} else {
			queryBuilder.append("FROM SMSS_JOB_TAGS,SMSS_JOB_RECIPES ");
		}

		queryBuilder.append(JOIN_JOB_DETAILS_QUERY);

		if (where != null) {
			queryBuilder.append(' ');
			queryBuilder.append(where);
		}
		if (jobTags != null) {
			if (where != null) {
				queryBuilder.append(" AND ");
			} else {
				queryBuilder.append(" WHERE ");
			}

			Iterator<String> i = jobTags.iterator();
			while (i.hasNext()) {
				queryBuilder.append(String.format(
						" '%s' IN (SELECT SMSS_JOB_TAGS.JOB_TAG FROM SMSS_JOB_TAGS WHERE SMSS_JOB_TAGS.JOB_ID=SMSS_JOB_RECIPES.JOB_ID)",
						i.next()));
				if (i.hasNext()) {
					queryBuilder.append(" OR ");
				}
			}
		}

		return queryBuilder.toString();
	}

	/**
	 * Returns every scheduled job in the system, optionally narrowed by tags.
	 * Admin-style call; intended for server-wide views. The rows are read as
	 * described in {@link #readJobDetails(Map, String, String...)}; a failed read
	 * is logged and the jobs read before it are returned.
	 *
	 * @param jobTags optional tag filter; pass null to skip tag filtering
	 * @return map keyed by Quartz JobKey toString -> flattened job-details map
	 */
	public static Map<String, Map<String, String>> retrieveAllJobs(List<String> jobTags) {
		Map<String, Map<String, String>> jobMap = new HashMap<>();
		try {
			readJobDetails(jobMap, createJobQuery(null, jobTags));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to retrieve all scheduled jobs: {}", e.getMessage(), e);
		}
		return jobMap;
	}

	/**
	 * Returns one page of the scheduled jobs a filter keeps, in an order. The
	 * database narrows, orders and pages the jobs, and each is read as
	 * {@link #readJobDetails(Map, String, String...)} reads it. The jobs of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left out. A
	 * failed read propagates, so a page is never shown with jobs missing.
	 *
	 * @param filter what narrows the jobs
	 * @param order  how the jobs are ordered
	 * @param limit  the most jobs to read; 0 or less reads every job after the
	 *               offset
	 * @param offset the jobs to skip
	 * @return the page's jobs in order, each as a flattened job-details map
	 * @throws Exception when the jobs cannot be read
	 */
	public static List<Map<String, String>> retrieveJobPage(ScheduledJobFilter filter, ScheduledJobOrder order,
			long limit, long offset) throws Exception {
		List<String> values = new ArrayList<>();
		String where = jobConditions(filter, values);
		StringBuilder query = new StringBuilder(createJobQuery(where, null)).append(' ').append(jobOrderBy(order));
		query = addPage(query, limit, offset);
		// the map keeps the jobs in the order the query gives them
		Map<String, Map<String, String>> jobMap = new LinkedHashMap<>();
		readJobDetails(jobMap, query.toString(), values.toArray(String[]::new));
		return skipOffset(new ArrayList<>(jobMap.values()), offset);
	}

	/**
	 * Counts the scheduled jobs a filter keeps, as
	 * {@link #retrieveJobPage(ScheduledJobFilter, ScheduledJobOrder, long, long)}
	 * pages them.
	 *
	 * @param filter what narrows the jobs
	 * @return how many jobs it keeps
	 * @throws Exception when the jobs cannot be counted
	 */
	public static long countJobs(ScheduledJobFilter filter) throws Exception {
		List<String> values = new ArrayList<>();
		String query = COUNT_JOBS_QUERY + jobConditions(filter, values);
		Long count = QueryExecutionUtility.queryOne(SystemEngineRegistry.getSchedulerDb(), query, statement -> {
			// the job details joins take the IS_LATEST flag first
			statement.setBoolean(1, true);
			QueryExecutionUtility.bindAll(statement, 2, values);
		}, result -> result.getLong(1));
		return count == null ? 0L : count;
	}

	/**
	 * Counts every scheduled job, and the jobs in each state the scheduler page
	 * counts: the jobs, active, paused and needing attention in one read, and the
	 * jobs with a run going in a second. The jobs of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left out.
	 *
	 * @return the counts
	 * @throws Exception when the jobs cannot be counted
	 */
	public static ScheduledJobCounts retrieveJobCounts() throws Exception {
		List<String> values = new ArrayList<>();
		String query = JOB_COUNTS_QUERY + jobConditions(ScheduledJobFilter.NONE, values);
		long[] counts = QueryExecutionUtility.queryOne(SystemEngineRegistry.getSchedulerDb(), query, statement -> {
			// the job details joins take the IS_LATEST flag first
			statement.setBoolean(1, true);
			QueryExecutionUtility.bindAll(statement, 2, values);
		}, result -> new long[] { result.getLong(1), result.getLong(2), result.getLong(3), result.getLong(4) });
		long running = countJobs(new ScheduledJobFilter(null, null, null, Set.of(), ScheduledJobStatus.RUNNING, null));
		if (counts == null) {
			return new ScheduledJobCounts(0, 0, 0, 0, running);
		}
		return new ScheduledJobCounts(counts[0], counts[1], counts[2], counts[3], running);
	}

	/**
	 * Counts the scheduled jobs of each group, the id of the project they run for.
	 * The jobs of {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left
	 * out.
	 *
	 * @return how many jobs each group has, for the groups that have jobs
	 * @throws Exception when the jobs cannot be counted
	 */
	public static Map<String, Long> retrieveJobGroupCounts() throws Exception {
		return QueryExecutionUtility.read(SystemEngineRegistry.getSchedulerDb(), connection -> {
			Map<String, Long> counts = new LinkedHashMap<>();
			try (PreparedStatement statement = connection.prepareStatement(JOB_GROUP_COUNTS_QUERY)) {
				statement.setString(1, COLLABORATION_ROUTINES_GROUP);
				try (ResultSet result = statement.executeQuery()) {
					while (result.next()) {
						String group = result.getString(1);
						if (group != null) {
							counts.put(group, result.getLong(2));
						}
					}
				}
			}
			return counts;
		});
	}

	/**
	 * Gives the groups of the scheduled jobs and the groups the runs in the run
	 * history ran in, the runs of deleted jobs too, so a search finds the rows of
	 * every project. The group of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} is left out.
	 *
	 * @return the groups
	 * @throws Exception when the groups cannot be read
	 */
	public static Set<String> retrieveJobAndRunGroups() throws Exception {
		List<String> groups = QueryExecutionUtility.queryList(SystemEngineRegistry.getSchedulerDb(),
				JOB_AND_RUN_GROUPS_QUERY, statement -> {
					statement.setString(1, COLLABORATION_ROUTINES_GROUP);
					statement.setString(2, COLLABORATION_ROUTINES_GROUP);
				}, result -> result.getString(1));
		Set<String> found = new HashSet<>();
		for (String group : groups) {
			if (group != null) {
				found.add(group);
			}
		}
		return found;
	}

	/**
	 * Gives when the run history last gained a row: when the last run to end ended,
	 * or a schedule last dropped run times. The rows of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left out.
	 *
	 * @return the time as an ISO instant, or null when the history has no rows
	 * @throws Exception when the history cannot be read
	 */
	public static String retrieveHistoryUpdatedAt() throws Exception {
		return QueryExecutionUtility.queryOne(SystemEngineRegistry.getSchedulerDb(), HISTORY_UPDATED_AT_QUERY,
				statement -> statement.setString(1, COLLABORATION_ROUTINES_GROUP),
				result -> formatTime(result.getTimestamp(1)));
	}

	/**
	 * Returns one page of the run history, newest first: the runs, and the run
	 * times schedules dropped, of the jobs that exist and of deleted jobs. A row is
	 * named and grouped by its job when the job exists, and else by the name and
	 * group the row keeps. The filter matches the rows as follows:
	 * <ul>
	 * <li>the job id and the result match any row;</li>
	 * <li>the group matches the group the row is grouped by;</li>
	 * <li>a search matches the row of a job that exists as the job list matches the
	 * job: its name, id, group, a tag or its project's name; and the row of a
	 * deleted job by the name, job id and group the row keeps, or its group's
	 * project name;</li>
	 * <li>a job state, or how the job's last run ended, matches the rows of the
	 * jobs in it now, as the job list matches them, so never a deleted job's
	 * row.</li>
	 * </ul>
	 * The rows of {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left
	 * out. The database narrows, orders and pages the rows.
	 *
	 * @param filter what narrows the rows by their jobs
	 * @param result how the rows ended, or null for every row
	 * @param since  the earliest start of a row kept, or null for every row
	 * @param limit  the most rows to read; 0 or less reads every row after the
	 *               offset
	 * @param offset the rows to skip
	 * @return the rows newest first, each keyed as the run history page gives a run
	 * @throws Exception when the rows cannot be read
	 */
	public static List<Map<String, Object>> retrieveRunPage(ScheduledJobFilter filter, JobRunResult result,
			Instant since, long limit, long offset) throws Exception {
		List<Object> values = new ArrayList<>();
		List<String> conditions = new ArrayList<>();
		conditions.add(RUN_IS_NOT_A_ROUTINE);
		values.add(COLLABORATION_ROUTINES_GROUP);
		if (filter.jobId() != null) {
			conditions.add("RUN_ROW.JOB_ID = ?");
			values.add(filter.jobId());
		}
		if (filter.jobGroup() != null) {
			conditions.add(RUN_JOB_GROUP_SQL + " = ?");
			values.add(filter.jobGroup());
		}
		if (filter.search() != null) {
			conditions.add(searchConditionFor(filter, RUN_SEARCH_CONDITION, RUN_JOB_GROUP_SQL, values));
		}
		if (filter.status() != null || filter.lastRunResult() != null) {
			// the job details joins of the subquery take the IS_LATEST flag first
			values.add(Boolean.TRUE);
			ScheduledJobFilter jobState = new ScheduledJobFilter(null, null, null, Set.of(), filter.status(),
					filter.lastRunResult());
			conditions.add(RUN_JOB_IDS_CONDITION + jobConditions(jobState, values) + ")");
		}
		if (result != null) {
			conditions.add("RUN_ROW.EXECUTION_RESULT = ?");
			values.add(result.name());
		}
		if (since != null) {
			conditions.add(RUN_STARTED_SINCE);
			values.add(toUtcTimestamp(since));
		}
		StringBuilder query = new StringBuilder(RUN_PAGE_QUERY).append(" WHERE ")
				.append(String.join(" AND ", conditions)).append(RUN_PAGE_ORDER);
		query = addPage(query, limit, offset);
		List<Map<String, Object>> rows = QueryExecutionUtility.queryList(SystemEngineRegistry.getSchedulerDb(),
				query.toString(), statement -> bindValues(statement, 1, values), SchedulerDatabaseUtility::readRunRow);
		return skipOffset(rows, offset);
	}

	/**
	 * Writes the conditions a filter puts on the job details query, as a WHERE
	 * clause, and adds their values in the order they bind, after the IS_LATEST
	 * flag the joins take. The clause always leaves out the jobs of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP}.
	 *
	 * @param filter what narrows the jobs
	 * @param values the values the conditions bind, added in order
	 * @return the WHERE clause
	 */
	private static String jobConditions(ScheduledJobFilter filter, List<? super String> values) {
		List<String> conditions = new ArrayList<>();
		conditions.add(JOB_IS_NOT_A_ROUTINE);
		values.add(COLLABORATION_ROUTINES_GROUP);
		if (filter.jobId() != null) {
			conditions.add("SMSS_JOB_RECIPES.JOB_ID = ?");
			values.add(filter.jobId());
		}
		if (filter.jobGroup() != null) {
			conditions.add("SMSS_JOB_RECIPES.JOB_GROUP = ?");
			values.add(filter.jobGroup());
		}
		if (filter.search() != null) {
			conditions.add(searchConditionFor(filter, JOB_SEARCH_CONDITION, "SMSS_JOB_RECIPES.JOB_GROUP", values));
		}
		if (filter.status() != null) {
			conditions.add(switch (filter.status()) {
			case ACTIVE -> JOB_IS_ACTIVE;
			case PAUSED -> JOB_IS_PAUSED;
			case ATTENTION -> JOB_NEEDS_ATTENTION;
			case RUNNING -> JOB_IS_RUNNING;
			});
		}
		if (filter.lastRunResult() != null) {
			conditions.add("SMSS_AUDIT_TRAIL.EXECUTION_RESULT = ?");
			values.add(filter.lastRunResult().name());
		}
		return "WHERE " + String.join(" AND ", conditions);
	}

	/**
	 * Writes the search condition of {@link #JOB_SEARCH_CONDITION} or
	 * {@link #RUN_SEARCH_CONDITION}: the name, the id, the group or a tag contains
	 * the text, ignoring case, with the LIKE characters in the text escaped by
	 * {@link #LIKE_ESCAPE}.
	 *
	 * @param name     the name column
	 * @param id       the job id column
	 * @param group    the group column
	 * @param tagJobId the id of the job whose tags are searched
	 * @return the condition, which binds the search's LIKE pattern four times
	 */
	private static String searchCondition(String name, String id, String group, String tagJobId) {
		String like = " LIKE ? ESCAPE '" + LIKE_ESCAPE + "'";
		return "LOWER(" + name + ")" + like + " OR LOWER(" + id + ")" + like + " OR LOWER(" + group + ")" + like
				+ " OR EXISTS (SELECT 1 FROM SMSS_JOB_TAGS WHERE SMSS_JOB_TAGS.JOB_ID = " + tagJobId
				+ " AND LOWER(SMSS_JOB_TAGS.JOB_TAG)" + like + ")";
	}

	/**
	 * Writes the condition a filter's search puts on the jobs or the runs, and adds
	 * its values in the order they bind: the search condition, or a group whose
	 * project's name contains the search.
	 *
	 * @param filter          the filter, which has a search
	 * @param searchCondition {@link #JOB_SEARCH_CONDITION} or
	 *                        {@link #RUN_SEARCH_CONDITION}
	 * @param groupColumn     the group the projects' names are matched by
	 * @param values          the values the condition binds, added in order
	 * @return the condition, in parentheses
	 */
	private static String searchConditionFor(ScheduledJobFilter filter, String searchCondition, String groupColumn,
			List<? super String> values) {
		String pattern = likePattern(filter.search());
		StringBuilder search = new StringBuilder("(").append(searchCondition);
		Collections.addAll(values, pattern, pattern, pattern, pattern);
		if (!filter.searchGroups().isEmpty()) {
			// sorted, so the same search writes the same statement
			List<String> groups = filter.searchGroups().stream().sorted().toList();
			search.append(" OR ").append(inCondition(groupColumn, groups, values));
		}
		return search.append(')').toString();
	}

	/**
	 * Writes the condition that a column holds one of a list of values, and adds
	 * the values in the order they bind. A list longer than {@link #IN_LIST_SIZE}
	 * is written as several IN lists joined by OR, as Oracle takes no more than
	 * 1000 values in one.
	 *
	 * @param column the column
	 * @param list   the values the column may hold; not empty
	 * @param values the values the condition binds, added in order
	 * @return the condition, in parentheses
	 */
	static String inCondition(String column, List<String> list, List<? super String> values) {
		StringBuilder condition = new StringBuilder("(");
		for (int start = 0; start < list.size(); start += IN_LIST_SIZE) {
			List<String> part = list.subList(start, Math.min(start + IN_LIST_SIZE, list.size()));
			if (start > 0) {
				condition.append(" OR ");
			}
			condition.append(column).append(" IN (").append(QueryExecutionUtility.placeholders(part.size()))
					.append(')');
			values.addAll(part);
		}
		return condition.append(')').toString();
	}

	/**
	 * Binds the values of a run page's conditions in order: the IS_LATEST flag a
	 * job state subquery takes, the earliest start kept, and text.
	 *
	 * @param statement the statement
	 * @param first     the index of the first value
	 * @param values    the values
	 * @throws SQLException when a value cannot be bound
	 */
	private static void bindValues(PreparedStatement statement, int first, List<Object> values) throws SQLException {
		int index = first;
		for (Object value : values) {
			switch (value) {
			case Boolean flag -> statement.setBoolean(index++, flag);
			case Timestamp time -> statement.setTimestamp(index++, time);
			case String text -> statement.setString(index++, text);
			default -> statement.setObject(index++, value);
			}
		}
	}

	/**
	 * Adds a page's limit and offset to a query as the scheduler database writes
	 * them. Synapse writes the limit alone, as TOP, so there the query reads the
	 * rows of the offset too, and {@link #skipOffset(List, long)} drops them.
	 *
	 * @param query  the query
	 * @param limit  the most rows of the page; 0 or less for every row after the
	 *               offset
	 * @param offset the rows to skip
	 * @return the query with its page
	 */
	private static StringBuilder addPage(StringBuilder query, long limit, long offset) {
		if (writesOffset()) {
			return queryUtil.addLimitOffsetToQuery(query, limit, offset);
		}
		return queryUtil.addLimitOffsetToQuery(query, limit > 0 ? limit + offset : 0, 0);
	}

	/**
	 * Drops the rows of the offset from what a query paged by
	 * {@link #addPage(StringBuilder, long, long)} gives, where the scheduler
	 * database writes no offset.
	 *
	 * @param <T>    the type of a row
	 * @param rows   the rows the query gives
	 * @param offset the rows to skip
	 * @return the page's rows
	 */
	private static <T> List<T> skipOffset(List<T> rows, long offset) {
		if (writesOffset() || offset <= 0) {
			return rows;
		}
		if (offset >= rows.size()) {
			return new ArrayList<>();
		}
		return new ArrayList<>(rows.subList((int) offset, rows.size()));
	}

	/**
	 * Says whether the scheduler database writes the offset of a page. Synapse
	 * writes the limit alone.
	 *
	 * @return false for Synapse
	 */
	private static boolean writesOffset() {
		return queryUtil.getDbType() != RdbmsTypeEnum.SYNAPSE;
	}

	/**
	 * The LIKE pattern that finds text anywhere in a lower case value, with the
	 * characters LIKE reads as wildcards escaped by {@link #LIKE_ESCAPE}. SQL
	 * Server also reads a bracket as the start of a set of characters.
	 *
	 * @param text the text to find
	 * @return the pattern
	 */
	static String likePattern(String text) {
		String escaped = text.toLowerCase(Locale.ROOT).replace(LIKE_ESCAPE, LIKE_ESCAPE + LIKE_ESCAPE)
				.replace("%", LIKE_ESCAPE + "%").replace("_", LIKE_ESCAPE + "_");
		RdbmsTypeEnum type = queryUtil == null ? null : queryUtil.getDbType();
		if (type == RdbmsTypeEnum.SQL_SERVER || type == RdbmsTypeEnum.SYNAPSE) {
			escaped = escaped.replace("[", LIKE_ESCAPE + "[");
		}
		return "%" + escaped + "%";
	}

	/**
	 * Writes the ORDER BY clause of a job page. Jobs with the same value go by name
	 * and then id, and a job with no time comes last either way.
	 *
	 * @param order how the jobs are ordered
	 * @return the clause
	 */
	private static String jobOrderBy(ScheduledJobOrder order) {
		String direction = order.descending() ? " DESC" : " ASC";
		return switch (order.sort()) {
		case NAME -> "ORDER BY " + JOB_NAME_ORDER + direction + ", " + JOB_ID_ORDER + direction;
		case LAST_RUN -> timeOrderBy("SMSS_AUDIT_TRAIL.EXECUTION_START", direction);
		case NEXT_RUN -> timeOrderBy(NEXT_RUN_TIME, direction);
		};
	}

	/**
	 * Writes the ORDER BY clause of a job page ordered by a time.
	 *
	 * @param time      the time, which is null for a job that has none
	 * @param direction the direction, " ASC" or " DESC"
	 * @return the clause
	 */
	private static String timeOrderBy(String time, String direction) {
		return "ORDER BY CASE WHEN " + time + " IS NULL THEN 1 ELSE 0 END, " + time + direction + ", " + JOB_NAME_ORDER
				+ ", " + JOB_ID_ORDER;
	}

	/**
	 * Reads one row of the run history page.
	 *
	 * @param result the current row of {@link #RUN_PAGE_QUERY}
	 * @return the row, keyed as the run history page gives a run
	 * @throws SQLException when a column cannot be read
	 */
	private static Map<String, Object> readRunRow(ResultSet result) throws SQLException {
		Map<String, Object> run = new LinkedHashMap<>();
		run.put(RUN_JOB_ID, result.getString(JOB_ID));
		run.put(RUN_JOB_NAME, result.getString(JOB_NAME));
		run.put(RUN_JOB_GROUP, result.getString(JOB_GROUP));
		run.put(RUN_JOB_DELETED, result.getString(SAVED_JOB_ID_COLUMN) == null);
		run.put(RUN_DUE_AT, formatTime(result.getTimestamp(EXECUTION_DUE)));
		run.put(RUN_STARTED_AT, formatTime(result.getTimestamp(EXECUTION_START)));
		run.put(RUN_ENDED_AT, formatTime(result.getTimestamp(EXECUTION_END)));
		Number durationMs = ValueUtils.toNumberOrNull(result.getString(EXECUTION_DELTA));
		run.put(RUN_DURATION_MS, durationMs == null ? null : durationMs.longValue());
		run.put(RUN_RESULT, result.getString(EXECUTION_RESULT));
		run.put(RUN_TRIGGER, result.getString(EXECUTION_TRIGGER));
		run.put(RUN_REQUESTER_ID, result.getString(REQUESTED_BY));
		run.put(RUN_REQUESTER_TYPE, result.getString(REQUESTED_BY_TYPE));
		run.put(RUN_STEP_COUNT, readInteger(result, STEP_COUNT));
		run.put(RUN_FAILED_STEP_COUNT, readInteger(result, FAILED_STEP_COUNT));
		run.put(RUN_ERROR_MESSAGE, result.getString(ERROR_MESSAGE));
		run.put(RUN_SKIPPED_COUNT, readInteger(result, SKIPPED_COUNT));
		run.put(RUN_SKIP_REASON, result.getString(SKIP_REASON));
		Object output = result.getObject(SCHEDULER_OUTPUT);
		run.put(RUN_OUTPUT, output instanceof Clob clob ? AbstractSqlQueryUtil.flushClobToString(clob)
				: ValueUtils.toStringOrNull(output));
		return run;
	}

	/**
	 * Reads a whole number column of the current row.
	 *
	 * @param result the current row
	 * @param column the column
	 * @return the number, or null when the column is null
	 * @throws SQLException when the column cannot be read
	 */
	private static Integer readInteger(ResultSet result, String column) throws SQLException {
		int value = result.getInt(column);
		return result.wasNull() ? null : value;
	}

	/**
	 * Gives a time the scheduler tables keep in UTC as an ISO instant.
	 *
	 * @param timestamp the time, or null
	 * @return the instant, or null when there is no time
	 */
	private static String formatTime(Timestamp timestamp) {
		return timestamp == null ? null : Utility.getSqlTimestampToString(timestamp);
	}

	/**
	 * Snapshot of audit-trail derived stats over a time window, the job with the
	 * longest current consecutive-failure streak inside that window, and the
	 * window's runs slot by slot.
	 *
	 * @param totalRuns                the runs that started
	 * @param failures                 the runs whose pixel had a failed step
	 * @param endpointErrors           the runs the scheduler endpoint failed
	 * @param skippedRuns              the run times schedules dropped
	 * @param avgDurationMs            the mean duration of the runs
	 * @param p95DurationMs            the 95th percentile of their durations
	 * @param worstJobId               the job with the longest current streak of
	 *                                 failed runs
	 * @param worstJobName             that job's name
	 * @param worstConsecutiveFailures the length of that streak
	 * @param timelineSlotUnit         how long each slot of the timeline is
	 * @param timeline                 the window's runs slot by slot, first to last
	 */
	public record SchedulerAuditStats(long totalRuns, long failures, long endpointErrors, long skippedRuns,
			long avgDurationMs, long p95DurationMs, String worstJobId, String worstJobName,
			long worstConsecutiveFailures, ChronoUnit timelineSlotUnit, List<SchedulerRunTimeline.Slot> timeline) {
	}

	/**
	 * Aggregates audit-trail rows whose EXECUTION_START is at or after windowStart:
	 * the runs that started, those that failed and those the scheduler endpoint
	 * failed, the run times schedules dropped, mean and p95 of EXECUTION_DELTA
	 * (ms), and the job whose latest sequence of failed runs is the longest. A run
	 * the scheduler endpoint failed tells nothing of its job's pixel, so it neither
	 * adds to that sequence nor ends it. The rows through windowEnd are also
	 * counted slot by slot, as {@link SchedulerRunTimeline} describes. A row is
	 * named by its job, or by the name the row keeps when its job is deleted, and
	 * the rows of {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left
	 * out. Rows are streamed in (JOB_ID, EXECUTION_START DESC) order so each job's
	 * current failure streak is computed in a single pass, in one read on the
	 * shared executor.
	 *
	 * <p>
	 * A failed read is logged and the stats cover the rows counted before it, so a
	 * cursor failure partway through returns partial totals; a connection that
	 * cannot be acquired returns empty stats.
	 *
	 * @param windowStart earliest EXECUTION_START counted, inclusive
	 * @param windowEnd   latest EXECUTION_START the timeline counts, inclusive
	 * @param zone        the time zone the timeline's slots start in
	 * @return the stats over the rows read
	 */
	public static SchedulerAuditStats computeSchedulerAuditStats(Instant windowStart, Instant windowEnd, ZoneId zone) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		AuditStatsAccumulator stats = new AuditStatsAccumulator(new SchedulerRunTimeline(windowStart, windowEnd, zone));
		try {
			QueryExecutionUtility.read(schedulerDb, conn -> {
				try (PreparedStatement ps = conn.prepareStatement(SCHEDULER_AUDIT_STATS_QUERY)) {
					ps.setTimestamp(1, toUtcTimestamp(windowStart));
					ps.setString(2, COLLABORATION_ROUTINES_GROUP);
					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							// SMSS_AUDIT_TRAIL keeps its times in UTC
							Timestamp startedAt = rs.getTimestamp("EXECUTION_START");
							stats.add(rs.getString("JOB_ID"),
									startedAt == null ? null : startedAt.toLocalDateTime().toInstant(ZoneOffset.UTC),
									JobRunResult.read(rs.getString("EXECUTION_RESULT")), rs.getInt("SKIPPED_COUNT"),
									rs.getString("EXECUTION_DELTA"), rs.getString("JOB_NAME"));
						}
					}
				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to query scheduler audit stats: {}", e.getMessage(), e);
		}
		return stats.toStats();
	}

	/**
	 * Running totals for
	 * {@link #computeSchedulerAuditStats(Instant, Instant, ZoneId)}. They live
	 * outside the read so the rows counted before a failure still produce stats.
	 * Rows must arrive in (JOB_ID, EXECUTION_START DESC) order.
	 */
	private static final class AuditStatsAccumulator {

		private final SchedulerRunTimeline timeline;

		private long totalRuns = 0;
		private long failures = 0;
		private long endpointErrors = 0;
		private long skippedRuns = 0;
		private final List<Long> durations = new ArrayList<>();

		private String currentJobId = null;
		private String currentJobName = null;
		private boolean stillCountingStreak = false;
		private long currentStreak = 0;
		private long worstStreak = 0;
		private String worstJobId = null;
		private String worstJobName = null;

		/**
		 * Makes empty totals.
		 *
		 * @param timeline the slots to count the rows in
		 */
		private AuditStatsAccumulator(SchedulerRunTimeline timeline) {
			this.timeline = timeline;
		}

		/**
		 * Counts one audit-trail row. A row of run times a schedule dropped adds those
		 * times to the skipped runs and nothing else, as no run started. A row with no
		 * result is not counted. A job's streak is its failed runs back to its last
		 * success, and a run the scheduler endpoint failed neither adds to it nor ends
		 * it.
		 *
		 * @param jobId        the run's job id
		 * @param startedAt    the row's EXECUTION_START, or null when it has none
		 * @param result       how the run ended, or null when the row keeps no result
		 * @param skippedCount the run times the row says were dropped
		 * @param deltaStr     the run's EXECUTION_DELTA in ms, as stored
		 * @param jobName      the job's name, or the name the row keeps when the job is
		 *                     deleted
		 */
		private void add(String jobId, Instant startedAt, JobRunResult result, int skippedCount, String deltaStr,
				String jobName) {
			if (result == null) {
				return;
			}
			timeline.add(startedAt, result, skippedCount);
			if (result == JobRunResult.SKIPPED) {
				skippedRuns += Math.max(skippedCount, 1);
				return;
			}
			totalRuns++;
			if (result == JobRunResult.FAILED) {
				failures++;
			} else if (result == JobRunResult.ENDPOINT_ERROR) {
				endpointErrors++;
			}
			if (deltaStr != null) {
				try {
					durations.add(Long.parseLong(deltaStr.trim()));
				} catch (NumberFormatException ignore) {
					// legacy rows may store non-numeric values; skip
				}
			}

			if (jobId != null && !jobId.equals(currentJobId)) {
				currentJobId = jobId;
				currentJobName = jobName;
				currentStreak = 0;
				stillCountingStreak = true;
			}
			if (stillCountingStreak) {
				if (result == JobRunResult.FAILED) {
					currentStreak++;
					if (currentStreak > worstStreak) {
						worstStreak = currentStreak;
						worstJobId = currentJobId;
						worstJobName = currentJobName;
					}
				} else if (result == JobRunResult.SUCCESS) {
					stillCountingStreak = false;
				}
			}
		}

		/**
		 * Builds the stats from the rows counted so far.
		 *
		 * @return the run, failure, endpoint error and skipped run counts, the mean and
		 *         p95 duration, the job with the longest current failure streak, and
		 *         the timeline
		 */
		private SchedulerAuditStats toStats() {
			long avg = 0;
			long p95 = 0;
			if (!durations.isEmpty()) {
				long sum = 0;
				for (long d : durations) {
					sum += d;
				}
				avg = sum / durations.size();
				Collections.sort(durations);
				int idx = (int) Math.ceil(durations.size() * 0.95) - 1;
				if (idx < 0) {
					idx = 0;
				} else if (idx >= durations.size()) {
					idx = durations.size() - 1;
				}
				p95 = durations.get(idx);
			}

			return new SchedulerAuditStats(totalRuns, failures, endpointErrors, skippedRuns, avg, p95, worstJobId,
					worstJobName, worstStreak, timeline.getSlotUnit(), timeline.getSlots());
		}
	}

	/**
	 * Counts the triggers that are late: neither paused nor complete, with a next
	 * fire time already passed. The triggers of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left out.
	 *
	 * @param beforeEpochMillis upper bound (typically "now") for NEXT_FIRE_TIME
	 * @return count of non-paused, non-complete triggers whose NEXT_FIRE_TIME has
	 *         already passed; 0 on query failure (error logged)
	 */
	public static long getOverdueTriggerCount(long beforeEpochMillis) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			return java.util.Objects
					.requireNonNullElse(QueryExecutionUtility.queryOne(schedulerDb, OVERDUE_TRIGGER_COUNT_QUERY, ps -> {
						ps.setLong(1, beforeEpochMillis);
						ps.setString(2, COLLABORATION_ROUTINES_GROUP);
					}, rs -> rs.getLong(1)), 0L);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to query overdue trigger count: {}", e.getMessage(), e);
		}
		return 0L;
	}

	/**
	 * Gives when a schedule next fires: the earliest next fire time of the triggers
	 * neither paused nor complete. The triggers of
	 * {@link SchedulerConstants#COLLABORATION_ROUTINES_GROUP} are left out.
	 *
	 * @param afterEpochMillis lower bound (typically "now") for NEXT_FIRE_TIME
	 * @return earliest upcoming NEXT_FIRE_TIME across non-paused triggers, or null
	 *         when nothing is scheduled or on query failure (error logged)
	 */
	public static Long getNextScheduledRunTime(long afterEpochMillis) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		try {
			return QueryExecutionUtility.queryOne(schedulerDb, NEXT_SCHEDULED_RUN_QUERY, ps -> {
				ps.setLong(1, afterEpochMillis);
				ps.setString(2, COLLABORATION_ROUTINES_GROUP);
			}, rs -> {
				long next = rs.getLong(1);
				if (!rs.wasNull() && next > 0) {
					return next;
				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to query next trigger fire time: {}", e.getMessage(), e);
		}
		return null;
	}

	/**
	 * Reads one row of the {@link #BASE_JOB_DETAILS_QUERY} ResultSet into a
	 * flattened job map, appended to {@code jobMap} keyed by
	 * {@code JobKey.toString()}. The map holds:
	 * <ul>
	 * <li>the owner (USER_ID, USER_TYPE), the job's id, group, name, tags, cron
	 * expression and time zone, its recipe and recipe parameters decoded from their
	 * BLOB columns, {@code triggerOnLoad}, its {@link JobOverlap} as
	 * {@code overlap}, and its wait limit in minutes as {@code maxWaitMinutes}, or
	 * null when it has none ({@link JobRunWaitLimit});</li>
	 * <li>from its last run, PREV_FIRE_TIME as a display string, and when it has
	 * one, {@code lastRunAt} as an ISO instant, {@code lastRunResult},
	 * {@code lastRunDurationMs} and {@code lastRunError};</li>
	 * <li>from Quartz, the state of its cron trigger as {@code triggerState}, when
	 * its oldest run still going started as {@code runningSince}, NEXT_FIRE_TIME as
	 * a display string, and {@code nextRunAt} as an ISO instant when its schedule
	 * runs and has a next time, as {@link #NEXT_RUN_TIME} orders the jobs.</li>
	 * </ul>
	 * A BLOB whose content cannot be read leaves that field empty, as described in
	 * {@link #readLobField(ResultSet, String, String)}.
	 *
	 * @param jobMap accumulator the caller passes in; mutated in place
	 * @param result the current row of the audit/recipes query
	 * @throws SQLException when a column cannot be read from the row
	 */
	private static void fillJobDetailsMap(Map<String, Map<String, String>> jobMap, ResultSet result)
			throws SQLException {
		Map<String, String> jobDetailsMap = new HashMap<>();

		String userId = result.getString(USER_ID);
		String userType = result.getString(USER_TYPE);
		String jobId = result.getString(JOB_ID);
		String jobTags = result.getString(JOB_TAGS);
		String jobName = result.getString(JOB_NAME);
		String jobGroup = result.getString(JOB_GROUP);
		String cronExpression = result.getString(CRON_EXPRESSION);
		String cronTimeZone = result.getString(CRON_TIMEZONE);
		BigInteger nextExecTime = null;
		BigDecimal nExecTimeD = result.getBigDecimal(NEXT_FIRE_TIME);
		String tiggerState = result.getString(TRIGGER_STATE);
		Timestamp previousRun = result.getTimestamp(EXECUTION_START);
		String previousRunDelta = result.getString(EXECUTION_DELTA);
		String previousRunResult = result.getString(EXECUTION_RESULT);
		String previousRunError = result.getString(ERROR_MESSAGE);
		BigDecimal runningSince = result.getBigDecimal(RUNNING_SINCE_COLUMN);
		boolean triggerOnLoad = result.getBoolean(TRIGGER_ON_LOAD);
		Integer maxWaitMinutes = readInteger(result, MAX_WAIT_MINUTES);
		// read as Quartz reads it; a job with no Quartz rows reads as ALLOW
		JobOverlap overlap = JobOverlap.of(result.getBoolean(IS_NONCONCURRENT), result.getInt(MISFIRE_INSTR));

		if (nExecTimeD != null) {
			nextExecTime = nExecTimeD.toBigInteger();
		}

		String recipe = readLobField(result, PIXEL_RECIPE, jobId);
		String recipeParameters = readLobField(result, PIXEL_RECIPE_PARAMETERS, jobId);

		jobDetailsMap.put(USER_ID, userId);
		jobDetailsMap.put(USER_TYPE, userType);
		jobDetailsMap.put(ReactorKeysEnum.JOB_ID.getKey(), jobId);
		jobDetailsMap.put(ReactorKeysEnum.JOB_GROUP.getKey(), jobGroup);
		jobDetailsMap.put(ReactorKeysEnum.JOB_NAME.getKey(), jobName);
		jobDetailsMap.put(ReactorKeysEnum.JOB_TAGS.getKey(), jobTags);
		jobDetailsMap.put(ReactorKeysEnum.CRON_EXPRESSION.getKey(), cronExpression);
		jobDetailsMap.put(ReactorKeysEnum.CRON_TZ.getKey(), cronTimeZone);
		jobDetailsMap.put(ReactorKeysEnum.RECIPE.getKey(), recipe);
		jobDetailsMap.put(ReactorKeysEnum.RECIPE_PARAMETERS.getKey(), recipeParameters);
		jobDetailsMap.put(ScheduleJobReactor.TRIGGER_ON_LOAD, String.valueOf(triggerOnLoad));
		jobDetailsMap.put(ReactorKeysEnum.OVERLAP.getKey(), overlap.name());
		jobDetailsMap.put(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey(),
				maxWaitMinutes == null ? null : String.valueOf(maxWaitMinutes));
		// setting the prev_fire_time fom the smss audit table
		if (previousRun != null) {
			jobDetailsMap.put(PREV_FIRE_TIME, previousRun.toString());
			// SMSS_AUDIT_TRAIL keeps its times in UTC
			jobDetailsMap.put(LAST_RUN_AT, Utility.getSqlTimestampToString(previousRun));
			if (previousRunResult != null) {
				jobDetailsMap.put(LAST_RUN_RESULT, previousRunResult);
			}
			if (previousRunDelta != null) {
				jobDetailsMap.put(LAST_RUN_DURATION_MS, previousRunDelta);
			}
			if (previousRunError != null) {
				jobDetailsMap.put(LAST_RUN_ERROR, previousRunError);
			}
		} else {
			jobDetailsMap.put(PREV_FIRE_TIME, "N/A");
		}
		// a job with no cron trigger has no state to give
		if (tiggerState != null) {
			jobDetailsMap.put(TRIGGER_STATE_KEY, tiggerState);
		}
		if (runningSince != null) {
			jobDetailsMap.put(RUNNING_SINCE,
					DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochMilli(runningSince.longValue())));
		}

		// add next fire time; a job paused while one of its runs holds its trigger is
		// PAUSED_BLOCKED
		if (nextExecTime != null && !"PAUSED".equals(tiggerState) && !"PAUSED_BLOCKED".equals(tiggerState)) {
			if (nextExecTime.intValue() == -1) {
				jobDetailsMap.put(NEXT_FIRE_TIME, "EXECUTING");
			} else {
				Instant instant = Instant.ofEpochMilli(nextExecTime.longValue());
				DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
				jobDetailsMap.put(NEXT_FIRE_TIME, fmt
						.format(instant.atZone(TimeZone.getTimeZone(Utility.getApplicationTimeZoneId()).toZoneId())));
				// a schedule in ERROR does not run, so it has no next run
				boolean scheduleRuns = tiggerState != null && !"ERROR".equals(tiggerState);
				if (scheduleRuns && nextExecTime.signum() > 0) {
					jobDetailsMap.put(NEXT_RUN_AT, DateTimeFormatter.ISO_INSTANT.format(instant));
				}
			}
		} else {
			jobDetailsMap.put(NEXT_FIRE_TIME, "INACTIVE");
		}
		// add to the job map
		JobKey jobKey = JobKey.jobKey(jobId, jobGroup);
		jobMap.put(jobKey.toString(), jobDetailsMap);
	}

	/**
	 * Reads one BLOB column of the current job row as text. A failure reading the
	 * BLOB's content is logged and the field is left null, so the rest of the row
	 * is still listed. A JDBC failure reading the column from the row propagates to
	 * the read that owns the cursor.
	 *
	 * @param result the current row of the job-details query
	 * @param column the BLOB column to read
	 * @param jobId  the row's job id, for the log
	 * @return the column's text, or null when it is null or its content cannot be
	 *         read
	 * @throws SQLException when the column cannot be read from the row
	 */
	private static String readLobField(ResultSet result, String column, String jobId) throws SQLException {
		try {
			return queryUtil.handleBlobRetrieval(result, column);
		} catch (IOException e) {
			classLogger.error("Failed to read {} blob for jobId '{}': {}", column, jobId, e.getMessage(), e);
			return null;
		}
	}

	/**
	 * Fires every SMSS_JOB_RECIPES row marked TRIGGER_ON_LOAD=true once. Called
	 * after the scheduler is started so opt-in jobs run at server boot. No-op on a
	 * clustered scheduler - one node fires for the cluster and we do not want every
	 * node to duplicate the run.
	 *
	 * <p>
	 * The rows are read in one read on the shared executor, and the jobs are fired
	 * only after the read completes. A failed read is logged and fires no job. A
	 * job that Quartz cannot fire is logged and ends the firing; the jobs before it
	 * have already been fired.
	 */
	public static void executeAllTriggerOnLoads() {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		if (ClusterUtil.IS_CLUSTERED_SCHEDULER) {
			return;
		}

		Scheduler scheduler = SchedulerFactorySingleton.getInstance().getScheduler();
		List<TriggerOnLoadJob> jobs;
		try {
			jobs = QueryExecutionUtility.queryList(schedulerDb, SELECT_TRIGGER_ON_LOAD_QUERY,
					statement -> statement.setBoolean(1, true), result -> new TriggerOnLoadJob(result.getString(JOB_ID),
							result.getString(JOB_NAME), result.getString(JOB_GROUP)));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to query trigger-on-load jobs from SMSS_JOB_RECIPES: {}", e.getMessage(), e);
			return;
		}

		try {
			for (TriggerOnLoadJob job : jobs) {
				JobKey jobKey = JobKey.jobKey(job.jobId(), job.jobGroup());
				classLogger.info("Triggering job on startup {}", Utility.cleanLogString(job.jobName()));
				scheduler.triggerJob(jobKey, JobRunTrigger.STARTUP.jobData());
			}

			classLogger.info("All trigger on load jobs executed successfully");
		} catch (SchedulerException se) {
			classLogger.error("Failed to fire trigger-on-load job: {}", se.getMessage(), se);
		}
	}

	/**
	 * A SMSS_JOB_RECIPES row marked TRIGGER_ON_LOAD, read before its job is fired.
	 *
	 * @param jobId    Quartz job id
	 * @param jobName  user-facing job name, for the log
	 * @param jobGroup Quartz job group
	 */
	private record TriggerOnLoadJob(String jobId, String jobName, String jobGroup) {
	}

	/**
	 * Starts the given Quartz scheduler if it isn't already started. Errors are
	 * logged; callers can continue without throwing because Quartz will resurface
	 * the failure on subsequent operations.
	 *
	 * @param scheduler scheduler to start
	 */
	public static void startScheduler(Scheduler scheduler) {
		try {
			classLogger.info("Scheduler starting up...");
			if (!scheduler.isStarted()) {
				scheduler.start();
			}
			classLogger.info("Scheduler started at {}", new Date());
		} catch (SchedulerException se) {
			classLogger.error("Failed to start scheduler: {}", se.getMessage(), se);
		}
	}

	/**
	 * Validates the three required inputs for scheduling/editing a job. Throws
	 * {@link IllegalArgumentException} with a user-facing message when any input is
	 * missing or the cron expression is malformed.
	 *
	 * @param jobName        non-empty job name
	 * @param jobGroup       non-empty job group
	 * @param cronExpression Quartz-compatible cron expression
	 */
	public static void validateInput(String jobName, String jobGroup, String cronExpression) {
		if (jobName == null || jobName.length() <= 0) {
			throw new IllegalArgumentException("Must provide job name");
		}

		if (jobGroup == null || jobGroup.length() <= 0) {
			throw new IllegalArgumentException("Must provide job group");
		}

		if (!CronExpression.isValidExpression(cronExpression)) {
			throw new IllegalArgumentException("Must provide a valid cron expression!");
		}
	}

	/**
	 * Reads the recipe a job runs: the pixel text as the caller wrote it, trimmed.
	 * Text whose percent signs are no encoding, such as a LIKE pattern, is kept as
	 * it is. Only a recipe that is entirely URI-encoded, as
	 * {@code encodeURIComponent} writes it, is decoded first; see
	 * {@link Utility#decodeURIComponentWhenEncoded(String)}.
	 *
	 * @param recipe the recipe as sent
	 * @return the recipe to store and run
	 * @throws IllegalArgumentException when the recipe is missing or blank
	 */
	public static String readRecipe(String recipe) {
		return ValueUtils.requireNonBlank(Utility.decodeURIComponentWhenEncoded(ValueUtils.trimToEmpty(recipe)),
				"Must provide a recipe");
	}

	/**
	 * Reads the pixel a job runs before its recipe, read the same way as
	 * {@link #readRecipe(String)}.
	 *
	 * @param recipeParameters the parameters as sent, or null for none
	 * @return the parameters to store and run, or empty for none
	 */
	public static String readRecipeParameters(String recipeParameters) {
		return ValueUtils.trimToEmpty(Utility.decodeURIComponentWhenEncoded(ValueUtils.trimToEmpty(recipeParameters)));
	}

	/**
	 * Creates the eleven Quartz scheduler tables (QRTZ_CALENDARS,
	 * QRTZ_CRON_TRIGGERS, QRTZ_FIRED_TRIGGERS, QRTZ_PAUSED_TRIGGER_GRPS,
	 * QRTZ_SCHEDULER_STATE, QRTZ_LOCKS, QRTZ_JOB_DETAILS, QRTZ_SIMPLE_TRIGGERS,
	 * QRTZ_SIMPROP_TRIGGERS, QRTZ_BLOB_TRIGGERS, QRTZ_TRIGGERS). When the rdbms
	 * supports {@code CREATE TABLE IF NOT EXISTS} the helper uses that single
	 * statement per table; otherwise it queries the metadata first and only issues
	 * a CREATE on missing tables.
	 *
	 * @param connection live JDBC connection to the scheduler db
	 * @param database   database name (used for metadata lookups)
	 * @param schema     schema name (used for metadata lookups)
	 */
	private static void createQuartzTables(Connection connection, String database, String schema) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		AbstractSqlQueryUtil queryUtil = schedulerDb.getQueryUtil();

		boolean allowIfExistsTable = queryUtil.allowsIfExistsTableSyntax();
		boolean allowIfExistsIndexs = queryUtil.allowIfExistsIndexSyntax();
		final String INTEGER_DATATYPE = queryUtil.getIntegerDataTypeName();
		final String BOOLEAN_DATATYPE = queryUtil.getBooleanDataTypeName();
		final String IMAGE_DATATYPE = queryUtil.getImageDataTypeName();

		String[] colNames = null;
		String[] types = null;
		Object[] constraints = null;

		try {
			// QRTZ_CALENDARS
			colNames = new String[] { SCHED_NAME, CALENDAR_NAME, CALENDAR };
			types = new String[] { VARCHAR_120, VARCHAR_200, IMAGE_DATATYPE };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL };
			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_CALENDARS, colNames,
						types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_CALENDARS, database, schema)) {
					// make the table
					schedulerDb.insertData(
							queryUtil.createTableWithCustomConstraints(QRTZ_CALENDARS, colNames, types, constraints));
				}
			}

			// QRTZ_CRON_TRIGGERS
			colNames = new String[] { SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, CRON_EXPRESSION, TIME_ZONE_ID };
			types = new String[] { VARCHAR_120, VARCHAR_200, VARCHAR_200, VARCHAR_120, VARCHAR_80 };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, null };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_CRON_TRIGGERS,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_CRON_TRIGGERS, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_CRON_TRIGGERS, colNames,
							types, constraints));
				}
			}

			// QRTZ_FIRED_TRIGGERS
			colNames = new String[] { SCHED_NAME, ENTRY_ID, TRIGGER_NAME, TRIGGER_GROUP, INSTANCE_NAME, FIRED_TIME,
					SCHED_TIME, PRIORITY, STATE, JOB_NAME, JOB_GROUP, IS_NONCONCURRENT, REQUESTS_RECOVERY };
			types = new String[] { VARCHAR_120, VARCHAR_95, VARCHAR_200, VARCHAR_200, VARCHAR_200, BIGINT, BIGINT,
					INTEGER_DATATYPE, VARCHAR_16, VARCHAR_200, VARCHAR_200, BOOLEAN_DATATYPE, BOOLEAN_DATATYPE };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL,
					NOT_NULL, null, null, null, null };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_FIRED_TRIGGERS,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_FIRED_TRIGGERS, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_FIRED_TRIGGERS, colNames,
							types, constraints));
				}
			}

			// QRTZ_PAUSED_TRIGGER_GRPS
			colNames = new String[] { SCHED_NAME, TRIGGER_GROUP };
			types = new String[] { VARCHAR_120, VARCHAR_200 };
			constraints = new String[] { NOT_NULL, NOT_NULL };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_PAUSED_TRIGGER_GRPS,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_PAUSED_TRIGGER_GRPS, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_PAUSED_TRIGGER_GRPS,
							colNames, types, constraints));
				}
			}

			// QRTZ_SCHEDULER_STATE
			colNames = new String[] { SCHED_NAME, INSTANCE_NAME, LAST_CHECKIN_TIME, CHECKIN_INTERVAL };
			types = new String[] { VARCHAR_120, VARCHAR_200, BIGINT, BIGINT };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_SCHEDULER_STATE,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_SCHEDULER_STATE, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_SCHEDULER_STATE, colNames,
							types, constraints));
				}
			}

			// QRTZ_LOCKS
			colNames = new String[] { SCHED_NAME, LOCK_NAME };
			types = new String[] { VARCHAR_120, VARCHAR_40 };
			constraints = new String[] { NOT_NULL, NOT_NULL };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_LOCKS, colNames,
						types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_LOCKS, database, schema)) {
					// make the table
					schedulerDb.insertData(
							queryUtil.createTableWithCustomConstraints(QRTZ_LOCKS, colNames, types, constraints));
				}
			}

			// QRTZ_JOB_DETAILS
			colNames = new String[] { SCHED_NAME, JOB_NAME, JOB_GROUP, DESCRIPTION, JOB_CLASS_NAME, IS_DURABLE,
					IS_NONCONCURRENT, IS_UPDATE_DATA, REQUESTS_RECOVERY, JOB_DATA };
			types = new String[] { VARCHAR_120, VARCHAR_200, VARCHAR_200, VARCHAR_250, VARCHAR_250, BOOLEAN_DATATYPE,
					BOOLEAN_DATATYPE, BOOLEAN_DATATYPE, BOOLEAN_DATATYPE, IMAGE_DATATYPE };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, null, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL,
					NOT_NULL, null };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_JOB_DETAILS, colNames,
						types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_JOB_DETAILS, database, schema)) {
					// make the table
					schedulerDb.insertData(
							queryUtil.createTableWithCustomConstraints(QRTZ_JOB_DETAILS, colNames, types, constraints));
				}
			}

			// QRTZ_SIMPLE_TRIGGERS
			colNames = new String[] { SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, REPEAT_COUNT, REPEAT_INTERVAL,
					TIMES_TRIGGERED };
			types = new String[] { VARCHAR_120, VARCHAR_200, VARCHAR_200, BIGINT, BIGINT, BIGINT };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_SIMPLE_TRIGGERS,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_SIMPLE_TRIGGERS, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_SIMPLE_TRIGGERS, colNames,
							types, constraints));
				}
			}

			// QRTZ_SIMPROP_TRIGGERS
			colNames = new String[] { SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, STR_PROP_1, STR_PROP_2, STR_PROP_3,
					INT_PROP_1, INT_PROP_2, LONG_PROP_1, LONG_PROP_2, DEC_PROP_1, DEC_PROP_2, BOOL_PROP_1,
					BOOL_PROP_2 };
			types = new String[] { VARCHAR_120, VARCHAR_200, VARCHAR_200, VARCHAR_512, VARCHAR_512, VARCHAR_512,
					INTEGER_DATATYPE, INTEGER_DATATYPE, BIGINT, BIGINT, NUMERIC_13_4, NUMERIC_13_4, BOOLEAN_DATATYPE,
					BOOLEAN_DATATYPE };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, null, null, null, null, null, null, null, null,
					null, null, null };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_SIMPROP_TRIGGERS,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_SIMPROP_TRIGGERS, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_SIMPROP_TRIGGERS, colNames,
							types, constraints));
				}
			}

			// QRTZ_BLOB_TRIGGERS
			colNames = new String[] { SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, BLOB_DATA };
			types = new String[] { VARCHAR_120, VARCHAR_200, VARCHAR_200, IMAGE_DATATYPE };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, null };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_BLOB_TRIGGERS,
						colNames, types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_BLOB_TRIGGERS, database, schema)) {
					// make the table
					schedulerDb.insertData(queryUtil.createTableWithCustomConstraints(QRTZ_BLOB_TRIGGERS, colNames,
							types, constraints));
				}
			}

			// QRTZ_TRIGGERS
			colNames = new String[] { SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, JOB_NAME, JOB_GROUP, DESCRIPTION,
					NEXT_FIRE_TIME, PREV_FIRE_TIME, PRIORITY, TRIGGER_STATE, TRIGGER_TYPE, START_TIME, END_TIME,
					CALENDAR_NAME, MISFIRE_INSTR, JOB_DATA };
			types = new String[] { VARCHAR_120, VARCHAR_200, VARCHAR_200, VARCHAR_200, VARCHAR_200, VARCHAR_250, BIGINT,
					BIGINT, INTEGER_DATATYPE, VARCHAR_16, VARCHAR_8, BIGINT, BIGINT, VARCHAR_200, SMALLINT,
					IMAGE_DATATYPE };
			constraints = new String[] { NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, NOT_NULL, null, null, null, null,
					NOT_NULL, NOT_NULL, NOT_NULL, null, null, null, null };

			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExistsWithCustomConstraints(QRTZ_TRIGGERS, colNames,
						types, constraints));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, QRTZ_TRIGGERS, database, schema)) {
					// make the table
					schedulerDb.insertData(
							queryUtil.createTableWithCustomConstraints(QRTZ_TRIGGERS, colNames, types, constraints));
				}
			}
		} catch (Exception se) {
			classLogger.error("Failed to create one or more Quartz scheduler tables: {}", se.getMessage(), se);
		}
	}

	/**
	 * Changes back to INTEGER the Quartz columns that scheduler databases created
	 * from 2026-09-19 made BOOLEAN. Postgres rejects Quartz's integer write to
	 * them, so no trigger could be stored there, which also means those tables hold
	 * no rows; other databases coerce the value, so only Postgres is changed.
	 *
	 * @param connection live JDBC connection to the scheduler db
	 * @param database   database name (used for metadata lookups)
	 * @param schema     schema name (used for metadata lookups)
	 */
	static void repairQuartzIntegerColumns(Connection connection, String database, String schema) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		if (schedulerDb.getQueryUtil().getDbType() != RdbmsTypeEnum.POSTGRES) {
			return;
		}
		String[][] columns = { { QRTZ_TRIGGERS, PRIORITY }, { QRTZ_FIRED_TRIGGERS, PRIORITY },
				{ QRTZ_SIMPROP_TRIGGERS, INT_PROP_1 }, { QRTZ_SIMPROP_TRIGGERS, INT_PROP_2 } };
		for (String[] column : columns) {
			String table = column[0];
			String name = column[1];
			// unquoted names are stored lowercase, and
			// pgjdbc reports a boolean column as BIT
			try (ResultSet rs = connection.getMetaData().getColumns(database, schema, table.toLowerCase(),
					name.toLowerCase())) {
				if (rs.next() && (rs.getInt("DATA_TYPE") == Types.BIT || rs.getInt("DATA_TYPE") == Types.BOOLEAN)) {
					classLogger.info("Changing {}.{} from BOOLEAN to INTEGER", table, name);
					schedulerDb.insertData("ALTER TABLE " + table + " ALTER COLUMN " + name + " TYPE INTEGER USING "
							+ name + "::INTEGER");
				}
			} catch (Exception e) {
				classLogger.error("Failed to change {}.{} to INTEGER: {}", table, name, e.getMessage(), e);
			}
		}
	}

	/**
	 * Creates the SMSS-side scheduler tables (SMSS_JOB_RECIPES, SMSS_JOB_TAGS,
	 * SMSS_AUDIT_TRAIL, SMSS_EXECUTION). Each table is created by one DDL statement
	 * gated by IF NOT EXISTS or a table existence check, and SMSS_JOB_RECIPES and
	 * SMSS_AUDIT_TRAIL get each column they lack, such as the owner's login type or
	 * a job's wait limit, empty on the rows they hold, so the method can be re-run
	 * on every startup. It copies or backfills no rows.
	 *
	 * @param connection live JDBC connection to the scheduler db
	 * @param database   database name (used for metadata lookups)
	 * @param schema     schema name (used for metadata lookups)
	 */
	static void createSemossTables(Connection connection, String database, String schema) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		AbstractSqlQueryUtil queryUtil = schedulerDb.getQueryUtil();
		boolean allowIfExistsTable = queryUtil.allowsIfExistsTableSyntax();
		boolean allowIfExistsIndexs = queryUtil.allowIfExistsIndexSyntax();
		final String TIMESTAMP_DATATYPE = queryUtil.getDateWithTimeDataType();
		final String BLOB_DATATYPE = queryUtil.getBlobDataTypeName();
		final String BOOLEAN_DATATYPE = queryUtil.getBooleanDataTypeName();
		final String CLOB_DATATYPE = queryUtil.getClobDataTypeName();
		final String INTEGER_DATATYPE = queryUtil.getIntegerDataTypeName();

		String[] colNames = null;
		String[] types = null;
		Object[] constraints = null;

		try {
			// SMSS_JOB_RECIPES
			colNames = new String[] { USER_ID, USER_TYPE, JOB_ID, JOB_NAME, JOB_GROUP, CRON_EXPRESSION, CRON_TIMEZONE,
					PIXEL_RECIPE, PIXEL_RECIPE_PARAMETERS, JOB_CATEGORY, TRIGGER_ON_LOAD, MAX_WAIT_MINUTES };
			types = new String[] { VARCHAR_120, VARCHAR_120, VARCHAR_200, VARCHAR_200, VARCHAR_200, VARCHAR_250,
					VARCHAR_120, BLOB_DATATYPE, BLOB_DATATYPE, VARCHAR_200, BOOLEAN_DATATYPE, INTEGER_DATATYPE };
			constraints = new String[] { NOT_NULL, null, NOT_NULL, NOT_NULL, NOT_NULL, null, null, null, null, null,
					null, null };

			if (allowIfExistsTable) {
				String sql = queryUtil.createTableIfNotExistsWithCustomConstraints(SMSS_JOB_RECIPES, colNames, types,
						constraints);
				classLogger.info("Running sql: {}", sql);
				schedulerDb.insertData(sql);
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, SMSS_JOB_RECIPES, database, schema)) {
					// make the table
					String sql = queryUtil.createTableWithCustomConstraints(SMSS_JOB_RECIPES, colNames, types,
							constraints);
					classLogger.info("Running sql: {}", sql);
					schedulerDb.insertData(sql);
				}
			}
			List<String> recipeColumns = queryUtil.getTableColumns(connection, SMSS_JOB_RECIPES, database, schema);
			// a table that lacks any of these columns, such as the owner's login type or
			// the wait limit, gets it, empty on the jobs it already holds: no login type
			// until the fill gives them one, and no wait limit. A read of its columns that
			// fails gives none, and then no column is added
			for (int i = 0; i < colNames.length && !recipeColumns.isEmpty(); i++) {
				if (!recipeColumns.contains(colNames[i])) {
					String sql = queryUtil.alterTableAddColumn(SMSS_JOB_RECIPES, colNames[i], types[i]);
					classLogger.info("Running sql: {}", sql);
					schedulerDb.insertData(sql);
				}
			}
			SchedulerRunColumnsAndUiStateMigration.dropUiStateColumn(schedulerDb, queryUtil, recipeColumns);

			// SMSS_JOB_TAGS
			colNames = new String[] { JOB_ID, JOB_TAG };
			types = new String[] { VARCHAR_200, VARCHAR_200 };
			constraints = new String[] { NOT_NULL, NOT_NULL };
			if (allowIfExistsTable) {
				String sql = queryUtil.createTableIfNotExistsWithCustomConstraints(SMSS_JOB_TAGS, colNames, types,
						constraints);
				classLogger.info("Running sql: {}", sql);
				schedulerDb.insertData(sql);
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, SMSS_JOB_TAGS, database, schema)) {
					// make the table
					String sql = queryUtil.createTableWithCustomConstraints(SMSS_JOB_TAGS, colNames, types,
							constraints);
					classLogger.info("Running sql: {}", sql);
					schedulerDb.insertData(sql);
				}
			}

			// SMSS_AUDIT_TRAIL
			// adding is_latest flag to mark the latest record
			colNames = new String[] { JOB_ID, JOB_GROUP, JOB_NAME, EXECUTION_START, EXECUTION_END, EXECUTION_DELTA,
					SUCCESS, IS_LATEST, SCHEDULER_OUTPUT, EXECUTION_DUE, EXECUTION_TRIGGER, STEP_COUNT,
					FAILED_STEP_COUNT, ERROR_MESSAGE, EXECUTION_RESULT, REQUESTED_BY, REQUESTED_BY_TYPE, SKIPPED_COUNT,
					SKIP_REASON };
			types = new String[] { VARCHAR_200, VARCHAR_200, VARCHAR_200, TIMESTAMP_DATATYPE, TIMESTAMP_DATATYPE,
					VARCHAR_255, BOOLEAN_DATATYPE, BOOLEAN_DATATYPE, CLOB_DATATYPE, TIMESTAMP_DATATYPE, VARCHAR_40,
					INTEGER_DATATYPE, INTEGER_DATATYPE, VARCHAR_2000, VARCHAR_40, VARCHAR_255, VARCHAR_255,
					INTEGER_DATATYPE, VARCHAR_40 };
			constraints = new String[] { NOT_NULL, NOT_NULL, null, null, null, null, null, null, null, null, null, null,
					null, null, null, null, null, null, null };
			if (allowIfExistsTable) {
				String sql = queryUtil.createTableIfNotExistsWithCustomConstraints(SMSS_AUDIT_TRAIL, colNames, types,
						constraints);
				classLogger.info("Running sql: {}", sql);
				schedulerDb.insertData(sql);
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, SMSS_AUDIT_TRAIL, database, schema)) {
					// make the table
					String sql = queryUtil.createTableWithCustomConstraints(SMSS_AUDIT_TRAIL, colNames, types,
							constraints);
					classLogger.info("Running sql: {}", sql);
					schedulerDb.insertData(sql);
				}
			}
			// a table that lacks any of these columns gets it, empty on the rows it
			// already holds. A read of its columns that fails gives none, and then no
			// column is added
			List<String> auditColumns = queryUtil.getTableColumns(connection, SMSS_AUDIT_TRAIL, database, schema);
			for (int i = 0; i < colNames.length && !auditColumns.isEmpty(); i++) {
				if (!auditColumns.contains(colNames[i])) {
					String sql = queryUtil.alterTableAddColumn(SMSS_AUDIT_TRAIL, colNames[i], types[i]);
					classLogger.info("Running sql: {}", sql);
					schedulerDb.insertData(sql);
				}
			}

			// SMSS_EXECUTION_SCHEDULE
			colNames = new String[] { EXEC_ID, JOB_ID, JOB_GROUP };
			types = new String[] { VARCHAR_200, VARCHAR_200, VARCHAR_200 };
			if (allowIfExistsTable) {
				schedulerDb.insertData(queryUtil.createTableIfNotExists(SMSS_EXECUTION, colNames, types));
			} else {
				// see if table exists
				if (!queryUtil.tableExists(connection, SMSS_EXECUTION, database, schema)) {
					// make the table
					String sql = queryUtil.createTable(SMSS_EXECUTION, colNames, types);
					classLogger.info("Running sql: {}", sql);
					schedulerDb.insertData(sql);
				}
			}
		} catch (Exception se) {
			classLogger.error("Failed to create or migrate one or more SMSS scheduler tables: {}", se.getMessage(), se);
		}
	}

	/**
	 * Adds each constraint to the scheduler database, in order. When the rdbms
	 * supports {@code ADD CONSTRAINT IF NOT EXISTS} the database skips a constraint
	 * that is already there; otherwise each one is looked up first, so re-running
	 * is idempotent either way. A failure is logged and the next constraint is
	 * still tried, so one failing key does not stop the scheduler from coming up.
	 *
	 * @param constraints the constraints to add, in order
	 * @param conn        live JDBC connection to the scheduler db
	 * @param database    database name (used for constraint-existence lookups)
	 * @param schema      schema name (used for constraint-existence lookups)
	 */
	private static void addConstraints(List<QuartzConstraint> constraints, Connection conn, String database,
			String schema) {
		IRDBMSEngine schedulerDb = SystemEngineRegistry.getSchedulerDb();
		AbstractSqlQueryUtil queryUtil = schedulerDb.getQueryUtil();
		boolean ifNotExists = queryUtil.allowIfExistsAddConstraint();
		for (QuartzConstraint constraint : constraints) {
			try {
				if (ifNotExists || !constraint.exists(queryUtil, conn, database, schema)) {
					schedulerDb.insertData(constraint.addStatement(ifNotExists));
				}
			} catch (Exception e) {
				classLogger.error("Failed to add constraint {} to {}", constraint.name(), constraint.table(), e);
			}
		}
	}

	/**
	 * A key on a Quartz table: its name, its table, the definition that follows the
	 * name in {@code ADD CONSTRAINT}, and for a foreign key the table it
	 * references.
	 *
	 * @param name            the constraint name
	 * @param table           the table the constraint is on
	 * @param definition      the {@code PRIMARY KEY} or {@code FOREIGN KEY} clause
	 * @param referencedTable the table a foreign key references, or null for a
	 *                        primary key
	 */
	private record QuartzConstraint(String name, String table, String definition, String referencedTable) {

		/**
		 * Builds the primary key {@code "PK_" + table} over the given columns.
		 *
		 * @param table   the table
		 * @param columns the key columns, comma separated
		 * @return the primary key
		 */
		static QuartzConstraint primaryKey(String table, String columns) {
			return new QuartzConstraint("PK_" + table, table, "PRIMARY KEY (" + columns + ")", null);
		}

		/**
		 * Builds the foreign key {@code "FK_" + table + "_" + referencedTable} from the
		 * given columns to the same columns of the referenced table.
		 *
		 * @param table           the table holding the key
		 * @param columns         the key columns, comma separated
		 * @param referencedTable the table the key references
		 * @return the foreign key
		 */
		static QuartzConstraint foreignKey(String table, String columns, String referencedTable) {
			return new QuartzConstraint("FK_" + table + "_" + referencedTable, table,
					"FOREIGN KEY (" + columns + ") REFERENCES " + referencedTable + " (" + columns + ")",
					referencedTable);
		}

		/**
		 * Returns this foreign key with {@code ON DELETE CASCADE}, so deleting the
		 * referenced row deletes the rows that point at it.
		 *
		 * @return the cascading foreign key
		 */
		QuartzConstraint onDeleteCascade() {
			return new QuartzConstraint(this.name, this.table, this.definition + " ON DELETE CASCADE",
					this.referencedTable);
		}

		/**
		 * Builds the statement that adds this constraint.
		 *
		 * @param ifNotExists whether to use {@code ADD CONSTRAINT IF NOT EXISTS}
		 * @return the {@code ALTER TABLE} statement
		 */
		String addStatement(boolean ifNotExists) {
			return "ALTER TABLE " + this.table + " ADD CONSTRAINT " + (ifNotExists ? "IF NOT EXISTS " : "") + this.name
					+ " " + this.definition + ";";
		}

		/**
		 * Looks up whether this constraint is already on its table.
		 *
		 * @param queryUtil the scheduler db's query util
		 * @param conn      live JDBC connection to the scheduler db
		 * @param database  database name
		 * @param schema    schema name
		 * @return true when the constraint exists
		 */
		boolean exists(AbstractSqlQueryUtil queryUtil, Connection conn, String database, String schema) {
			if (this.referencedTable != null) {
				return queryUtil.referentialConstraintExists(conn, this.name, database, schema);
			}
			return queryUtil.tableConstraintExists(conn, this.name, this.table, database, schema);
		}
	}

	/**
	 * Maps an RDBMS type to the fully-qualified Quartz {@code DriverDelegate} class
	 * used to interpret the QRTZ_* tables. Used during quartz.properties assembly
	 * in {@link SchedulerFactorySingleton}.
	 *
	 * @param type rdbms type
	 * @return fully-qualified delegate class name; falls back to StdJDBCDelegate
	 *         for engines that don't need a specialized variant
	 */
	public static String getQuartzDelegateForRdbms(RdbmsTypeEnum type) {
		if (type == RdbmsTypeEnum.SQL_SERVER) {
			return "org.quartz.impl.jdbcjobstore.MSSQLDelegate";
		} else if (type == RdbmsTypeEnum.POSTGRES) {
			return "org.quartz.impl.jdbcjobstore.PostgreSQLDelegate";
		} else if (type == RdbmsTypeEnum.ORACLE) {
			return "org.quartz.impl.jdbcjobstore.oracle.OracleDelegate";
		} else {
			return "org.quartz.impl.jdbcjobstore.StdJDBCDelegate";
		}
	}
}
