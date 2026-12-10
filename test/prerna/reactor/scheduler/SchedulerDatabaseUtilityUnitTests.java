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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.DriverManager;
import java.sql.Types;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import prerna.util.JdbcTestDatabase;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class SchedulerDatabaseUtilityUnitTests {

	static final String AUDIT_TRAIL_TABLE = "CREATE TABLE SMSS_AUDIT_TRAIL (JOB_ID VARCHAR, JOB_GROUP VARCHAR, JOB_NAME VARCHAR, EXECUTION_START TIMESTAMP, EXECUTION_END TIMESTAMP, EXECUTION_DELTA VARCHAR, SUCCESS BOOLEAN, IS_LATEST BOOLEAN, SCHEDULER_OUTPUT CLOB, EXECUTION_DUE TIMESTAMP, EXECUTION_TRIGGER VARCHAR, STEP_COUNT INTEGER, FAILED_STEP_COUNT INTEGER, ERROR_MESSAGE VARCHAR, EXECUTION_RESULT VARCHAR, REQUESTED_BY VARCHAR, REQUESTED_BY_TYPE VARCHAR, SKIPPED_COUNT INTEGER, SKIP_REASON VARCHAR)";

	// the job rows a run's write locks and reads the job's name from
	static final String JOB_NAMES_TABLE = "CREATE TABLE SMSS_JOB_RECIPES (JOB_ID VARCHAR, JOB_NAME VARCHAR, JOB_GROUP VARCHAR)";

	// the end of the window the audit stats tests read, after every row they insert
	private static final java.time.Instant NOW = java.time.Instant.parse("2026-01-02T00:00:00Z");

	@Test
	void tagReplacementRollsBackOnBatchFailureAndRetainsTrimming() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE SMSS_JOB_TAGS (JOB_ID VARCHAR, JOB_TAG VARCHAR CHECK (JOB_TAG <> 'reject'))",
					"INSERT INTO SMSS_JOB_TAGS VALUES ('job','original')");
			assertFalse(SchedulerDatabaseUtility.updateJobTags("job", List.of("ok", "reject")));
			assertEquals("original", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS"));
			verify(db.connection).rollback();
			assertTrue(SchedulerDatabaseUtility.updateJobTags("job", List.of("  spaced  ", "")));
			assertEquals(2, db.count("SMSS_JOB_TAGS"));
			assertEquals("spaced", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS WHERE JOB_TAG <> ''"));
			assertTrue(SchedulerDatabaseUtility.updateJobTags("job", null));
			assertEquals(0, db.count("SMSS_JOB_TAGS"));
		}
	}

	@Test
	void executionLifecycleWorksWithManualConnectionAndZeroRowDelete() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE SMSS_EXECUTION (EXEC_ID VARCHAR, JOB_ID VARCHAR, JOB_GROUP VARCHAR)");
			db.manual();
			assertTrue(SchedulerDatabaseUtility.insertIntoExecutionTable("exec", "job", "group"));
			db.connection.rollback();
			assertArrayEquals(new String[] { "job", "group" }, SchedulerDatabaseUtility.executionIdExists("exec"));
			assertNull(SchedulerDatabaseUtility.executionIdExists("missing"));
			assertTrue(SchedulerDatabaseUtility.removeExecutionId("exec"));
			assertTrue(SchedulerDatabaseUtility.removeExecutionId("missing"));
			assertEquals(0, db.count("SMSS_EXECUTION"));
			assertFalse(db.connection.isClosed());
		}
	}

	@Test
	void auditInsertFailureRestoresPriorLatestFlag() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE, "INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Name','old')",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID,JOB_GROUP,IS_LATEST) VALUES ('job','old',TRUE)",
					"ALTER TABLE SMSS_AUDIT_TRAIL ADD CHECK (JOB_GROUP <> 'reject')");
			assertFalse(SchedulerDatabaseUtility.insertIntoAuditTrailTable(new JobRun("job", "reject", 0L, 0L, 100L,
					JobRunResult.SUCCESS, JobRunTrigger.SCHEDULE, null, new JobRunSteps(1, 0, null), "text")));
			assertEquals(true, db.value("SELECT IS_LATEST FROM SMSS_AUDIT_TRAIL"));
			assertEquals(1, db.count("SMSS_AUDIT_TRAIL"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void aFinishedRunIsKeptWithWhatStartedItWhenItWasDueAndWhatItsStepsDid() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE,
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Nightly','project')");
			assertTrue(SchedulerDatabaseUtility
					.insertIntoAuditTrailTable(new JobRun("job", "project", 0L, 60_000L, 61_500L, JobRunResult.FAILED,
							JobRunTrigger.STARTUP, null, new JobRunSteps(3, 1, "No such database"), "text")));
			// the row keeps the job's name, so the run stays named once the job is deleted
			assertEquals("Nightly", db.value("SELECT JOB_NAME FROM SMSS_AUDIT_TRAIL"));
			assertEquals("STARTUP", db.value("SELECT EXECUTION_TRIGGER FROM SMSS_AUDIT_TRAIL"));
			assertEquals("FAILED", db.value("SELECT EXECUTION_RESULT FROM SMSS_AUDIT_TRAIL"));
			assertEquals(false, db.value("SELECT SUCCESS FROM SMSS_AUDIT_TRAIL"));
			assertNull(db.value("SELECT REQUESTED_BY FROM SMSS_AUDIT_TRAIL"));
			assertEquals(3, db.value("SELECT STEP_COUNT FROM SMSS_AUDIT_TRAIL"));
			assertEquals(1, db.value("SELECT FAILED_STEP_COUNT FROM SMSS_AUDIT_TRAIL"));
			assertEquals("No such database", db.value("SELECT ERROR_MESSAGE FROM SMSS_AUDIT_TRAIL"));
			assertEquals("1500", db.value("SELECT EXECUTION_DELTA FROM SMSS_AUDIT_TRAIL"));
			assertEquals(60L,
					db.value("SELECT DATEDIFF(SECOND, EXECUTION_DUE, EXECUTION_START) FROM SMSS_AUDIT_TRAIL"));
			// a run whose response lists no steps keeps no counts
			assertTrue(SchedulerDatabaseUtility.insertIntoAuditTrailTable(
					new JobRun("other", "project", 0L, 0L, 10L, JobRunResult.ENDPOINT_ERROR, JobRunTrigger.REQUEST,
							new JobRunRequester("alice", "NATIVE"), JobRunSteps.read(null), null)));
			assertNull(db.value("SELECT STEP_COUNT FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'other'"));
			// a run of a job with no saved row keeps no name
			assertNull(db.value("SELECT JOB_NAME FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'other'"));
			// a run a user asked for keeps the login that asked
			assertEquals("alice", db.value("SELECT REQUESTED_BY FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'other'"));
			assertEquals("NATIVE", db.value("SELECT REQUESTED_BY_TYPE FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'other'"));
			assertEquals("ENDPOINT_ERROR",
					db.value("SELECT EXECUTION_RESULT FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'other'"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void droppedRunTimesAreKeptBesideTheRunsAndNeverAsTheLatestRun() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE,
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Hourly','project')");
			assertTrue(SchedulerDatabaseUtility.insertIntoAuditTrailTable(new JobRun("job", "project", 0L, 0L, 720_000L,
					JobRunResult.SUCCESS, JobRunTrigger.SCHEDULE, null, new JobRunSteps(1, 0, null), "text")));
			// the run went from 00:00 to 00:12, so one was going at 00:05 and none at 00:20
			assertTrue(SchedulerDatabaseUtility.jobRunWasGoingAt("job", "project", 300_000L));
			assertFalse(SchedulerDatabaseUtility.jobRunWasGoingAt("job", "project", 1_200_000L));
			assertFalse(SchedulerDatabaseUtility.jobRunWasGoingAt("job", "other", 300_000L));

			assertTrue(SchedulerDatabaseUtility.insertSkippedJobRun(
					new SkippedJobRun("job", "project", 300_000L, 780_000L, 2, JobRunSkipReason.LAST_RUN_GOING)));
			String skipped = " FROM SMSS_AUDIT_TRAIL WHERE EXECUTION_RESULT = 'SKIPPED'";
			assertEquals(2, db.value("SELECT SKIPPED_COUNT" + skipped));
			assertEquals("LAST_RUN_GOING", db.value("SELECT SKIP_REASON" + skipped));
			assertEquals("Hourly", db.value("SELECT JOB_NAME" + skipped));
			assertEquals("SCHEDULE", db.value("SELECT EXECUTION_TRIGGER" + skipped));
			assertEquals(false, db.value("SELECT IS_LATEST" + skipped));
			assertNull(db.value("SELECT SUCCESS" + skipped));
			assertNull(db.value("SELECT EXECUTION_DELTA" + skipped));
			assertEquals(480L, db.value("SELECT DATEDIFF(SECOND, EXECUTION_DUE, EXECUTION_START)" + skipped));
			// the run that started stays the job's latest run
			assertEquals("SUCCESS", db.value("SELECT EXECUTION_RESULT FROM SMSS_AUDIT_TRAIL WHERE IS_LATEST = TRUE"));
			// dropped run times are not a run that was going
			assertFalse(SchedulerDatabaseUtility.jobRunWasGoingAt("job", "project", 780_000L));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void aRunsWriteLocksItsJobsRowBeforeItClearsTheLatestRun() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE,
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Name','project')",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID,JOB_GROUP,IS_LATEST) VALUES ('job','project',TRUE)");
			db.manual();
			assertTrue(SchedulerDatabaseUtility.insertIntoAuditTrailTable(new JobRun("job", "project", 0L, 0L, 10L,
					JobRunResult.SUCCESS, JobRunTrigger.SCHEDULE, null, new JobRunSteps(1, 0, null), null)));
			// two runs of one job that end together take turns on the job's row, so the
			// job keeps one latest run
			var order = inOrder(db.connection);
			order.verify(db.connection)
					.prepareStatement("UPDATE SMSS_JOB_RECIPES SET JOB_NAME = JOB_NAME WHERE JOB_ID = ?");
			order.verify(db.connection).prepareStatement(startsWith("UPDATE SMSS_AUDIT_TRAIL SET IS_LATEST"));
			order.verify(db.connection).prepareStatement(startsWith("INSERT INTO SMSS_AUDIT_TRAIL"));
			order.verify(db.connection).commit();
			assertEquals("Name", db.value("SELECT JOB_NAME FROM SMSS_JOB_RECIPES"));
			assertEquals(1L, db.value("SELECT COUNT(*) FROM SMSS_AUDIT_TRAIL WHERE IS_LATEST = TRUE"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void recipesAndTagsAreAtomicForBothInsertAndUpdate() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(
					"CREATE TABLE SMSS_JOB_RECIPES (USER_ID VARCHAR, USER_TYPE VARCHAR, JOB_ID VARCHAR, JOB_NAME VARCHAR, JOB_GROUP VARCHAR, CRON_EXPRESSION VARCHAR, CRON_TIMEZONE VARCHAR, PIXEL_RECIPE BLOB, PIXEL_RECIPE_PARAMETERS BLOB, JOB_CATEGORY VARCHAR, TRIGGER_ON_LOAD BOOLEAN, MAX_WAIT_MINUTES INTEGER)",
					"CREATE TABLE SMSS_JOB_TAGS (JOB_ID VARCHAR, JOB_TAG VARCHAR CHECK (JOB_TAG <> 'reject'))");
			var tz = java.util.TimeZone.getTimeZone("UTC");
			assertFalse(SchedulerDatabaseUtility.insertIntoJobRecipesTable("u", "NATIVE", "job", "n", "g", "cron", tz,
					"recipe", "params", "category", false, null, List.of("reject")));
			assertEquals(0, db.count("SMSS_JOB_RECIPES"));
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("u", "NATIVE", "job", "original", "g", "cron",
					tz, "recipe", "params", "category", false, null, List.of("old")));
			assertFalse(SchedulerDatabaseUtility.updateJobRecipesTable("u", "NATIVE", "job", "changed", "g", "cron", tz,
					"recipe", "params", "category", false, null, "g", List.of("reject")));
			assertEquals("original", db.value("SELECT JOB_NAME FROM SMSS_JOB_RECIPES"));
			assertEquals("old", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS"));
			// an update that matches no row fails and replaces no tags
			assertFalse(SchedulerDatabaseUtility.updateJobRecipesTable("u", "NATIVE", "job", "changed", "g", "cron", tz,
					"recipe", "params", "category", false, null, "other", List.of("new")));
			assertEquals("original", db.value("SELECT JOB_NAME FROM SMSS_JOB_RECIPES"));
			assertEquals("old", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS"));
			assertTrue(SchedulerDatabaseUtility.updateJobRecipesTable("u", "NATIVE", "job", "changed", "g", "cron", tz,
					"recipe", "params", "category", false, null, "g", List.of("new")));
			assertEquals("changed", db.value("SELECT JOB_NAME FROM SMSS_JOB_RECIPES"));
			assertEquals("new", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS"));
			// an edit keeps the category the row keeps
			assertEquals("category", SchedulerDatabaseUtility.retrieveJobCategory("job", "g"));
			assertNull(SchedulerDatabaseUtility.retrieveJobCategory("job", "other"));
			assertTrue(SchedulerDatabaseUtility.existsInJobRecipesTable("job", "g"));
			assertFalse(SchedulerDatabaseUtility.existsInJobRecipesTable("missing", "g"));
			// a job id sent with a group it is not in removes nothing, not even its tags
			assertTrue(SchedulerDatabaseUtility.removeFromJobRecipesTable("job", "other"));
			assertEquals(1, db.count("SMSS_JOB_RECIPES"));
			assertEquals(1, db.count("SMSS_JOB_TAGS"));
			assertTrue(SchedulerDatabaseUtility.removeFromJobRecipesTable("job", "g"));
			assertEquals(0, db.count("SMSS_JOB_RECIPES"));
			assertEquals(0, db.count("SMSS_JOB_TAGS"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void triggerReadsMaterializeResultsAndEndManualTransactions() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE QRTZ_TRIGGERS (TRIGGER_STATE VARCHAR, NEXT_FIRE_TIME BIGINT, JOB_GROUP VARCHAR)",
					"INSERT INTO QRTZ_TRIGGERS VALUES ('WAITING',10,'g'),('WAITING',30,'g'),('PAUSED',5,'g')",
					// the Collaboration routines' triggers are left out
					"INSERT INTO QRTZ_TRIGGERS VALUES ('WAITING',15,'" + SchedulerConstants.COLLABORATION_ROUTINES_GROUP
							+ "'),('WAITING',25,'" + SchedulerConstants.COLLABORATION_ROUTINES_GROUP + "')");
			db.manual();
			assertEquals(1, SchedulerDatabaseUtility.getOverdueTriggerCount(20));
			assertEquals(30L, SchedulerDatabaseUtility.getNextScheduledRunTime(20));
			assertNull(SchedulerDatabaseUtility.getNextScheduledRunTime(40));
			verify(db.connection, times(3)).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void jobListQueryFailuresRetainEmptyResultsAndKeepSharedConnectionOpen() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			assertTrue(SchedulerDatabaseUtility.retrieveJobsForProject("p", null).isEmpty());
			assertTrue(SchedulerDatabaseUtility.retrieveUsersJobsForProject("u", "p", null, null).isEmpty());
			assertTrue(SchedulerDatabaseUtility.retrieveUsersJobs("u", null, null).isEmpty());
			assertTrue(SchedulerDatabaseUtility.retrieveAllJobs(null).isEmpty());
			assertFalse(db.connection.isClosed());
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void jobListsMaterializeRecipesAndRespectOwnerAndProjectFilters() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			createJobListTables(db);
			var tz = java.util.TimeZone.getTimeZone("UTC");
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "job", "Name", "project",
					"cron", tz, "recipe text", "parameter text", "category", true, null, List.of("tag")));
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("bob", "NATIVE", "other", "Other",
					"elsewhere", "cron", tz, "other recipe", "", "category", false, null, null));
			var projectJobs = SchedulerDatabaseUtility.retrieveJobsForProject("project", null);
			assertEquals(java.util.Set.of("project.job"), projectJobs.keySet());
			assertEquals("recipe text", projectJobs.get("project.job").get("recipe"));
			assertEquals("tag", projectJobs.get("project.job").get("jobTags"));
			assertEquals("true", projectJobs.get("project.job").get(ScheduleJobReactor.TRIGGER_ON_LOAD));
			// a job with no Quartz rows lists as Quartz would run it, with overlapping runs
			assertEquals("ALLOW", projectJobs.get("project.job").get("overlap"));
			assertEquals(projectJobs,
					SchedulerDatabaseUtility.retrieveUsersJobsForProject("project", "alice", null, null));
			assertEquals(projectJobs, SchedulerDatabaseUtility.retrieveUsersJobs("alice", null, null));
			// A job matches its owner's login type and no other
			assertEquals("NATIVE", projectJobs.get("project.job").get(SchedulerConstants.USER_TYPE));
			assertEquals(projectJobs, SchedulerDatabaseUtility.retrieveUsersJobs("alice", "NATIVE", null));
			assertTrue(SchedulerDatabaseUtility.retrieveUsersJobs("alice", "MICROSOFT", null).isEmpty());
			// A job with no login type matches only an ask by the id alone
			db.execute("UPDATE SMSS_JOB_RECIPES SET USER_TYPE = NULL WHERE JOB_ID = 'job'");
			assertTrue(SchedulerDatabaseUtility.retrieveUsersJobsForProject("project", "alice", "MICROSOFT", null)
					.isEmpty());
			assertEquals(java.util.Set.of("project.job"),
					SchedulerDatabaseUtility.retrieveUsersJobsForProject("project", "alice", null, null).keySet());
			assertEquals(2, SchedulerDatabaseUtility.retrieveAllJobs(null).size());
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void jobListsKeepJobsReadBeforeACursorFailureAndEndManualTransactions() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			var statement = mock(java.sql.PreparedStatement.class);
			var result = mock(java.sql.ResultSet.class);
			doReturn(statement).when(db.connection).prepareStatement(startsWith("SELECT SMSS_JOB_RECIPES.USER_ID"));
			when(statement.executeQuery()).thenReturn(result);
			when(result.next()).thenReturn(true).thenThrow(new java.sql.SQLException("cursor failure"));
			when(result.getString(SchedulerConstants.JOB_ID)).thenReturn("job");
			when(result.getString(SchedulerConstants.JOB_GROUP)).thenReturn("project");
			db.manual();
			var jobs = SchedulerDatabaseUtility.retrieveUsersJobsForProject("project", "alice", null, null);
			assertEquals(java.util.Set.of("project.job"), jobs.keySet());
			assertEquals("INACTIVE", jobs.get("project.job").get(SchedulerConstants.NEXT_FIRE_TIME));
			verify(statement).setBoolean(1, true);
			verify(statement).setString(2, "alice");
			verify(statement).setString(3, "project");
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
			verify(statement).close();
			verify(result).close();
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void unreadableBlobContentKeepsTheJobWhileColumnFailuresEndTheRead() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			var util = spy(db.engine.getQueryUtil());
			SchedulerDatabaseUtility.queryUtil = util;
			createJobListTables(db);
			var tz = java.util.TimeZone.getTimeZone("UTC");
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "job", "Name", "project",
					"cron", tz, "recipe text", "parameter text", "category", false, null, null));
			doThrow(new java.io.IOException("unreadable")).when(util).handleBlobRetrieval(any(java.sql.ResultSet.class),
					eq(SchedulerConstants.PIXEL_RECIPE_PARAMETERS));
			var job = SchedulerDatabaseUtility.retrieveAllJobs(null).get("project.job");
			assertEquals("recipe text", job.get("recipe"));
			assertNull(job.get("recipeParameters"));
			doThrow(new java.sql.SQLException("column failure")).when(util)
					.handleBlobRetrieval(any(java.sql.ResultSet.class), eq(SchedulerConstants.PIXEL_RECIPE));
			db.manual();
			assertTrue(SchedulerDatabaseUtility.retrieveAllJobs(null).isEmpty());
			verify(db.connection).rollback();
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void auditStatsTellFailedRunsFromEndpointErrorsAndCountDroppedRunTimes() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE, "INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Name','g')",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, EXECUTION_START, EXECUTION_DELTA, EXECUTION_RESULT, SKIPPED_COUNT) VALUES ('job','g',TIMESTAMP '2026-01-01 00:00:00','100','SUCCESS',NULL),('job','g',TIMESTAMP '2026-01-01 00:10:00','100','FAILED',NULL),('job','g',TIMESTAMP '2026-01-01 00:20:00',NULL,'SKIPPED',4),('job','g',TIMESTAMP '2026-01-01 00:30:00','400','ENDPOINT_ERROR',NULL)");
			var stats = SchedulerDatabaseUtility.computeSchedulerAuditStats(java.time.Instant.EPOCH, NOW,
					java.time.ZoneOffset.UTC);
			// dropped run times are no run: they add to no total and to no duration
			assertEquals(3, stats.totalRuns());
			assertEquals(1, stats.failures());
			assertEquals(1, stats.endpointErrors());
			assertEquals(4, stats.skippedRuns());
			assertEquals(200, stats.avgDurationMs());
			// a streak is of failed runs: neither dropped run times nor a run the endpoint
			// failed add to it or end it
			assertEquals(1, stats.worstConsecutiveFailures());
		}
	}

	@Test
	void auditStatsCountTheWindowsRunsByDayInTheGivenTimeZone() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE,
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, EXECUTION_START, EXECUTION_DELTA, EXECUTION_RESULT, SKIPPED_COUNT) VALUES ('job','g',TIMESTAMP '2025-12-20 00:00:00','100','SUCCESS',NULL),('job','g',TIMESTAMP '2026-01-01 04:30:00','100','SUCCESS',NULL),('job','g',TIMESTAMP '2026-01-01 05:10:00','100','FAILED',NULL),('job','g',TIMESTAMP '2026-01-01 06:00:00',NULL,'SKIPPED',3),('job','g',TIMESTAMP '2026-01-01 07:00:00','100','ENDPOINT_ERROR',NULL)");
			var stats = SchedulerDatabaseUtility.computeSchedulerAuditStats(
					java.time.Instant.parse("2025-12-29T00:00:00Z"), NOW, java.time.ZoneId.of("America/New_York"));

			// a four day window is counted by the day, each starting at midnight in New
			// York, from the day the window starts in through the day it ends in
			assertEquals(java.time.temporal.ChronoUnit.DAYS, stats.timelineSlotUnit());
			var timeline = stats.timeline();
			assertEquals(5, timeline.size());
			assertEquals(java.time.Instant.parse("2025-12-28T05:00:00Z"), timeline.get(0).start());
			assertEquals(java.time.Instant.parse("2026-01-01T05:00:00Z"), timeline.get(4).start());
			// the run before the window is in no slot, and 04:30 UTC is still December
			// 31 in New York
			assertEquals(new SchedulerRunTimeline.Slot(java.time.Instant.parse("2025-12-28T05:00:00Z"), 0, 0, 0, 0),
					timeline.get(0));
			assertEquals(new SchedulerRunTimeline.Slot(java.time.Instant.parse("2025-12-31T05:00:00Z"), 1, 0, 0, 0),
					timeline.get(3));
			assertEquals(new SchedulerRunTimeline.Slot(java.time.Instant.parse("2026-01-01T05:00:00Z"), 0, 1, 1, 3),
					timeline.get(4));
			// the totals count the same rows as the timeline
			assertEquals(3, stats.totalRuns());
			assertEquals(3, stats.skippedRuns());
		}
	}

	@Test
	void auditStatsNameADeletedJobByItsRowsAndLeaveOutTheRoutines() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			String routines = SchedulerConstants.COLLABORATION_ROUTINES_GROUP;
			db.execute(AUDIT_TRAIL_TABLE, JOB_NAMES_TABLE,
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Name now','g'),('routine','Routine','" + routines
							+ "')",
					// a job's rows give its name now, and a deleted job's rows the name they keep
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, JOB_NAME, EXECUTION_START, EXECUTION_DELTA, EXECUTION_RESULT) VALUES ('job','g','Name then',TIMESTAMP '2026-01-01 00:00:00','100','FAILED'),('gone','g','Gone',TIMESTAMP '2026-01-01 01:00:00','100','FAILED'),('gone','g','Gone',TIMESTAMP '2026-01-01 02:00:00','100','FAILED')",
					// a routine's runs, and a deleted routine's, are left out
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, JOB_NAME, EXECUTION_START, EXECUTION_DELTA, EXECUTION_RESULT) VALUES ('routine','"
							+ routines + "','Routine',TIMESTAMP '2026-01-01 03:00:00','100','FAILED'),('routine','"
							+ routines + "','Routine',TIMESTAMP '2026-01-01 04:00:00','100','FAILED'),('routine','"
							+ routines + "','Routine',TIMESTAMP '2026-01-01 05:00:00','100','FAILED'),('old routine','"
							+ routines + "','Old',TIMESTAMP '2026-01-01 06:00:00','100','FAILED')");
			var stats = SchedulerDatabaseUtility.computeSchedulerAuditStats(java.time.Instant.EPOCH, NOW,
					java.time.ZoneOffset.UTC);
			assertEquals(3, stats.totalRuns());
			assertEquals(3, stats.failures());
			assertEquals("gone", stats.worstJobId());
			assertEquals("Gone", stats.worstJobName());
			assertEquals(2, stats.worstConsecutiveFailures());
			db.execute("DELETE FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'gone'");
			assertEquals("Name now", SchedulerDatabaseUtility
					.computeSchedulerAuditStats(java.time.Instant.EPOCH, NOW, java.time.ZoneOffset.UTC).worstJobName());
		}
	}

	@Test
	void jobListsReportAnUnavailableConnectionAsAnEmptyList() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			doThrow(new java.sql.SQLException("down")).when(db.engine).getConnection();
			assertTrue(SchedulerDatabaseUtility.retrieveJobsForProject("p", null).isEmpty());
			assertTrue(SchedulerDatabaseUtility.retrieveUsersJobs("u", null, null).isEmpty());
			assertTrue(SchedulerDatabaseUtility.retrieveAllJobs(null).isEmpty());
			assertEquals(0, SchedulerDatabaseUtility
					.computeSchedulerAuditStats(java.time.Instant.EPOCH, NOW, java.time.ZoneOffset.UTC).totalRuns());
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void auditStatsKeepRowsCountedBeforeACursorFailure() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			var statement = mock(java.sql.PreparedStatement.class);
			var result = mock(java.sql.ResultSet.class);
			doReturn(statement).when(db.connection).prepareStatement(startsWith("SELECT RUN_ROW.JOB_ID"));
			when(statement.executeQuery()).thenReturn(result);
			when(result.next()).thenReturn(true).thenReturn(true)
					.thenThrow(new java.sql.SQLException("cursor failure"));
			when(result.getString("JOB_ID")).thenReturn("job");
			when(result.getString("EXECUTION_RESULT")).thenReturn("FAILED");
			when(result.getString("EXECUTION_DELTA")).thenReturn("10").thenReturn(" 30 ");
			when(result.getString("JOB_NAME")).thenReturn("Name");
			db.manual();
			var stats = SchedulerDatabaseUtility.computeSchedulerAuditStats(java.time.Instant.EPOCH, NOW,
					java.time.ZoneOffset.UTC);
			assertEquals(2, stats.totalRuns());
			assertEquals(2, stats.failures());
			assertEquals(20, stats.avgDurationMs());
			assertEquals(30, stats.p95DurationMs());
			assertEquals("job", stats.worstJobId());
			assertEquals("Name", stats.worstJobName());
			assertEquals(2, stats.worstConsecutiveFailures());
			verify(statement).setString(2, SchedulerConstants.COLLABORATION_ROUTINES_GROUP);
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
			verify(statement).close();
			verify(result).close();
		}
	}

	@Test
	void triggerOnLoadFiresJobsOnlyAfterTheReadEnds() throws Exception {
		try (var db = new JdbcTestDatabase(); var factories = mockStatic(SchedulerFactorySingleton.class)) {
			var scheduler = mockScheduler(factories);
			db.execute(
					"CREATE TABLE SMSS_JOB_RECIPES (JOB_ID VARCHAR, JOB_NAME VARCHAR, JOB_GROUP VARCHAR, TRIGGER_ON_LOAD BOOLEAN)",
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('a','A','g',TRUE),('b','B','g',TRUE),('c','C','g',FALSE)");
			db.manual();
			SchedulerDatabaseUtility.executeAllTriggerOnLoads();
			var order = inOrder(db.connection, scheduler);
			order.verify(db.connection).rollback();
			order.verify(scheduler, times(2)).triggerJob(any(org.quartz.JobKey.class),
					eq(JobRunTrigger.STARTUP.jobData()));
			verify(scheduler).triggerJob(eq(org.quartz.JobKey.jobKey("a", "g")), any(org.quartz.JobDataMap.class));
			verify(scheduler).triggerJob(eq(org.quartz.JobKey.jobKey("b", "g")), any(org.quartz.JobDataMap.class));
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void triggerOnLoadFiresNothingWhenTheReadFailsAndStopsAtAQuartzFailure() throws Exception {
		try (var db = new JdbcTestDatabase(); var factories = mockStatic(SchedulerFactorySingleton.class)) {
			var scheduler = mockScheduler(factories);
			SchedulerDatabaseUtility.executeAllTriggerOnLoads();
			verify(scheduler, never()).triggerJob(any(org.quartz.JobKey.class), any(org.quartz.JobDataMap.class));
			db.execute(
					"CREATE TABLE SMSS_JOB_RECIPES (JOB_ID VARCHAR, JOB_NAME VARCHAR, JOB_GROUP VARCHAR, TRIGGER_ON_LOAD BOOLEAN)",
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('a','A','g',TRUE),('b','B','g',TRUE)");
			doThrow(new org.quartz.SchedulerException("refused")).when(scheduler)
					.triggerJob(any(org.quartz.JobKey.class), any(org.quartz.JobDataMap.class));
			assertDoesNotThrow(SchedulerDatabaseUtility::executeAllTriggerOnLoads);
			verify(scheduler, times(1)).triggerJob(any(org.quartz.JobKey.class), any(org.quartz.JobDataMap.class));
		}
	}

	private static org.quartz.Scheduler mockScheduler(org.mockito.MockedStatic<SchedulerFactorySingleton> factories) {
		var factory = mock(SchedulerFactorySingleton.class);
		var scheduler = mock(org.quartz.Scheduler.class);
		factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
		when(factory.getScheduler()).thenReturn(scheduler);
		return scheduler;
	}

	static void createJobListTables(JdbcTestDatabase db) throws Exception {
		db.execute(
				"CREATE TABLE SMSS_JOB_RECIPES (USER_ID VARCHAR, USER_TYPE VARCHAR, JOB_ID VARCHAR PRIMARY KEY, JOB_NAME VARCHAR, JOB_GROUP VARCHAR, CRON_EXPRESSION VARCHAR, CRON_TIMEZONE VARCHAR, PIXEL_RECIPE BLOB, PIXEL_RECIPE_PARAMETERS BLOB, JOB_CATEGORY VARCHAR, TRIGGER_ON_LOAD BOOLEAN, MAX_WAIT_MINUTES INTEGER)",
				"CREATE TABLE SMSS_JOB_TAGS (JOB_ID VARCHAR, JOB_TAG VARCHAR)",
				"CREATE TABLE QRTZ_TRIGGERS (JOB_NAME VARCHAR, JOB_GROUP VARCHAR, NEXT_FIRE_TIME BIGINT, TRIGGER_STATE VARCHAR, TRIGGER_TYPE VARCHAR, MISFIRE_INSTR SMALLINT)",
				"CREATE TABLE QRTZ_JOB_DETAILS (JOB_NAME VARCHAR, JOB_GROUP VARCHAR, IS_NONCONCURRENT BOOLEAN)",
				"CREATE TABLE QRTZ_FIRED_TRIGGERS (JOB_NAME VARCHAR, JOB_GROUP VARCHAR, FIRED_TIME BIGINT, STATE VARCHAR)",
				AUDIT_TRAIL_TABLE);
	}

	@Test
	void listedJobsGiveTheirLastAndNextRunAsInstants() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			createJobListTables(db);
			var tz = java.util.TimeZone.getTimeZone("UTC");
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "job", "Name", "project",
					"cron", tz, "recipe", "", "category", false, null, null));
			db.execute("INSERT INTO QRTZ_TRIGGERS VALUES ('job','project',86400000,'WAITING','CRON',0)",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, IS_LATEST, EXECUTION_START) VALUES ('job',TRUE,TIMESTAMP '2026-01-01 00:00:00')");
			var job = SchedulerDatabaseUtility.retrieveAllJobs(null).get("project.job");
			assertEquals("1970-01-02T00:00:00Z", job.get("nextRunAt"));
			// a run's time is kept in UTC, whatever the server's own time zone
			assertEquals("2026-01-01T00:00:00Z", job.get("lastRunAt"));
			assertEquals("false", job.get(ScheduleJobReactor.TRIGGER_ON_LOAD));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void listedJobsGiveHowTheirLastRunWentAndSinceWhenOneIsGoing() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			createJobListTables(db);
			var tz = java.util.TimeZone.getTimeZone("UTC");
			for (String jobId : List.of("failed", "running", "new")) {
				assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", jobId, jobId,
						"project", "cron", tz, "recipe", "", "category", false, null, null));
			}
			db.execute(
					"INSERT INTO QRTZ_TRIGGERS VALUES ('failed','project',1000,'ERROR','CRON',0),('running','project',1000,'BLOCKED','CRON',0)",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, IS_LATEST, EXECUTION_START, EXECUTION_DELTA, EXECUTION_RESULT, ERROR_MESSAGE) VALUES ('failed',TRUE,TIMESTAMP '2026-01-01 00:00:00','42000','ENDPOINT_ERROR','The scheduler endpoint could not be reached'),('running',TRUE,TIMESTAMP '2026-01-01 00:00:00','900','SUCCESS',NULL)",
					// run times a schedule dropped are never a job's last run
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, IS_LATEST, EXECUTION_START, EXECUTION_RESULT, SKIPPED_COUNT) VALUES ('running',FALSE,TIMESTAMP '2026-01-02 00:00:00','SKIPPED',3)",
					// the oldest run still going is the one the job is running since; a
					// trigger Quartz has only acquired is not a run yet
					"INSERT INTO QRTZ_FIRED_TRIGGERS VALUES ('running','project',5000,'EXECUTING'),('running','project',2000,'EXECUTING'),('failed','project',1000,'ACQUIRED')");
			var jobs = SchedulerDatabaseUtility.retrieveAllJobs(null);
			var failed = jobs.get("project.failed");
			assertEquals("ENDPOINT_ERROR", failed.get("lastRunResult"));
			assertEquals("42000", failed.get("lastRunDurationMs"));
			assertEquals("The scheduler endpoint could not be reached", failed.get("lastRunError"));
			assertEquals("ERROR", failed.get("triggerState"));
			assertNull(failed.get("runningSince"));
			// a schedule in ERROR does not fire, so it has no next run
			assertNull(failed.get("nextRunAt"));
			var running = jobs.get("project.running");
			assertEquals("1970-01-01T00:00:01Z", running.get("nextRunAt"));
			assertEquals("SUCCESS", running.get("lastRunResult"));
			assertNull(running.get("lastRunError"));
			assertEquals("1970-01-01T00:00:02Z", running.get("runningSince"));
			// a job that has not run and has no trigger gives none of these
			var unrun = jobs.get("project.new");
			assertNull(unrun.get("lastRunResult"));
			assertNull(unrun.get("lastRunDurationMs"));
			assertNull(unrun.get("triggerState"));
			assertNull(unrun.get("runningSince"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void listedJobsGiveTheirOverlapAndScheduleFromTheirCronTrigger() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			createJobListTables(db);
			var tz = java.util.TimeZone.getTimeZone("UTC");
			for (String jobId : List.of("allow", "wait", "skip", "paused")) {
				assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", jobId, jobId,
						"project", "cron", tz, "recipe", "", "category", false, null, null));
			}
			db.execute(
					"INSERT INTO QRTZ_JOB_DETAILS VALUES ('allow','project',FALSE),('wait','project',TRUE),('skip','project',TRUE),('paused','project',TRUE)",
					"INSERT INTO QRTZ_TRIGGERS VALUES ('allow','project',1000,'WAITING','CRON',0),('wait','project',1000,'BLOCKED','CRON',0),('skip','project',1000,'WAITING','CRON',2),('paused','project',1000,'PAUSED_BLOCKED','CRON',0)",
					// a run started now while a run is going waits as a one-time trigger
					"INSERT INTO QRTZ_TRIGGERS VALUES ('skip','project',500,'BLOCKED','SIMPLE',0)");
			var jobs = SchedulerDatabaseUtility.retrieveAllJobs(null);
			assertEquals("ALLOW", jobs.get("project.allow").get("overlap"));
			assertEquals("WAIT", jobs.get("project.wait").get("overlap"));
			assertEquals("SKIP", jobs.get("project.skip").get("overlap"));
			assertEquals("1970-01-01T00:00:01Z", jobs.get("project.skip").get("nextRunAt"));
			// a job whose trigger waits for a run of it to end still lists its next run
			assertEquals("1970-01-01T00:00:01Z", jobs.get("project.wait").get("nextRunAt"));
			// a job paused while a run of it is going is paused
			assertEquals("INACTIVE", jobs.get("project.paused").get(SchedulerConstants.NEXT_FIRE_TIME));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void aJobsWaitLimitIsKeptAndListedAsItsMinutesOrNull() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			createJobListTables(db);
			var tz = java.util.TimeZone.getTimeZone("UTC");
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "limited", "limited",
					"project", "cron", tz, "recipe", "", "category", false, 30, null));
			assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "open", "open", "project",
					"cron", tz, "recipe", "", "category", false, null, null));
			assertEquals(30, db.value("SELECT MAX_WAIT_MINUTES FROM SMSS_JOB_RECIPES WHERE JOB_ID = 'limited'"));
			var jobs = SchedulerDatabaseUtility.retrieveAllJobs(null);
			assertEquals("30", jobs.get("project.limited").get("maxWaitMinutes"));
			// a job with no limit lists the key with no value
			assertTrue(jobs.get("project.open").containsKey("maxWaitMinutes"));
			assertNull(jobs.get("project.open").get("maxWaitMinutes"));

			assertTrue(SchedulerDatabaseUtility.updateJobRecipesTable("alice", "NATIVE", "open", "open", "project",
					"cron", tz, "recipe", "", "category", false, 45, "project", null));
			assertTrue(SchedulerDatabaseUtility.updateJobRecipesTable("alice", "NATIVE", "limited", "limited",
					"project", "cron", tz, "recipe", "", "category", false, null, "project", null));
			jobs = SchedulerDatabaseUtility.retrieveAllJobs(null);
			assertEquals("45", jobs.get("project.open").get("maxWaitMinutes"));
			assertNull(jobs.get("project.limited").get("maxWaitMinutes"));
			assertNull(db.value("SELECT MAX_WAIT_MINUTES FROM SMSS_JOB_RECIPES WHERE JOB_ID = 'limited'"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void startupAddsEachColumnAJobTableLacksOnceAndEmptyOnItsJobs() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE SMSS_JOB_RECIPES (USER_ID VARCHAR, JOB_ID VARCHAR, JOB_NAME VARCHAR, JOB_GROUP VARCHAR, CRON_EXPRESSION VARCHAR, CRON_TIMEZONE VARCHAR, PIXEL_RECIPE BLOB, PIXEL_RECIPE_PARAMETERS BLOB, JOB_CATEGORY VARCHAR, TRIGGER_ON_LOAD BOOLEAN)",
					"INSERT INTO SMSS_JOB_RECIPES (USER_ID, JOB_ID, JOB_NAME, JOB_GROUP) VALUES ('alice','job','Name','project')");
			doAnswer(call -> {
				db.execute((String) call.getArgument(0));
				return null;
			}).when(db.engine).insertData(anyString());

			SchedulerDatabaseUtility.createSemossTables(db.connection, null, null);
			verify(db.engine, times(2)).insertData(startsWith("ALTER TABLE SMSS_JOB_RECIPES ADD COLUMN"));
			assertNull(db.value("SELECT USER_TYPE FROM SMSS_JOB_RECIPES WHERE JOB_ID = 'job'"));
			assertNull(db.value("SELECT MAX_WAIT_MINUTES FROM SMSS_JOB_RECIPES WHERE JOB_ID = 'job'"));
			try (var column = db.connection.getMetaData().getColumns(null, null, "SMSS_JOB_RECIPES",
					"MAX_WAIT_MINUTES")) {
				assertTrue(column.next());
				assertEquals(Types.INTEGER, column.getInt("DATA_TYPE"));
			}

			// a table with every column gets none
			SchedulerDatabaseUtility.createSemossTables(db.connection, null, null);
			verify(db.engine, times(2)).insertData(startsWith("ALTER TABLE SMSS_JOB_RECIPES ADD COLUMN"));
			assertEquals(1, db.count("SMSS_JOB_RECIPES"));
		}
	}

	@Test
	void aRecipeIsKeptAsWrittenUnlessItIsEntirelyUriEncoded() {
		String query = "Database(database=[\"db\"]) | Query(\"select * from t where c like '%F23r2%'\") | Collect(-1);";
		assertEquals(query, SchedulerDatabaseUtility.readRecipe("  " + query + "\n"));
		assertEquals("a+b where x like '%'", SchedulerDatabaseUtility.readRecipe("a+b where x like '%'"));
		// text encodeURIComponent wrote is decoded
		assertEquals(query, SchedulerDatabaseUtility.readRecipe(
				"Database(database%3D%5B%22db%22%5D)%20%7C%20Query(%22select%20*%20from%20t%20where%20c%20like%20'%25F23r2%25'%22)%20%7C%20Collect(-1)%3B"));
		assertThrows(IllegalArgumentException.class, () -> SchedulerDatabaseUtility.readRecipe("   "));
		assertThrows(IllegalArgumentException.class, () -> SchedulerDatabaseUtility.readRecipe(null));
		assertEquals("", SchedulerDatabaseUtility.readRecipeParameters(null));
		assertEquals("x = 1;", SchedulerDatabaseUtility.readRecipeParameters(" x = 1; "));
		assertEquals("x = '%41';", SchedulerDatabaseUtility.readRecipeParameters("x = '%41';"));
	}

	@Test
	void postgresQuartzIntegerColumnsCreatedAsBooleanAreChangedBackOnce() throws Exception {
		// H2 with DATABASE_TO_LOWER keeps unquoted names lowercase, as Postgres does
		try (var db = new JdbcTestDatabase();
				var postgres = DriverManager.getConnection(
						"jdbc:h2:mem:qrtz_" + UUID.randomUUID() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE");
				var statement = postgres.createStatement()) {
			doAnswer(call -> statement.execute(call.getArgument(0))).when(db.engine).insertData(anyString());
			statement.execute("CREATE TABLE QRTZ_TRIGGERS (PRIORITY BOOLEAN)");
			statement.execute("CREATE TABLE QRTZ_FIRED_TRIGGERS (PRIORITY BOOLEAN NOT NULL)");
			statement.execute("CREATE TABLE QRTZ_SIMPROP_TRIGGERS (INT_PROP_1 BOOLEAN, INT_PROP_2 INTEGER)");

			SchedulerDatabaseUtility.repairQuartzIntegerColumns(postgres, null, null);
			verify(db.engine, never()).insertData(anyString());

			when(db.engine.getQueryUtil()).thenReturn(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.POSTGRES));
			SchedulerDatabaseUtility.repairQuartzIntegerColumns(postgres, null, null);
			SchedulerDatabaseUtility.repairQuartzIntegerColumns(postgres, null, null);

			// three were BOOLEAN, INT_PROP_2 already was
			// INTEGER, and the second pass changes nothing
			verify(db.engine, times(3)).insertData(anyString());
			for (String[] column : new String[][] { { "qrtz_triggers", "priority" },
					{ "qrtz_fired_triggers", "priority" }, { "qrtz_simprop_triggers", "int_prop_1" } }) {
				try (var columns = postgres.getMetaData().getColumns(null, null, column[0], column[1])) {
					assertTrue(columns.next());
					assertEquals(Types.INTEGER, columns.getInt("DATA_TYPE"), column[0] + "." + column[1]);
				}
			}
		}
	}

	@Test
	void projectJobRemovalRollsBackTagsIfRecipeDeletionFails() throws Exception {
		try (var db = new JdbcTestDatabase(); var factories = mockStatic(SchedulerFactorySingleton.class)) {
			db.execute("CREATE TABLE SMSS_JOB_RECIPES (JOB_ID VARCHAR PRIMARY KEY, JOB_GROUP VARCHAR)",
					"CREATE TABLE SMSS_JOB_TAGS (JOB_ID VARCHAR, JOB_TAG VARCHAR)",
					"CREATE TABLE JOB_GUARD (JOB_ID VARCHAR REFERENCES SMSS_JOB_RECIPES(JOB_ID))",
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('job','project'), ('other','elsewhere')",
					"INSERT INTO SMSS_JOB_TAGS VALUES ('job','original'), ('other','kept')",
					"INSERT INTO JOB_GUARD VALUES ('job')");
			var factory = mock(SchedulerFactorySingleton.class);
			var scheduler = mock(org.quartz.Scheduler.class);
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			when(factory.getScheduler()).thenReturn(scheduler);
			when(scheduler.getJobKeys(any())).thenReturn(java.util.Set.of(org.quartz.JobKey.jobKey("job", "project")));
			when(scheduler.deleteJobs(anyList())).thenReturn(true);
			assertThrows(IllegalStateException.class, () -> SchedulerDatabaseUtility.removeJobsForProject(" project "));
			assertEquals(2, db.count("SMSS_JOB_RECIPES"));
			assertEquals("original", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS WHERE JOB_ID='job'"));
			verify(db.connection).rollback();
			db.execute("DELETE FROM JOB_GUARD");
			SchedulerDatabaseUtility.removeJobsForProject("project");
			assertEquals(1, db.count("SMSS_JOB_RECIPES"));
			assertEquals("other", db.value("SELECT JOB_ID FROM SMSS_JOB_RECIPES"));
			assertEquals("kept", db.value("SELECT JOB_TAG FROM SMSS_JOB_TAGS"));
		}
	}
}
