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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.scheduler.ScheduledJobOrder.Sort;
import prerna.reactor.scheduler.SchedulerDatabaseUtility.ScheduledJobCounts;
import prerna.util.JdbcTestDatabase;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * The scheduler page's reads: the database narrows, orders, pages and counts
 * the jobs and the run history, gives each job the states the page shows, and
 * leaves the Collaboration routines out of each.
 */
class ScheduledJobPageUnitTests {

	private static final String ROUTINES = SchedulerConstants.COLLABORATION_ROUTINES_GROUP;

	private static final String RUN_COLUMNS = """
			INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, JOB_NAME, IS_LATEST, EXECUTION_START, EXECUTION_END, \
			EXECUTION_DELTA, EXECUTION_RESULT, SKIPPED_COUNT, SCHEDULER_OUTPUT) VALUES \
			""";

	private JdbcTestDatabase db;

	@BeforeEach
	void addJobs() throws Exception {
		db = new JdbcTestDatabase();
		SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
		SchedulerDatabaseUtilityUnitTests.createJobListTables(db);
		addJob("alpha", "Alpha Report", "sales", List.of("nightly"));
		addJob("beta", "beta export", "sales", null);
		addJob("gamma", "Gamma_Load", "finance", null);
		addJob("delta", "Delta", "finance", null);
		addJob("epsilon", "Epsilon 100%", "defaultGroup", null);
		// a Collaboration routine that runs, has a run going and needs attention
		addJob("routine", "Routine", ROUTINES, null);
		db.execute(
				// alpha runs one at a time with a run going, beta is paused, gamma runs, the
				// scheduler stopped delta's schedule, and epsilon has none
				"""
						INSERT INTO QRTZ_TRIGGERS VALUES ('alpha','sales',3000,'BLOCKED','CRON',0),\
						('beta','sales',1000,'PAUSED','CRON',0),('gamma','finance',2000,'WAITING','CRON',0),\
						('delta','finance',500,'ERROR','CRON',0),('routine','%s',100,'WAITING','CRON',0)"""
						.formatted(ROUTINES),
				"INSERT INTO QRTZ_JOB_DETAILS VALUES ('alpha','sales',TRUE)",
				"INSERT INTO QRTZ_FIRED_TRIGGERS VALUES ('alpha','sales',100,'EXECUTING'),('routine','%s',50,'EXECUTING')"
						.formatted(ROUTINES),
				// alpha's last run failed, beta's and gamma's succeeded; gamma's schedule
				// then dropped run times. Alpha's rows keep the name it had then, and a
				// deleted job's rows stay with the name and group they keep
				RUN_COLUMNS
						+ """
								('alpha','sales','Old Alpha',FALSE,TIMESTAMP '2026-01-01 00:00:00',TIMESTAMP '2026-01-01 00:00:01','1000','SUCCESS',NULL,'first'),\
								('beta','sales',NULL,TRUE,TIMESTAMP '2026-01-01 06:00:00',TIMESTAMP '2026-01-01 06:00:02','2000','SUCCESS',NULL,NULL),\
								('gamma','finance',NULL,TRUE,TIMESTAMP '2026-01-02 00:00:00',TIMESTAMP '2026-01-02 00:00:03','3000','SUCCESS',NULL,NULL),\
								('alpha','sales','Old Alpha',TRUE,TIMESTAMP '2026-01-03 00:00:00',TIMESTAMP '2026-01-03 00:00:04','4000','FAILED',NULL,'failed output'),\
								('gamma','finance',NULL,FALSE,TIMESTAMP '2026-01-04 00:00:00',TIMESTAMP '2026-01-04 00:00:00',NULL,'SKIPPED',3,NULL),\
								('gone','sales','Gone Job',TRUE,TIMESTAMP '2026-01-05 00:00:00',TIMESTAMP '2026-01-05 00:01:00','5000','SUCCESS',NULL,NULL)""",
				// the routine's runs, and a deleted routine's, end last
				RUN_COLUMNS
						+ """
								('routine','%1$s','Routine',TRUE,TIMESTAMP '2026-01-06 00:00:00',TIMESTAMP '2026-01-06 00:00:05','5000','FAILED',NULL,NULL),\
								('old routine','%1$s','Old Routine',TRUE,TIMESTAMP '2026-01-07 00:00:00',TIMESTAMP '2026-01-07 00:00:05','5000','SUCCESS',NULL,NULL)"""
								.formatted(ROUTINES));
	}

	@AfterEach
	void closeDatabase() throws Exception {
		SchedulerDatabaseUtility.queryUtil = null;
		db.close();
	}

	private static void addJob(String jobId, String name, String group, List<String> tags) {
		assertTrue(SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", jobId, name, group, "cron",
				TimeZone.getTimeZone("UTC"), "recipe", "", "category", false, null, tags));
	}

	private static ScheduledJobFilter filter(String search, Set<String> searchGroups, ScheduledJobStatus status,
			JobRunResult lastRunResult) {
		return new ScheduledJobFilter(null, null, search, searchGroups, status, lastRunResult);
	}

	private static List<String> pageIds(ScheduledJobFilter filter, ScheduledJobOrder order, long limit, long offset)
			throws Exception {
		return SchedulerDatabaseUtility.retrieveJobPage(filter, order, limit, offset).stream()
				.map(job -> job.get("jobId")).toList();
	}

	private static List<String> runJobIds(ScheduledJobFilter filter, JobRunResult result, long limit, long offset)
			throws Exception {
		return runJobIds(filter, result, null, limit, offset);
	}

	private static List<String> runJobIds(ScheduledJobFilter filter, JobRunResult result, Instant since, long limit,
			long offset) throws Exception {
		return SchedulerDatabaseUtility.retrieveRunPage(filter, result, since, limit, offset).stream()
				.map(run -> (String) run.get("jobId")).toList();
	}

	@Test
	void aJobPageIsOrderedAndPagedInTheDatabase() throws Exception {
		ScheduledJobFilter all = ScheduledJobFilter.NONE;
		assertEquals(List.of("alpha", "beta", "delta", "epsilon", "gamma"),
				pageIds(all, ScheduledJobOrder.BY_NAME, 0, 0));
		assertEquals(List.of("delta", "epsilon"), pageIds(all, ScheduledJobOrder.BY_NAME, 2, 2));
		assertEquals(List.of("gamma", "epsilon", "delta", "beta", "alpha"),
				pageIds(all, new ScheduledJobOrder(Sort.NAME, true), 0, 0));
		// the jobs that have not run come last either way, by name
		assertEquals(List.of("alpha", "gamma", "beta", "delta", "epsilon"),
				pageIds(all, new ScheduledJobOrder(Sort.LAST_RUN, true), 0, 0));
		assertEquals(List.of("beta", "gamma", "alpha", "delta", "epsilon"),
				pageIds(all, new ScheduledJobOrder(Sort.LAST_RUN, false), 0, 0));
		// only a running schedule has a next run
		assertEquals(List.of("gamma", "alpha", "beta", "delta", "epsilon"),
				pageIds(all, new ScheduledJobOrder(Sort.NEXT_RUN, false), 0, 0));
		assertEquals(5, SchedulerDatabaseUtility.countJobs(all));
	}

	@Test
	void aJobGivesANextRunOnlyWhileItsScheduleRuns() throws Exception {
		Map<String, String> delta = SchedulerDatabaseUtility.retrieveJobPage(
				new ScheduledJobFilter("delta", null, null, null, null, null), ScheduledJobOrder.BY_NAME, 0, 0).get(0);
		// the scheduler stopped delta's schedule, so its trigger's time is no next run
		assertEquals("ERROR", delta.get("triggerState"));
		assertNull(delta.get("nextRunAt"));
		Map<String, String> gamma = SchedulerDatabaseUtility.retrieveJobPage(
				new ScheduledJobFilter("gamma", null, null, null, null, null), ScheduledJobOrder.BY_NAME, 0, 0).get(0);
		assertEquals("1970-01-01T00:00:02Z", gamma.get("nextRunAt"));
	}

	@Test
	void aJobPageKeepsTheJobsInAStateOrWithALastResult() throws Exception {
		ScheduledJobOrder byName = ScheduledJobOrder.BY_NAME;
		assertEquals(List.of("alpha", "gamma"),
				pageIds(filter(null, null, ScheduledJobStatus.ACTIVE, null), byName, 0, 0));
		assertEquals(List.of("beta"), pageIds(filter(null, null, ScheduledJobStatus.PAUSED, null), byName, 0, 0));
		// a failed last run, a stopped schedule and no schedule each need attention
		assertEquals(List.of("alpha", "delta", "epsilon"),
				pageIds(filter(null, null, ScheduledJobStatus.ATTENTION, null), byName, 0, 0));
		assertEquals(List.of("alpha"), pageIds(filter(null, null, ScheduledJobStatus.RUNNING, null), byName, 0, 0));
		assertEquals(List.of("beta", "gamma"), pageIds(filter(null, null, null, JobRunResult.SUCCESS), byName, 0, 0));
		assertEquals(List.of("alpha"), pageIds(filter(null, null, null, JobRunResult.FAILED), byName, 0, 0));
		assertEquals(3, SchedulerDatabaseUtility.countJobs(filter(null, null, ScheduledJobStatus.ATTENTION, null)));
		assertEquals(List.of("delta", "gamma"),
				pageIds(new ScheduledJobFilter(null, "finance", null, null, null, null), byName, 0, 0));
		assertEquals(List.of("beta"),
				pageIds(new ScheduledJobFilter("beta", null, null, null, null, null), byName, 0, 0));
	}

	@Test
	void aSearchMatchesTheNameIdProjectOrATagAndReadsItsTextLiterally() throws Exception {
		ScheduledJobOrder byName = ScheduledJobOrder.BY_NAME;
		assertEquals(List.of("alpha"), pageIds(filter("NIGHTLY", null, null, null), byName, 0, 0));
		assertEquals(List.of("delta", "gamma"), pageIds(filter("fin", null, null, null), byName, 0, 0));
		assertEquals(List.of("beta"), pageIds(filter("BET", null, null, null), byName, 0, 0));
		// LIKE's wildcards in the text are only text
		assertEquals(List.of("gamma"), pageIds(filter("_", null, null, null), byName, 0, 0));
		assertEquals(List.of("epsilon"), pageIds(filter("100%", null, null, null), byName, 0, 0));
		// the projects whose name matches add their jobs
		assertEquals(List.of("alpha", "beta"), pageIds(filter("Revenue", Set.of("sales"), null, null), byName, 0, 0));
		assertEquals(2, SchedulerDatabaseUtility.countJobs(filter("Revenue", Set.of("sales"), null, null)));
		assertTrue(pageIds(filter("nothing like it", null, null, null), byName, 0, 0).isEmpty());
	}

	@Test
	void theSummaryCountsEveryJobByStateAndGroup() throws Exception {
		assertEquals(new ScheduledJobCounts(5, 2, 1, 3, 1), SchedulerDatabaseUtility.retrieveJobCounts());
		assertEquals(Map.of("sales", 2L, "finance", 2L, "defaultGroup", 1L),
				SchedulerDatabaseUtility.retrieveJobGroupCounts());
		assertEquals("2026-01-05T00:01:00Z", SchedulerDatabaseUtility.retrieveHistoryUpdatedAt());
	}

	@Test
	void theJobsWithARunGoingAreCountedByAQueryOfTheirOwn() throws Exception {
		clearInvocations(db.connection);
		assertEquals(1, SchedulerDatabaseUtility.retrieveJobCounts().running());
		ArgumentCaptor<String> statements = ArgumentCaptor.forClass(String.class);
		verify(db.connection, atLeastOnce()).prepareStatement(statements.capture());
		// SQL Server takes no subquery inside an aggregate
		assertFalse(statements.getAllValues().stream().anyMatch(sql -> sql.contains("SUM(CASE WHEN EXISTS")));
		assertTrue(statements.getAllValues().stream().anyMatch(sql -> sql.startsWith("SELECT COUNT(*) FROM")
				&& sql.contains("EXISTS (SELECT 1 FROM QRTZ_FIRED_TRIGGERS")));
	}

	@Test
	void aRunPageListsTheRowsOfEveryJobNewestFirst() throws Exception {
		assertEquals(List.of("gone", "gamma", "alpha", "gamma", "beta", "alpha"),
				runJobIds(ScheduledJobFilter.NONE, null, 0, 0));
		assertEquals(List.of("gamma", "alpha"), runJobIds(ScheduledJobFilter.NONE, null, 2, 1));
		// the rows of the jobs in a state now
		assertEquals(List.of("beta"), runJobIds(filter(null, null, ScheduledJobStatus.PAUSED, null), null, 0, 0));
		assertEquals(List.of("alpha", "alpha"),
				runJobIds(filter(null, null, ScheduledJobStatus.RUNNING, null), null, 0, 0));
		assertEquals(List.of("gone", "gamma", "beta", "alpha"),
				runJobIds(ScheduledJobFilter.NONE, JobRunResult.SUCCESS, 0, 0));
		assertEquals(List.of("gamma"), runJobIds(ScheduledJobFilter.NONE, JobRunResult.SKIPPED, 0, 0));
		assertEquals(List.of("alpha", "alpha"), runJobIds(filter("nightly", null, null, null), null, 0, 0));
		assertEquals(List.of("alpha"), runJobIds(filter("nightly", null, null, null), JobRunResult.FAILED, 0, 0));
	}

	@Test
	void aRunRowGivesItsJobTimesResultAndOutput() throws Exception {
		List<Map<String, Object>> rows = SchedulerDatabaseUtility.retrieveRunPage(ScheduledJobFilter.NONE, null, null,
				3, 0);
		Map<String, Object> skipped = rows.get(1);
		assertEquals("SKIPPED", skipped.get("result"));
		assertEquals(3, skipped.get("skippedCount"));
		assertNull(skipped.get("durationMs"));
		Map<String, Object> failed = rows.get(2);
		// a job that exists gives its name now, not the one its row keeps
		assertEquals("Alpha Report", failed.get("jobName"));
		assertEquals("sales", failed.get("jobGroup"));
		assertEquals(false, failed.get("jobDeleted"));
		assertEquals("2026-01-03T00:00:00Z", failed.get("startedAt"));
		assertEquals("2026-01-03T00:00:04Z", failed.get("endedAt"));
		assertEquals(4000L, failed.get("durationMs"));
		assertEquals("FAILED", failed.get("result"));
		assertNull(failed.get("skippedCount"));
		assertEquals("failed output", failed.get("output"));
	}

	@Test
	void aDeletedJobsRowsGiveTheNameAndGroupTheyKeep() throws Exception {
		db.execute(RUN_COLUMNS
				+ """
						('lost','sales',NULL,TRUE,TIMESTAMP '2026-01-05 12:00:00',TIMESTAMP '2026-01-05 12:00:01','1000','FAILED',NULL,NULL)""");
		List<Map<String, Object>> rows = SchedulerDatabaseUtility.retrieveRunPage(ScheduledJobFilter.NONE, null, null,
				2, 0);
		Map<String, Object> lost = rows.get(0);
		assertEquals("lost", lost.get("jobId"));
		assertEquals(true, lost.get("jobDeleted"));
		// a row that keeps no name gives none
		assertNull(lost.get("jobName"));
		assertEquals("sales", lost.get("jobGroup"));
		Map<String, Object> gone = rows.get(1);
		assertEquals(true, gone.get("jobDeleted"));
		assertEquals("Gone Job", gone.get("jobName"));
		assertEquals("sales", gone.get("jobGroup"));
		assertEquals(5000L, gone.get("durationMs"));
		// a job moved to another group gives its group now, which the group filter
		// matches; a deleted job's rows match the group they keep
		db.execute("UPDATE SMSS_JOB_RECIPES SET JOB_GROUP = 'finance' WHERE JOB_ID = 'beta'");
		assertEquals(List.of("gamma", "gamma", "beta"),
				runJobIds(new ScheduledJobFilter(null, "finance", null, null, null, null), null, 0, 0));
		assertEquals(List.of("lost", "gone", "alpha", "alpha"),
				runJobIds(new ScheduledJobFilter(null, "sales", null, null, null, null), null, 0, 0));
		// the job id and the result match a deleted job's rows too
		assertEquals(List.of("gone"),
				runJobIds(new ScheduledJobFilter("gone", null, null, null, null, null), null, 0, 0));
		assertEquals(List.of("lost", "alpha"), runJobIds(ScheduledJobFilter.NONE, JobRunResult.FAILED, 0, 0));
	}

	@Test
	void aSearchFindsADeletedJobsRowsByWhatTheyKeep() throws Exception {
		db.execute(RUN_COLUMNS
				+ """
						('old-export','archive','Nightly Export',TRUE,TIMESTAMP '2025-12-31 00:00:00',TIMESTAMP '2025-12-31 00:00:01','1000','SUCCESS',NULL,NULL)""");
		// by the name it keeps, beside a job that exists found by its tag
		assertEquals(List.of("alpha", "alpha", "old-export"),
				runJobIds(filter("nightly", null, null, null), null, 0, 0));
		assertEquals(List.of("gone"), runJobIds(filter("GONE JOB", null, null, null), null, 0, 0));
		// by its job id and the group it keeps
		assertEquals(List.of("old-export"), runJobIds(filter("old-exp", null, null, null), null, 0, 0));
		assertEquals(List.of("old-export"), runJobIds(filter("archiv", null, null, null), null, 0, 0));
		// by the name of the project its group names
		assertEquals(List.of("old-export"), runJobIds(filter("Revenue", Set.of("archive"), null, null), null, 0, 0));
		assertEquals(List.of("gone", "alpha", "beta", "alpha"),
				runJobIds(filter("Revenue", Set.of("sales"), null, null), null, 0, 0));
		// a job that exists is found by its name now, not the name its rows keep
		assertTrue(runJobIds(filter("old alpha", null, null, null), null, 0, 0).isEmpty());
	}

	@Test
	void aSearchFindsTheProjectsOfTheGroupsDeletedJobsRanIn() throws Exception {
		db.execute(RUN_COLUMNS
				+ """
						('old-export','archive','Export',TRUE,TIMESTAMP '2025-12-31 00:00:00',TIMESTAMP '2025-12-31 00:00:01','1000','SUCCESS',NULL,NULL)""");
		assertEquals(Set.of("sales", "finance", "defaultGroup", "archive"),
				SchedulerDatabaseUtility.retrieveJobAndRunGroups());
		Set<String> lookedUp = new HashSet<>();
		try (var projects = mockStatic(SecurityProjectUtils.class)) {
			projects.when(() -> SecurityProjectUtils.getProjectDisplayNamesByIds(anyCollection())).thenAnswer(call -> {
				Collection<?> ids = call.getArgument(0);
				ids.forEach(id -> lookedUp.add(String.valueOf(id)));
				return Map.of("sales", "Revenue", "archive", "Revenue Archive", "finance", "Costs");
			});
			ScheduledJobFilter filter = ScheduledJobFilter.of(null, null, "revenue", null, null);
			// the groups of the jobs and of the runs are looked up, the routines' left out
			assertEquals(Set.of("sales", "finance", "defaultGroup", "archive"), lookedUp);
			assertEquals(Set.of("sales", "archive"), filter.searchGroups());
			assertEquals(List.of("gone", "alpha", "beta", "alpha", "old-export"), runJobIds(filter, null, 0, 0));
		}
	}

	@Test
	void aJobStateNeverKeepsADeletedJobsRows() throws Exception {
		assertEquals(List.of("gamma", "alpha", "gamma", "alpha"),
				runJobIds(filter(null, null, ScheduledJobStatus.ACTIVE, null), null, 0, 0));
		assertEquals(List.of("alpha", "alpha"),
				runJobIds(filter(null, null, ScheduledJobStatus.ATTENTION, null), null, 0, 0));
		// gone's last run succeeded too, but a deleted job is in no state
		assertEquals(List.of("gamma", "gamma", "beta"),
				runJobIds(filter(null, null, null, JobRunResult.SUCCESS), null, 0, 0));
	}

	@Test
	void aWindowKeepsTheRowsThatStartedSinceItsStart() throws Exception {
		Instant since = Instant.parse("2026-01-03T00:00:00Z");
		assertEquals(List.of("gone", "gamma", "alpha"), runJobIds(ScheduledJobFilter.NONE, null, since, 0, 0));
		assertEquals(List.of("gamma", "alpha"), runJobIds(ScheduledJobFilter.NONE, null, since, 2, 1));
		assertEquals(List.of("alpha"), runJobIds(ScheduledJobFilter.NONE, JobRunResult.FAILED, since, 0, 0));
		assertTrue(runJobIds(ScheduledJobFilter.NONE, null, Instant.parse("2026-02-01T00:00:00Z"), 0, 0).isEmpty());
	}

	@Test
	void theRoutinesAreLeftOutOfEveryRead() throws Exception {
		ScheduledJobFilter routine = new ScheduledJobFilter("routine", null, null, null, null, null);
		ScheduledJobFilter routines = new ScheduledJobFilter(null, ROUTINES, null, null, null, null);
		assertTrue(pageIds(routine, ScheduledJobOrder.BY_NAME, 0, 0).isEmpty());
		assertTrue(pageIds(routines, ScheduledJobOrder.BY_NAME, 0, 0).isEmpty());
		assertEquals(0, SchedulerDatabaseUtility.countJobs(routines));
		assertTrue(pageIds(filter("rout", null, null, null), ScheduledJobOrder.BY_NAME, 0, 0).isEmpty());
		assertTrue(runJobIds(routine, null, 0, 0).isEmpty());
		assertTrue(runJobIds(routines, null, 0, 0).isEmpty());
		assertTrue(
				runJobIds(new ScheduledJobFilter("old routine", null, null, null, null, null), null, 0, 0).isEmpty());
		assertTrue(runJobIds(filter(null, null, ScheduledJobStatus.RUNNING, null), null, 0, 0).stream()
				.noneMatch("routine"::equals));
		assertFalse(SchedulerDatabaseUtility.retrieveJobGroupCounts().containsKey(ROUTINES));
		assertFalse(SchedulerDatabaseUtility.retrieveJobAndRunGroups().contains(ROUTINES));
		// the routines' rows end last, and the history's last row is still gone's
		assertEquals("2026-01-05T00:01:00Z", SchedulerDatabaseUtility.retrieveHistoryUpdatedAt());
		// the stats count the other jobs' runs and triggers only
		var stats = SchedulerDatabaseUtility.computeSchedulerAuditStats(Instant.parse("2025-12-01T00:00:00Z"),
				Instant.parse("2026-02-01T00:00:00Z"), java.time.ZoneOffset.UTC);
		assertEquals(5, stats.totalRuns());
		assertEquals(1, stats.failures());
		assertEquals(3, SchedulerDatabaseUtility.getOverdueTriggerCount(10_000L));
		assertEquals(500L, SchedulerDatabaseUtility.getNextScheduledRunTime(0L));
	}

	@Test
	void rowsThatStartTogetherComeInOneOrderOnEveryPage() throws Exception {
		db.execute(
				"""
						INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, JOB_NAME, IS_LATEST, EXECUTION_DUE, EXECUTION_START, \
						EXECUTION_END, EXECUTION_RESULT) VALUES \
						('tie-b','sales','B',TRUE,TIMESTAMP '2026-01-07 23:00:00',TIMESTAMP '2026-01-08 00:00:00',TIMESTAMP '2026-01-08 00:00:01','SUCCESS'),\
						('tie-a','sales','A',FALSE,TIMESTAMP '2026-01-07 23:00:00',TIMESTAMP '2026-01-08 00:00:00',TIMESTAMP '2026-01-08 00:00:01','SUCCESS'),\
						('tie-a','sales','A',TRUE,TIMESTAMP '2026-01-07 23:30:00',TIMESTAMP '2026-01-08 00:00:00',TIMESTAMP '2026-01-08 00:00:01','FAILED')""");
		List<Map<String, Object>> rows = SchedulerDatabaseUtility.retrieveRunPage(ScheduledJobFilter.NONE, null, null,
				3, 0);
		// by job, and a job's rows that started
		// and ended together by when they were due
		assertEquals(List.of("tie-a", "tie-a", "tie-b"), rows.stream().map(run -> run.get("jobId")).toList());
		assertEquals(List.of("FAILED", "SUCCESS", "SUCCESS"), rows.stream().map(run -> run.get("result")).toList());
		for (int offset = 0; offset < 3; offset++) {
			assertEquals(List.of(rows.get(offset)),
					SchedulerDatabaseUtility.retrieveRunPage(ScheduledJobFilter.NONE, null, null, 1, offset));
		}
	}

	@Test
	void aLongListOfProjectGroupsIsWrittenAsSeveralInLists() throws Exception {
		List<String> groups = new ArrayList<>();
		for (int i = 0; i < 1500; i++) {
			groups.add("group" + i);
		}
		List<Object> values = new ArrayList<>();
		String condition = SchedulerDatabaseUtility.inCondition("G", groups, values);
		assertEquals(groups, values);
		assertEquals(2, condition.split(" IN \\(", -1).length - 1);
		assertTrue(condition.startsWith("(G IN (?"));
		assertTrue(condition.contains("?) OR G IN (?"));
		assertEquals(1000, condition.substring(0, condition.indexOf(" OR ")).chars().filter(c -> c == '?').count());

		Set<String> searchGroups = new HashSet<>(groups);
		searchGroups.add("sales");
		ScheduledJobFilter revenue = filter("Revenue", searchGroups, null, null);
		assertEquals(List.of("alpha", "beta"), pageIds(revenue, ScheduledJobOrder.BY_NAME, 0, 0));
		assertEquals(2, SchedulerDatabaseUtility.countJobs(revenue));
		assertEquals(List.of("gone", "alpha", "beta", "alpha"), runJobIds(revenue, null, 0, 0));
	}

	@Test
	void aDatabaseThatWritesNoOffsetSkipsTheOffsetsRowsAsItReadsThem() throws Exception {
		var util = spy(db.engine.getQueryUtil());
		doReturn(RdbmsTypeEnum.SYNAPSE).when(util).getDbType();
		SchedulerDatabaseUtility.queryUtil = util;
		assertEquals(List.of("gamma", "alpha"), runJobIds(ScheduledJobFilter.NONE, null, 2, 1));
		verify(util).addLimitOffsetToQuery(any(StringBuilder.class), eq(3L), eq(0L));
		assertTrue(runJobIds(ScheduledJobFilter.NONE, null, 2, 10).isEmpty());
		assertEquals(List.of("delta", "epsilon"), pageIds(ScheduledJobFilter.NONE, ScheduledJobOrder.BY_NAME, 2, 2));
		assertEquals(List.of("epsilon", "gamma"), pageIds(ScheduledJobFilter.NONE, ScheduledJobOrder.BY_NAME, 0, 3));
	}

	@Test
	void aLikePatternEscapesTheWildcardsInItsText() {
		assertEquals("%50!%!_a!!%", SchedulerDatabaseUtility.likePattern("50%_A!"));
	}
}
