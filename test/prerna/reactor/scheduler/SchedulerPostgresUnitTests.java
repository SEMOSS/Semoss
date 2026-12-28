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
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.reactors.admin.AdminListScheduledJobsReactor;
import prerna.auth.utils.reactors.admin.AdminScheduledJobSummaryReactor;
import prerna.auth.utils.reactors.admin.AdminSchedulerHistoryReactor;
import prerna.auth.utils.reactors.admin.AdminSchedulerStatsReactor;
import prerna.engine.api.IRDBMSEngine;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * The admin scheduler page read from a PostgreSQL scheduler database: the
 * tables are made as the server makes them at startup, and each admin reactor
 * the page calls reads them with every status, order, search and window it
 * takes. Runs only where Docker can start a disposable PostgreSQL.
 */
class SchedulerPostgresUnitTests {

	private static final String ROUTINES = SchedulerConstants.COLLABORATION_ROUTINES_GROUP;
	private static final Map<String, String> PROJECT_NAMES = Map.of("sales", "Sales Team", "finance", "Finance Team");
	private static final long HOUR = 3_600_000L;

	private static GenericContainer<?> postgres;
	private static Connection connection;
	private static IRDBMSEngine engine;

	@BeforeAll
	static void makeTheSchedulerDatabase() throws Exception {
		assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Disposable PostgreSQL requires Docker");
		postgres = new GenericContainer<>("postgres:18").withEnv("POSTGRES_PASSWORD", "test-only")
				.withEnv("POSTGRES_DB", "scheduler_test").withExposedPorts(5432)
				// over TCP, which the temporary server that sets up the database does not answer
				.waitingFor(Wait.forSuccessfulCommand("pg_isready -h localhost -U postgres"));
		postgres.start();
		connection = DriverManager.getConnection(
				"jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/scheduler_test",
				"postgres", "test-only");
		engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.POSTGRES));
		when(engine.getDatabase()).thenReturn("scheduler_test");
		when(engine.getSchema()).thenReturn("public");
		// the scheduler makes its tables through the engine's insertData
		doAnswer(call -> {
			try (Statement statement = connection.createStatement()) {
				statement.execute(call.getArgument(0));
			}
			return null;
		}).when(engine).insertData(anyString());

		try (MockedStatic<SystemEngineRegistry> registry = mockStatic(SystemEngineRegistry.class)) {
			registry.when(SystemEngineRegistry::getSchedulerDb).thenReturn(engine);
			registry.when(SystemEngineRegistry::getSecurityDb).thenReturn(engine);
			SchedulerDatabaseUtility.queryUtil = engine.getQueryUtil();
			SchedulerDatabaseUtility.initialize();
			addJobsAndRuns();
		}
	}

	@AfterAll
	static void dropTheSchedulerDatabase() throws Exception {
		SchedulerDatabaseUtility.queryUtil = null;
		if (connection != null) {
			connection.close();
		}
		if (postgres != null) {
			postgres.stop();
		}
	}

	/**
	 * Alpha has a run going and its last run failed, beta is paused, gamma runs on
	 * schedule and its schedule dropped run times, and a Collaboration routine runs
	 * too, which every read leaves out.
	 */
	private static void addJobsAndRuns() throws Exception {
		TimeZone utc = TimeZone.getTimeZone("UTC");
		SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "alpha", "Alpha Report", "sales",
				"0 0 * * * ?", utc, "recipe", "", "category", false, null, List.of("nightly"));
		SchedulerDatabaseUtility.insertIntoJobRecipesTable("alice", "NATIVE", "beta", "Beta Export", "sales",
				"0 0 * * * ?", utc, "recipe", "", "category", false, null, null);
		SchedulerDatabaseUtility.insertIntoJobRecipesTable("bob", "NATIVE", "gamma", "Gamma Load", "finance",
				"0 0 * * * ?", utc, "recipe", "", "category", false, 30, null);
		SchedulerDatabaseUtility.insertIntoJobRecipesTable("bob", "NATIVE", "routine", "Routine", ROUTINES,
				"0 0 * * * ?", utc, "recipe", "", "category", false, null, null);

		long now = System.currentTimeMillis();
		try (Statement statement = connection.createStatement()) {
			for (String[] job : new String[][] { { "alpha", "sales", "BLOCKED" }, { "beta", "sales", "PAUSED" },
					{ "gamma", "finance", "WAITING" }, { "routine", ROUTINES, "WAITING" } }) {
				statement.execute("""
						INSERT INTO QRTZ_JOB_DETAILS (SCHED_NAME, JOB_NAME, JOB_GROUP, JOB_CLASS_NAME, IS_DURABLE, \
						IS_NONCONCURRENT, IS_UPDATE_DATA, REQUESTS_RECOVERY) \
						VALUES ('semoss', '%s', '%s', 'prerna.Job', TRUE, TRUE, FALSE, FALSE)""".formatted(job[0],
						job[1]));
				statement.execute("""
						INSERT INTO QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, JOB_NAME, JOB_GROUP, \
						NEXT_FIRE_TIME, PRIORITY, TRIGGER_STATE, TRIGGER_TYPE, START_TIME, MISFIRE_INSTR) \
						VALUES ('semoss', '%1$s', '%2$s', '%1$s', '%2$s', %3$d, 5, '%4$s', 'CRON', 0, 0)"""
						.formatted(job[0], job[1], now + HOUR, job[2]));
			}
			statement.execute(
					"""
							INSERT INTO QRTZ_FIRED_TRIGGERS (SCHED_NAME, ENTRY_ID, TRIGGER_NAME, TRIGGER_GROUP, INSTANCE_NAME, \
							FIRED_TIME, SCHED_TIME, PRIORITY, STATE, JOB_NAME, JOB_GROUP) \
							VALUES ('semoss', 'entry', 'alpha', 'sales', 'node', %1$d, %1$d, 5, 'EXECUTING', 'alpha', 'sales')"""
							.formatted(now - 60_000L));
		}

		run("alpha", "sales", now - 3 * HOUR, JobRunResult.SUCCESS);
		run("alpha", "sales", now - HOUR, JobRunResult.FAILED);
		run("beta", "sales", now - 2 * HOUR, JobRunResult.SUCCESS);
		run("gamma", "finance", now - HOUR / 2, JobRunResult.SUCCESS);
		run("routine", ROUTINES, now - HOUR / 4, JobRunResult.FAILED);
		SchedulerDatabaseUtility.insertSkippedJobRun(new SkippedJobRun("gamma", "finance", now - HOUR / 3,
				now - HOUR / 3, 3, JobRunSkipReason.LAST_RUN_GOING));
	}

	private static void run(String jobId, String jobGroup, long startedAt, JobRunResult result) {
		SchedulerDatabaseUtility.insertIntoAuditTrailTable(new JobRun(jobId, jobGroup, startedAt, startedAt,
				startedAt + 2_000L, result, JobRunTrigger.SCHEDULE, null, new JobRunSteps(2, 0, null), "output"));
	}

	@Test
	void theSummaryCountsTheJobsAndTheirProjects() throws Exception {
		try (Admin admin = new Admin()) {
			Map<?, ?> summary = (Map<?, ?>) admin.run(new AdminScheduledJobSummaryReactor(), Map.of());
			assertEquals(3L, summary.get("jobCount"));
			assertEquals(1L, summary.get("pausedJobs"));
			assertEquals(1L, summary.get("runningJobs"));
			assertEquals(2, ((List<?>) summary.get("projects")).size());
		}
	}

	@Test
	void theStatsReadTheRunsOfTheWindow() throws Exception {
		try (Admin admin = new Admin()) {
			for (String window : List.of("24h", "90m", "7d")) {
				Map<?, ?> stats = (Map<?, ?>) admin.run(new AdminSchedulerStatsReactor(),
						Map.of("window", window, "timeZone", "America/New_York"));
				assertEquals(1L, stats.get("pausedJobs"), window);
			}
			Map<?, ?> stats = (Map<?, ?>) admin.run(new AdminSchedulerStatsReactor(),
					Map.of("window", "24h", "timeZone", "America/New_York"));
			assertEquals(4L, ((Number) stats.get("totalRuns")).longValue());
			assertEquals(1L, ((Number) stats.get("failures")).longValue());
		}
	}

	@Test
	void theJobListReadsEveryStatusOrderAndSearch() throws Exception {
		try (Admin admin = new Admin()) {
			assertEquals(3L, admin.total(Map.of()));
			assertEquals(1L, admin.total(Map.of("status", "PAUSED")));
			assertEquals(1L, admin.total(Map.of("status", "RUNNING")));
			assertEquals(1L, admin.total(Map.of("status", "FAILED")));
			// a tag, a name, and a project's name
			assertEquals(1L, admin.total(Map.of(ReactorKeysEnum.SEARCH.getKey(), "nightly")));
			assertEquals(1L, admin.total(Map.of(ReactorKeysEnum.SEARCH.getKey(), "REPORT")));
			assertEquals(1L, admin.total(Map.of(ReactorKeysEnum.SEARCH.getKey(), "finance team")));
			assertEquals(2L, admin.total(Map.of(ReactorKeysEnum.JOB_GROUP.getKey(), "sales")));
			for (ScheduledJobStatus status : ScheduledJobStatus.values()) {
				admin.total(Map.of("status", status.name()));
			}
			for (ScheduledJobOrder.Sort sort : ScheduledJobOrder.Sort.values()) {
				for (String direction : List.of("asc", "desc")) {
					Map<?, ?> page = (Map<?, ?>) admin.run(new AdminListScheduledJobsReactor(),
							Map.of("orderBy", sort.name(), ReactorKeysEnum.SORT.getKey(), direction,
									ReactorKeysEnum.LIMIT.getKey(), "2", ReactorKeysEnum.OFFSET.getKey(), "1"));
					assertEquals(2, ((List<?>) page.get("jobs")).size(), sort + " " + direction);
				}
			}
		}
	}

	@Test
	void theHistoryReadsTheRowsOfEveryFilter() throws Exception {
		try (Admin admin = new Admin()) {
			// four runs and one row of dropped run times, the routine's left out
			assertEquals(5, admin.runs(Map.of("window", "24h")).size());
			assertEquals(1, admin.runs(Map.of("window", "24h", "result", "FAILED")).size());
			assertEquals(1, admin.runs(Map.of("window", "24h", "result", "SKIPPED")).size());
			assertEquals(2,
					admin.runs(Map.of("window", "24h", ReactorKeysEnum.SEARCH.getKey(), "finance team")).size());
			assertEquals(2, admin.runs(Map.of(ReactorKeysEnum.JOB_ID.getKey(), "alpha")).size());
			assertEquals(2, admin
					.runs(Map.of(ReactorKeysEnum.LIMIT.getKey(), "2", ReactorKeysEnum.OFFSET.getKey(), "1")).size());
			for (ScheduledJobStatus status : ScheduledJobStatus.values()) {
				admin.runs(Map.of("window", "7d", "jobStatus", status.name()));
			}
		}
	}

	/**
	 * An admin who reads the scheduler page, with the scheduler database and the
	 * projects' names mocked for one test.
	 */
	private static final class Admin implements AutoCloseable {

		private final MockedStatic<SystemEngineRegistry> registry = mockStatic(SystemEngineRegistry.class);
		private final MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		private final MockedStatic<SecurityAdminUtils> security = mockStatic(SecurityAdminUtils.class);
		private final MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
		private final User user = mock(User.class);

		private Admin() {
			registry.when(SystemEngineRegistry::getSchedulerDb).thenReturn(engine);
			utility.when(Utility::schedulerForceDisable).thenReturn(false);
			security.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.getProjectDisplayNamesByIds(any())).thenReturn(PROJECT_NAMES);
			SchedulerDatabaseUtility.queryUtil = engine.getQueryUtil();
		}

		/**
		 * Runs a reactor as the admin with the keys given, and gives what it returns.
		 */
		private Object run(AbstractReactor reactor, Map<String, String> keys) {
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(user);
			NounStore store = new NounStore("all");
			new LinkedHashMap<>(keys).forEach((key, value) -> store.makeGenRowStruct(key).addLiteral(value));
			reactor.setInsight(insight);
			reactor.setNounStore(store);
			return reactor.execute().getValue();
		}

		private long total(Map<String, String> keys) {
			return ((Number) ((Map<?, ?>) run(new AdminListScheduledJobsReactor(), keys)).get("total")).longValue();
		}

		private List<?> runs(Map<String, String> keys) {
			return (List<?>) ((Map<?, ?>) run(new AdminSchedulerHistoryReactor(), keys)).get("runs");
		}

		@Override
		public void close() {
			projects.close();
			security.close();
			utility.close();
			registry.close();
		}
	}
}
