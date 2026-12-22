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
package prerna.rpa.quartz.jobs.insight;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.TimeZone;

import org.apache.logging.log4j.ThreadContext;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.quartz.CronScheduleBuilder;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobKey;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;

import prerna.auth.AuthProvider;
import prerna.logging.SemossLogUtils;
import prerna.reactor.scheduler.JobOverlap;
import prerna.reactor.scheduler.JobRun;
import prerna.reactor.scheduler.JobRunResult;
import prerna.reactor.scheduler.JobRunSkipReason;
import prerna.reactor.scheduler.JobRunTrigger;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.reactor.scheduler.SkippedJobRun;
import prerna.rpa.config.JobConfigKeys;
import prerna.util.Utility;

/**
 * A scheduled run of a job with a wait limit: past the limit it records its
 * times as skipped and never calls the scheduler endpoint; within it, it
 * records the older times as skipped and runs for the newest. Runs a user asks
 * for run whatever the limit. The scheduler endpoint is not defined here, so a
 * run that goes ahead is recorded as one the endpoint failed.
 */
class RunPixelJobFromDBUnitTests {

	private static final JobKey JOB = JobKey.jobKey("job", "project");
	private static final TimeZone UTC = TimeZone.getTimeZone("UTC");
	private static final long MINUTE = 60_000L;

	@Test
	void aRunPastItsWaitLimitIsSkippedWithoutRunningItsPixel() throws Exception {
		// a schedule whose one time passed half an hour ago
		ZonedDateTime due = ZonedDateTime.now(ZoneOffset.UTC).minusMinutes(30).truncatedTo(ChronoUnit.SECONDS);
		String once = "%d %d %d %d %d ? %d".formatted(due.getSecond(), due.getMinute(), due.getHour(),
				due.getDayOfMonth(), due.getMonthValue(), due.getYear());
		long dueAt = due.toInstant().toEpochMilli();
		Trigger trigger = cron(once);

		try (var mocks = new Mocks()) {
			new RunPixelJobFromDB().execute(mocks.context(trigger, 1, dueAt + 30 * MINUTE, dueAt - 60 * MINUTE));

			ArgumentCaptor<SkippedJobRun> skipped = ArgumentCaptor.forClass(SkippedJobRun.class);
			mocks.database.verify(() -> SchedulerDatabaseUtility.insertSkippedJobRun(skipped.capture()));
			assertEquals("job", skipped.getValue().jobId());
			assertEquals("project", skipped.getValue().jobGroup());
			assertEquals(dueAt, skipped.getValue().dueAt());
			assertEquals(1, skipped.getValue().count());
			assertEquals(JobRunSkipReason.SCHEDULER_UNAVAILABLE, skipped.getValue().reason());
			mocks.database.verify(
					() -> SchedulerDatabaseUtility.insertIntoExecutionTable(anyString(), anyString(), anyString()),
					never());
			mocks.database.verify(() -> SchedulerDatabaseUtility.insertIntoAuditTrailTable(any()), never());
		}
	}

	@Test
	void aRunThatWaitedThroughSeveralTimesRunsForTheNewestAndSkipsTheOthers() throws Exception {
		// a schedule every minute, whose run before this one was ten minutes ago, and a
		// run Quartz planned again for when it could start
		long previous = Instant.now().truncatedTo(ChronoUnit.MINUTES).toEpochMilli() - 10 * MINUTE;
		Trigger trigger = cron("0 * * * * ?");

		try (var mocks = new Mocks()) {
			mocks.database.when(() -> SchedulerDatabaseUtility.jobRunWasGoingAt("job", "project", previous + MINUTE))
					.thenReturn(true);
			new RunPixelJobFromDB().execute(mocks.context(trigger, 5, previous + MINUTE + 30_000L, previous));

			ArgumentCaptor<JobRun> run = ArgumentCaptor.forClass(JobRun.class);
			mocks.database.verify(() -> SchedulerDatabaseUtility.insertIntoAuditTrailTable(run.capture()));
			// the run is due at the newest time on the schedule before it started
			long newest = run.getValue().startedAt() / MINUTE * MINUTE;
			assertEquals(newest, run.getValue().dueAt());
			assertEquals(JobRunTrigger.SCHEDULE, run.getValue().trigger());
			assertEquals(JobRunResult.ENDPOINT_ERROR, run.getValue().result());

			ArgumentCaptor<SkippedJobRun> skipped = ArgumentCaptor.forClass(SkippedJobRun.class);
			mocks.database.verify(() -> SchedulerDatabaseUtility.insertSkippedJobRun(skipped.capture()));
			assertEquals(
					new SkippedJobRun("job", "project", previous + MINUTE, run.getValue().startedAt(),
							(int) ((newest - previous - MINUTE) / MINUTE), JobRunSkipReason.LAST_RUN_GOING),
					skipped.getValue());
		}
	}

	@Test
	void aRunAUserAsksForRunsWhateverTheLimit() throws Exception {
		Trigger oneTime = TriggerBuilder.newTrigger().forJob(JOB).build();
		long asked = System.currentTimeMillis() - 30 * MINUTE;

		try (var mocks = new Mocks()) {
			new RunPixelJobFromDB().execute(mocks.context(oneTime, 1, asked, null));

			ArgumentCaptor<JobRun> run = ArgumentCaptor.forClass(JobRun.class);
			mocks.database.verify(() -> SchedulerDatabaseUtility.insertIntoAuditTrailTable(run.capture()));
			assertEquals(asked, run.getValue().dueAt());
			assertEquals(JobRunTrigger.REQUEST, run.getValue().trigger());
			mocks.database.verify(() -> SchedulerDatabaseUtility.insertSkippedJobRun(any()), never());
			mocks.database.verify(() -> SchedulerDatabaseUtility.jobRunWasGoingAt(anyString(), anyString(), anyLong()),
					never());
		}
	}

	@Test
	void theLinesARunLogsNameTheJobAndTheUserItRunsAsUntilTheRunEnds() throws Exception {
		Trigger oneTime = TriggerBuilder.newTrigger().forJob(JOB).build();
		Map<String, String> duringTheRun = new HashMap<>();
		ThreadContext.clearMap();

		try (var mocks = new Mocks()) {
			mocks.database.when(() -> SchedulerDatabaseUtility.insertIntoAuditTrailTable(any())).thenAnswer(call -> {
				duringTheRun.putAll(ThreadContext.getImmutableContext());
				return true;
			});
			new RunPixelJobFromDB().execute(mocks.context(oneTime, 1, System.currentTimeMillis(), null));
		}

		assertEquals("job", duringTheRun.get(SemossLogUtils.SCHEDULED_JOB_ID));
		assertEquals("alice", duringTheRun.get(SemossLogUtils.USER_ID));
		assertEquals(AuthProvider.NATIVE.getLabel(), duringTheRun.get(SemossLogUtils.USER_TYPE));
		assertNull(ThreadContext.get(SemossLogUtils.SCHEDULED_JOB_ID));
		assertNull(ThreadContext.get(SemossLogUtils.USER_ID));
		assertNull(ThreadContext.get(SemossLogUtils.USER_TYPE));
	}

	@Test
	void aRunsLogFieldsNameTheFirstOfTheJobsLogins() {
		Map<String, String> fields = RunPixelJobFromDB.runLogFields("job", "MICROSOFT:corp:abc-123,NATIVE:alice");

		assertEquals(Map.of(SemossLogUtils.SCHEDULED_JOB_ID, "job", SemossLogUtils.USER_ID, "corp:abc-123",
				SemossLogUtils.USER_TYPE, AuthProvider.MICROSOFT.getLabel()), fields);
	}

	@Test
	void aRunsLogFieldsNameOnlyTheJobWhenItKeepsNoLoginThatCanBeRead() {
		Map<String, String> onlyTheJob = Map.of(SemossLogUtils.SCHEDULED_JOB_ID, "job");

		assertEquals(onlyTheJob, RunPixelJobFromDB.runLogFields("job", null));
		assertEquals(onlyTheJob, RunPixelJobFromDB.runLogFields("job", " "));
		assertEquals(onlyTheJob, RunPixelJobFromDB.runLogFields("job", "alice"));
		assertEquals(onlyTheJob, RunPixelJobFromDB.runLogFields("job", "NATIVE:"));
	}

	/**
	 * The cron trigger of a job that waits for its last run, as ScheduleJob builds
	 * it, in UTC.
	 */
	private static Trigger cron(String cronExpression) {
		return TriggerBuilder.newTrigger().forJob(JOB)
				.withSchedule(JobOverlap.WAIT.applyTo(CronScheduleBuilder.cronSchedule(cronExpression).inTimeZone(UTC)))
				.build();
	}

	/**
	 * The scheduler tables and the platform's settings, mocked for one test: no
	 * scheduler endpoint is defined.
	 */
	private static final class Mocks implements AutoCloseable {

		private final MockedStatic<Utility> utility = mockStatic(Utility.class);
		private final MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class);

		/**
		 * A run of the job "job" in the group "project", fired by a trigger, for a job
		 * with a wait limit, planned for a time after the trigger's run before.
		 *
		 * @param trigger        the trigger that fired the run
		 * @param maxWaitMinutes the job's wait limit
		 * @param planned        the time Quartz planned the run for
		 * @param previous       the time it planned the trigger's run before for, or
		 *                       null for none
		 * @return the run
		 */
		private JobExecutionContext context(Trigger trigger, int maxWaitMinutes, long planned, Long previous) {
			JobDataMap data = new JobDataMap(Map.of(JobConfigKeys.PIXEL, "1+1;", JobConfigKeys.USER_ACCESS,
					"NATIVE:alice", JobConfigKeys.MAX_WAIT_MINUTES, maxWaitMinutes));
			JobExecutionContext context = mock(JobExecutionContext.class);
			when(context.getJobDetail()).thenReturn(
					JobBuilder.newJob(JobOverlap.WAIT.jobClass()).withIdentity(JOB).usingJobData(data).build());
			when(context.getMergedJobDataMap()).thenReturn(data);
			when(context.getTrigger()).thenReturn(trigger);
			when(context.getScheduledFireTime()).thenReturn(new Date(planned));
			when(context.getPreviousFireTime()).thenReturn(previous == null ? null : new Date(previous));
			return context;
		}

		@Override
		public void close() {
			database.close();
			utility.close();
		}
	}
}
