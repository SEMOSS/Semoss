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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.time.Instant;
import java.util.Date;
import java.util.TimeZone;

import org.junit.jupiter.api.Test;
import org.quartz.CronExpression;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.spi.OperableTrigger;

import prerna.reactor.scheduler.SkippedJobRunListener.DroppedTimes;
import prerna.rpa.config.JobConfigKeys;
import prerna.util.JdbcTestDatabase;

class SkippedJobRunListenerUnitTests {

	private static final JobKey JOB = JobKey.jobKey("job", "project");
	private static final TimeZone UTC = TimeZone.getTimeZone("UTC");
	private static final String EVERY_FIVE_MINUTES = "0 0/5 * * * ?";
	private static final String SKIPPED_ROW = " FROM SMSS_AUDIT_TRAIL WHERE EXECUTION_RESULT = 'SKIPPED' AND JOB_ID = ";

	@Test
	void aTriggerSetToSkipDropsTheTimesThatPassed() {
		// the 10:05 run was held behind a run that ended at 10:17
		DroppedTimes dropped = SkippedJobRunListener.readDroppedTimes(cron(JobOverlap.SKIP, date("10:05:00")),
				date("10:17:00"), false);
		assertEquals(JOB, dropped.jobKey());
		assertEquals(EVERY_FIVE_MINUTES, dropped.cronExpression());
		assertEquals(date("10:05:00"), dropped.first());
		assertEquals(date("10:17:00"), dropped.droppedAt());
		assertFalse(dropped.paused());
		// a job set to wait runs once the time has passed, so it drops nothing
		assertNull(SkippedJobRunListener.readDroppedTimes(cron(JobOverlap.WAIT, date("10:05:00")), date("10:17:00"),
				false));
		// a one-time trigger has no schedule to drop times from
		Trigger oneTime = TriggerBuilder.newTrigger().forJob(JOB).build();
		assertNull(SkippedJobRunListener.readDroppedTimes(oneTime, date("10:17:00"), false));
		// a time still to come is not dropped
		assertNull(SkippedJobRunListener.readDroppedTimes(cron(JobOverlap.SKIP, date("10:20:00")), date("10:17:00"),
				false));
	}

	@Test
	void theDroppedTimesAreCountedOnTheSchedule() throws Exception {
		CronExpression schedule = new CronExpression(EVERY_FIVE_MINUTES);
		schedule.setTimeZone(UTC);
		// 10:05, 10:10 and 10:15
		assertEquals(3, SkippedJobRun.count(schedule, date("10:05:00"), date("10:17:00")));
		assertEquals(1, SkippedJobRun.count(schedule, date("10:05:00"), date("10:05:00")));
		// a schedule that fires every second is counted up to the most that are kept
		CronExpression everySecond = new CronExpression("* * * * * ?");
		everySecond.setTimeZone(UTC);
		assertEquals(SkippedJobRun.MAX_COUNT, SkippedJobRun.count(everySecond, date("00:00:00"),
				new Date(at("00:00:00") + (SkippedJobRun.MAX_COUNT + 50) * 1000L)));
	}

	@Test
	void droppedTimesAreSavedWithHowManyThereWereAndWhy() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(SchedulerDatabaseUtilityUnitTests.AUDIT_TRAIL_TABLE,
					SchedulerDatabaseUtilityUnitTests.JOB_NAMES_TABLE);
			// a run of the job went from 10:00 to 10:17
			assertTrue(SchedulerDatabaseUtility.insertIntoAuditTrailTable(
					new JobRun("job", "project", at("10:00:00"), at("10:00:00"), at("10:17:00"), JobRunResult.SUCCESS,
							JobRunTrigger.SCHEDULE, null, new JobRunSteps(1, 0, null), "text")));

			assertTrue(SkippedJobRunListener
					.record(new DroppedTimes(JOB, EVERY_FIVE_MINUTES, UTC, date("10:05:00"), date("10:17:30"), false)));
			assertEquals(3, db.value("SELECT SKIPPED_COUNT" + SKIPPED_ROW + "'job'"));
			assertEquals("LAST_RUN_GOING", db.value("SELECT SKIP_REASON" + SKIPPED_ROW + "'job'"));

			// no run of this job was going, so the scheduler was not there to start it
			assertTrue(SkippedJobRunListener.record(new DroppedTimes(JobKey.jobKey("idle", "project"),
					EVERY_FIVE_MINUTES, UTC, date("10:05:00"), date("10:17:30"), false)));
			assertEquals("SCHEDULER_UNAVAILABLE", db.value("SELECT SKIP_REASON" + SKIPPED_ROW + "'idle'"));

			// times that passed during a pause are dropped for the pause, whatever ran
			assertTrue(SkippedJobRunListener.record(new DroppedTimes(JobKey.jobKey("paused", "project"),
					EVERY_FIVE_MINUTES, UTC, date("10:05:00"), date("10:17:30"), true)));
			assertEquals("SCHEDULE_PAUSED", db.value("SELECT SKIP_REASON" + SKIPPED_ROW + "'paused'"));

			// a schedule that cannot be read saves nothing
			assertFalse(SkippedJobRunListener.record(new DroppedTimes(JobKey.jobKey("broken", "project"),
					"not a schedule", UTC, date("10:05:00"), date("10:17:30"), false)));
			assertEquals(4, db.count("SMSS_AUDIT_TRAIL"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void timesDroppedAsATriggerResumesPassedWhileItWasPaused() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			SchedulerDatabaseUtility.queryUtil = db.engine.getQueryUtil();
			db.execute(SchedulerDatabaseUtilityUnitTests.AUDIT_TRAIL_TABLE,
					SchedulerDatabaseUtilityUnitTests.JOB_NAMES_TABLE);
			SkippedJobRunListener listener = new SkippedJobRunListener(work -> work.run());
			OperableTrigger trigger = cron(JobOverlap.SKIP, new Date(System.currentTimeMillis() - 12 * 60_000L));
			Scheduler scheduler = mock(Scheduler.class);
			// Quartz tells the listener of the dropped times on the thread that resumes
			doAnswer(call -> {
				listener.triggerMisfired(trigger);
				return null;
			}).when(scheduler).resumeTrigger(trigger.getKey());

			SkippedJobRunListener.resumeTrigger(scheduler, trigger.getKey());
			assertEquals("SCHEDULE_PAUSED", db.value("SELECT SKIP_REASON FROM SMSS_AUDIT_TRAIL"));
			assertEquals(1, db.count("SMSS_AUDIT_TRAIL"));

			// times dropped once the resume is over did not pass during a pause
			listener.triggerMisfired(trigger);
			assertEquals(1L,
					db.value("SELECT COUNT(*) FROM SMSS_AUDIT_TRAIL WHERE SKIP_REASON = 'SCHEDULER_UNAVAILABLE'"));
			// a trigger that drops nothing saves nothing
			listener.triggerMisfired(cron(JobOverlap.WAIT, new Date(System.currentTimeMillis() - 12 * 60_000L)));
			assertEquals(2, db.count("SMSS_AUDIT_TRAIL"));
		} finally {
			SchedulerDatabaseUtility.queryUtil = null;
		}
	}

	@Test
	void aTriggerThatRunsATimeThatPassedIsMarkedWithWhenItResumes() throws Exception {
		SkippedJobRunListener listener = new SkippedJobRunListener(work -> work.run());
		OperableTrigger waiting = cron(JobOverlap.WAIT, new Date(System.currentTimeMillis() - 12 * 60_000L));
		Scheduler scheduler = mock(Scheduler.class);
		// Quartz tells the listener of the passed time on the thread that resumes,
		// before it stores the trigger
		doAnswer(call -> {
			listener.triggerMisfired(waiting);
			return null;
		}).when(scheduler).resumeTrigger(waiting.getKey());

		waiting.getJobDataMap().clearDirtyFlag();
		long before = System.currentTimeMillis();
		SkippedJobRunListener.resumeTrigger(scheduler, waiting.getKey());
		Object mark = waiting.getJobDataMap().get(JobConfigKeys.SCHEDULE_PAUSED_UNTIL);
		assertTrue(mark instanceof Long resumedAt && resumedAt >= before && resumedAt <= System.currentTimeMillis(),
				String.valueOf(mark));
		// the mark is stored with the trigger, as it changed the trigger's data
		assertTrue(waiting.getJobDataMap().isDirty());

		// a time that passes once the resume is over is not a pause
		OperableTrigger late = cron(JobOverlap.WAIT, new Date(System.currentTimeMillis() - 12 * 60_000L));
		listener.triggerMisfired(late);
		assertFalse(late.getJobDataMap().containsKey(JobConfigKeys.SCHEDULE_PAUSED_UNTIL));
	}

	@Test
	void onlyACronTriggerThatRunsATimeThatPassedIsMarked() {
		Date resumedAt = date("10:17:00");
		OperableTrigger skipping = cron(JobOverlap.SKIP, date("10:05:00"));
		SkippedJobRunListener.markPausedUntil(skipping, resumedAt);
		assertFalse(skipping.getJobDataMap().containsKey(JobConfigKeys.SCHEDULE_PAUSED_UNTIL));

		Trigger oneTime = TriggerBuilder.newTrigger().forJob(JOB).build();
		SkippedJobRunListener.markPausedUntil(oneTime, resumedAt);
		assertFalse(oneTime.getJobDataMap().containsKey(JobConfigKeys.SCHEDULE_PAUSED_UNTIL));

		OperableTrigger waiting = cron(JobOverlap.WAIT, date("10:05:00"));
		SkippedJobRunListener.markPausedUntil(waiting, resumedAt);
		assertEquals(resumedAt.getTime(), waiting.getJobDataMap().get(JobConfigKeys.SCHEDULE_PAUSED_UNTIL));
	}

	private static OperableTrigger cron(JobOverlap overlap, Date nextFireTime) {
		OperableTrigger trigger = (OperableTrigger) ScheduleJobReactor.buildTrigger(JOB, EVERY_FIVE_MINUTES, UTC,
				overlap);
		trigger.setNextFireTime(nextFireTime);
		return trigger;
	}

	private static long at(String time) {
		return Instant.parse("2026-01-01T" + time + "Z").toEpochMilli();
	}

	private static Date date(String time) {
		return new Date(at(time));
	}
}
