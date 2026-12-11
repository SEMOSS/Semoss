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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongPredicate;

import org.junit.jupiter.api.Test;
import org.quartz.CronExpression;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobKey;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;

import prerna.reactor.scheduler.JobRunWaitLimit.Decision;
import prerna.rpa.config.JobConfigKeys;

/**
 * The wait limit of a job that waits for its last run: a run its schedule fires
 * runs within the limit, is skipped past it, and when several times passed,
 * runs for the newest within the limit and skips the older ones, with the
 * reason the skipped-run listener would give. Other runs always run.
 */
class JobRunWaitLimitUnitTests {

	private static final JobKey JOB = JobKey.jobKey("job", "project");
	private static final TimeZone UTC = TimeZone.getTimeZone("UTC");
	private static final String EVERY_FIVE_MINUTES = "0 0/5 * * * ?";
	private static final LongPredicate NO_RUN_GOING = moment -> false;

	@Test
	void aRunWithinTheLimitRunsWhenItWasDue() throws Exception {
		Decision decision = decide(3, "10:05:00", "10:07:00", null, NO_RUN_GOING);
		assertTrue(decision.runs());
		assertEquals(at("10:05:00"), decision.dueAt());
		assertNull(decision.skipped());

		// a run exactly the limit late still runs
		Decision atTheLimit = decide(3, "10:05:00", "10:08:00", null, NO_RUN_GOING);
		assertTrue(atTheLimit.runs());
		assertNull(atTheLimit.skipped());
	}

	@Test
	void aRunPastTheLimitIsSkipped() throws Exception {
		Decision decision = decide(3, "10:05:00", "10:09:00", null, NO_RUN_GOING);
		assertFalse(decision.runs());
		assertEquals(new SkippedJobRun("job", "project", at("10:05:00"), at("10:09:00"), 1,
				JobRunSkipReason.SCHEDULER_UNAVAILABLE), decision.skipped());
	}

	@Test
	void aRunThatWaitedThroughSeveralTimesRunsForTheNewestWithinTheLimit() throws Exception {
		// 10:05, 10:10 and 10:15 passed; 10:15 is two minutes late
		Decision decision = decide(5, "10:05:00", "10:17:00", null, NO_RUN_GOING);
		assertTrue(decision.runs());
		assertEquals(at("10:15:00"), decision.dueAt());
		assertEquals(new SkippedJobRun("job", "project", at("10:05:00"), at("10:17:00"), 2,
				JobRunSkipReason.SCHEDULER_UNAVAILABLE), decision.skipped());
	}

	@Test
	void aRunWhoseNewestTimeIsPastTheLimitSkipsEveryTime() throws Exception {
		// 10:05, 10:10 and 10:15 passed; 10:15 is four minutes late
		Decision decision = decide(3, "10:05:00", "10:19:00", null, NO_RUN_GOING);
		assertFalse(decision.runs());
		assertEquals(new SkippedJobRun("job", "project", at("10:05:00"), at("10:19:00"), 3,
				JobRunSkipReason.SCHEDULER_UNAVAILABLE), decision.skipped());
	}

	@Test
	void skippedTimesGiveTheReasonTheListenerGives() throws Exception {
		AtomicInteger runReads = new AtomicInteger();
		LongPredicate runGoing = moment -> {
			runReads.incrementAndGet();
			return moment == at("10:05:00");
		};
		assertEquals(JobRunSkipReason.LAST_RUN_GOING,
				decide(3, "10:05:00", "10:19:00", null, runGoing).skipped().reason());
		assertEquals(JobRunSkipReason.SCHEDULER_UNAVAILABLE,
				decide(3, "10:10:00", "10:19:00", null, runGoing).skipped().reason());

		// times before the schedule was last resumed passed while it was paused
		runReads.set(0);
		assertEquals(JobRunSkipReason.SCHEDULE_PAUSED,
				decide(3, "10:05:00", "10:19:00", at("10:18:00"), runGoing).skipped().reason());
		assertEquals(0, runReads.get());
		// a resume before the first time skipped was an earlier pause
		assertEquals(JobRunSkipReason.LAST_RUN_GOING,
				decide(3, "10:05:00", "10:19:00", at("09:00:00"), runGoing).skipped().reason());
	}

	@Test
	void aScheduledRunIsDueWhenQuartzFirstPlannedItAndReadsTheMarkOfAPause() {
		JobDataMap data = new JobDataMap(
				Map.of(JobConfigKeys.MAX_WAIT_MINUTES, 5, JobConfigKeys.SCHEDULE_PAUSED_UNTIL, at("10:17:00")));
		// Quartz planned the run held since 10:05 again for when it could start
		Trigger trigger = ScheduleJobReactor.buildTrigger(JOB, EVERY_FIVE_MINUTES, UTC, JobOverlap.WAIT);
		Decision decision = JobRunWaitLimit.decide(context(trigger, data, "10:17:03", "10:00:00"), at("10:17:03"),
				NO_RUN_GOING);
		assertTrue(decision.runs());
		assertEquals(at("10:15:00"), decision.dueAt());
		assertEquals(new SkippedJobRun("job", "project", at("10:05:00"), at("10:17:03"), 2,
				JobRunSkipReason.SCHEDULE_PAUSED), decision.skipped());
	}

	@Test
	void runsAUserAsksForOrThePlatformStartsAndJobsWithNoLimitAlwaysRun() {
		JobDataMap limited = new JobDataMap(Map.of(JobConfigKeys.MAX_WAIT_MINUTES, 1));
		Trigger oneTime = TriggerBuilder.newTrigger().forJob(JOB).build();
		Decision requested = JobRunWaitLimit.decide(context(oneTime, limited, "10:17:03", null), at("10:30:00"),
				NO_RUN_GOING);
		assertEquals(new Decision(true, at("10:17:03"), null), requested);

		JobDataMap startup = new JobDataMap(limited);
		startup.putAll(JobRunTrigger.STARTUP.jobData());
		assertEquals(new Decision(true, at("10:17:03"), null),
				JobRunWaitLimit.decide(context(oneTime, startup, "10:17:03", null), at("10:30:00"), NO_RUN_GOING));

		Trigger cron = ScheduleJobReactor.buildTrigger(JOB, EVERY_FIVE_MINUTES, UTC, JobOverlap.WAIT);
		assertEquals(new Decision(true, at("10:05:00"), null), JobRunWaitLimit
				.decide(context(cron, new JobDataMap(), "10:17:03", "10:00:00"), at("10:17:03"), NO_RUN_GOING));
	}

	@Test
	void aLimitIsAWholeNumberOfMinutesUpToAWeekOrNone() {
		assertNull(JobRunWaitLimit.parse(null));
		assertNull(JobRunWaitLimit.parse(" "));
		assertEquals(0, JobRunWaitLimit.parse("0"));
		assertEquals(30, JobRunWaitLimit.parse("30"));
		assertEquals(30, JobRunWaitLimit.parse("30.0"));
		assertEquals(JobRunWaitLimit.MAX_MINUTES, JobRunWaitLimit.parse("10080"));
		for (String refused : new String[] { "10081", "-1", "1.5", "soon" }) {
			IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
					() -> JobRunWaitLimit.parse(refused), refused);
			assertEquals("maxWaitMinutes must be a whole number of minutes from 1 to 10080, or 0 for no limit",
					error.getMessage());
		}
	}

	@Test
	void onlyAJobThatWaitsKeepsALimit() {
		assertEquals(30, JobRunWaitLimit.limitToSave(30, null, JobOverlap.WAIT));
		assertNull(JobRunWaitLimit.limitToSave(null, null, JobOverlap.WAIT));
		// a call that leaves the limit out keeps it while the job waits
		assertEquals(20, JobRunWaitLimit.limitToSave(null, 20, JobOverlap.WAIT));
		assertNull(JobRunWaitLimit.limitToSave(null, 20, JobOverlap.SKIP));
		assertNull(JobRunWaitLimit.limitToSave(0, 20, JobOverlap.WAIT));
		assertNull(JobRunWaitLimit.limitToSave(0, 20, JobOverlap.ALLOW));
		for (JobOverlap overlap : new JobOverlap[] { JobOverlap.SKIP, JobOverlap.ALLOW }) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> JobRunWaitLimit.limitToSave(30, null, overlap));
			assertEquals("Only a job that waits for its last run can skip late runs", refused.getMessage());
		}
	}

	@Test
	void aJobsDataKeepsItsLimitWhenItHasOne() {
		assertEquals(30, JobRunWaitLimit.read(new JobDataMap(Map.of(JobConfigKeys.MAX_WAIT_MINUTES, 30))));
		assertNull(JobRunWaitLimit.read(new JobDataMap()));
		assertNull(JobRunWaitLimit.read(new JobDataMap(Map.of(JobConfigKeys.MAX_WAIT_MINUTES, 0))));
	}

	/**
	 * Decides a run of a job every five minutes in UTC, first due at a time of
	 * 2026-01-01 and starting at another.
	 */
	private static Decision decide(int limitMinutes, String firstDue, String start, Long pausedUntil,
			LongPredicate runGoingAt) throws Exception {
		CronExpression schedule = new CronExpression(EVERY_FIVE_MINUTES);
		schedule.setTimeZone(UTC);
		return JobRunWaitLimit.decide(JOB, schedule, limitMinutes, at(firstDue), at(start), pausedUntil, runGoingAt);
	}

	/**
	 * A run Quartz fired with a trigger, the run's data, the time it planned the
	 * run for and the time it planned the trigger's run before, or null for none.
	 */
	private static JobExecutionContext context(Trigger trigger, JobDataMap data, String planned, String previous) {
		JobExecutionContext context = mock(JobExecutionContext.class);
		when(context.getJobDetail())
				.thenReturn(JobBuilder.newJob(JobOverlap.WAIT.jobClass()).withIdentity(JOB).build());
		when(context.getTrigger()).thenReturn(trigger);
		when(context.getMergedJobDataMap()).thenReturn(data);
		when(context.getScheduledFireTime()).thenReturn(new Date(at(planned)));
		when(context.getPreviousFireTime()).thenReturn(previous == null ? null : new Date(at(previous)));
		return context;
	}

	private static long at(String time) {
		return Instant.parse("2026-01-01T" + time + "Z").toEpochMilli();
	}
}
