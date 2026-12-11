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
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.TimeZone;

import org.junit.jupiter.api.Test;
import org.quartz.JobDataMap;
import org.quartz.JobKey;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;

import prerna.rpa.config.JobConfigKeys;

class JobRunUnitTests {

	// every five minutes, read in UTC
	private static final Trigger EVERY_FIVE_MINUTES = ScheduleJobReactor.buildTrigger(JobKey.jobKey("job", "project"),
			"0 0/5 * * * ?", TimeZone.getTimeZone("UTC"), JobOverlap.WAIT);
	private static final Trigger ONE_TIME = TriggerBuilder.newTrigger().forJob(JobKey.jobKey("job", "project")).build();

	@Test
	void aRunFiredOnTheScheduleIsDueAtItsPlannedTime() {
		assertEquals(at("10:05:00"),
				JobRun.dueAt(EVERY_FIVE_MINUTES, date("10:05:00"), date("10:00:00"), at("10:05:02")));
	}

	@Test
	void aRunHeldBehindAnEarlierRunWasDueAtTheFirstTimeItMissed() {
		// the 10:00 run ended at 10:12, so Quartz planned the held run again for then
		assertEquals(at("10:05:00"),
				JobRun.dueAt(EVERY_FIVE_MINUTES, date("10:12:30"), date("10:00:00"), at("10:12:31")));
		// the run before it was itself held, and is not a time on the schedule
		assertEquals(at("10:15:00"),
				JobRun.dueAt(EVERY_FIVE_MINUTES, date("10:25:10"), date("10:12:30"), at("10:25:11")));
	}

	@Test
	void aRunWithNoRunBeforeItOrNoScheduleIsDueAtItsPlannedTime() {
		assertEquals(at("10:12:30"), JobRun.dueAt(EVERY_FIVE_MINUTES, date("10:12:30"), null, at("10:12:31")));
		assertEquals(at("10:12:30"), JobRun.dueAt(ONE_TIME, date("10:12:30"), date("10:00:00"), at("10:12:31")));
		assertEquals(at("10:12:31"), JobRun.dueAt(ONE_TIME, null, null, at("10:12:31")));
	}

	@Test
	void whatStartedARunIsReadFromItsTrigger() {
		assertEquals(JobRunTrigger.SCHEDULE, JobRunTrigger.of(EVERY_FIVE_MINUTES, new JobDataMap()));
		assertEquals(JobRunTrigger.REQUEST, JobRunTrigger.of(ONE_TIME, new JobDataMap()));
		assertEquals(JobRunTrigger.REQUEST,
				JobRunTrigger.of(ONE_TIME, new JobDataMap(Map.of(JobConfigKeys.PIXEL, "1 + 1;"))));
		assertEquals(JobRunTrigger.STARTUP, JobRunTrigger.of(ONE_TIME, JobRunTrigger.STARTUP.jobData()));
	}

	@Test
	void aRunEndsByWhatTheSchedulerEndpointAnswered() {
		assertEquals(JobRunResult.SUCCESS, JobRunResult.of(200, new JobRunSteps(2, 0, null)));
		assertEquals(JobRunResult.FAILED, JobRunResult.of(200, new JobRunSteps(2, 1, "No such database")));
		// the endpoint lists the pixel's steps once the pixel has run, so an answer
		// with none is a run whose pixel did not run
		assertEquals(JobRunResult.ENDPOINT_ERROR, JobRunResult.of(200, JobRunSteps.read(null)));
		assertEquals(JobRunResult.ENDPOINT_ERROR, JobRunResult.of(200, JobRunSteps.read("<html>Sign in</html>")));
		assertEquals(JobRunResult.ENDPOINT_ERROR,
				JobRunResult.of(401, JobRunSteps.read("{\"errorMessage\":\"User session is invalid\"}")));
		assertEquals(JobRunResult.ENDPOINT_ERROR, JobRunResult.of(500, new JobRunSteps(2, 0, null)));
		assertEquals(JobRunResult.ENDPOINT_ERROR, JobRunResult.of(JobRunResult.NO_ANSWER, JobRunSteps.read(null)));
	}

	@Test
	void aStoredResultIsReadByItsName() {
		assertEquals(JobRunResult.SKIPPED, JobRunResult.read("SKIPPED"));
		assertEquals(JobRunResult.ENDPOINT_ERROR, JobRunResult.read("ENDPOINT_ERROR"));
		assertNull(JobRunResult.read("true"));
		assertNull(JobRunResult.read(null));
	}

	@Test
	void aRequestedRunCarriesWhoAskedForItOnItsTrigger() {
		JobRunRequester requester = new JobRunRequester("alice", "NATIVE");
		JobDataMap data = requester.jobData();
		assertEquals(requester, JobRunRequester.read(data));
		assertEquals(JobRunTrigger.REQUEST, JobRunTrigger.of(ONE_TIME, data));
		// a run no user asked for names none
		assertNull(JobRunRequester.read(new JobDataMap()));
		assertNull(JobRunRequester.read(JobRunTrigger.STARTUP.jobData()));
	}

	private static long at(String time) {
		return Instant.parse("2026-01-01T" + time + "Z").toEpochMilli();
	}

	private static Date date(String time) {
		return new Date(at(time));
	}
}
