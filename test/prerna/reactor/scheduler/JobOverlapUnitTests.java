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

import java.util.TimeZone;

import org.junit.jupiter.api.Test;
import org.quartz.CronTrigger;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Trigger;

import prerna.rpa.quartz.jobs.insight.NonConcurrentRunPixelJobFromDB;
import prerna.rpa.quartz.jobs.insight.RunPixelJobFromDB;

class JobOverlapUnitTests {

	@Test
	void aSettingIsReadInAnyLetterCaseAndBlankIsNone() {
		assertEquals(JobOverlap.WAIT, JobOverlap.parse(" wait "));
		assertEquals(JobOverlap.SKIP, JobOverlap.parse("SKIP"));
		assertNull(JobOverlap.parse(null));
		assertNull(JobOverlap.parse("  "));
		var error = assertThrows(IllegalArgumentException.class, () -> JobOverlap.parse("sometimes"));
		assertEquals("Overlap must be one of ALLOW, WAIT, SKIP", error.getMessage());
	}

	@Test
	void onlyAllowRunsOnTheClassQuartzLetsOverlap() {
		assertEquals(RunPixelJobFromDB.class, JobOverlap.ALLOW.jobClass());
		assertEquals(NonConcurrentRunPixelJobFromDB.class, JobOverlap.WAIT.jobClass());
		assertEquals(NonConcurrentRunPixelJobFromDB.class, JobOverlap.SKIP.jobClass());
		assertFalse(jobFor(JobOverlap.ALLOW).isConcurrentExecutionDisallowed());
		assertTrue(jobFor(JobOverlap.WAIT).isConcurrentExecutionDisallowed());
		assertTrue(jobFor(JobOverlap.SKIP).isConcurrentExecutionDisallowed());
	}

	@Test
	void onlySkipDropsARunHeldPastItsTime() {
		assertEquals(CronTrigger.MISFIRE_INSTRUCTION_SMART_POLICY,
				triggerFor(JobOverlap.ALLOW).getMisfireInstruction());
		assertEquals(CronTrigger.MISFIRE_INSTRUCTION_SMART_POLICY, triggerFor(JobOverlap.WAIT).getMisfireInstruction());
		assertEquals(CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING, triggerFor(JobOverlap.SKIP).getMisfireInstruction());
	}

	@Test
	void eachSettingReadsBackFromWhatQuartzStores() {
		for (JobOverlap overlap : JobOverlap.values()) {
			assertEquals(overlap, JobOverlap.of(jobFor(overlap), triggerFor(overlap)));
		}
		// a job whose runs can overlap is ALLOW whatever its misfire setting
		assertEquals(JobOverlap.ALLOW, JobOverlap.of(false, CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING));
		// a job with no trigger is read by its class alone
		assertEquals(JobOverlap.WAIT, JobOverlap.of(jobFor(JobOverlap.SKIP), null));
	}

	private static JobDetail jobFor(JobOverlap overlap) {
		return JobBuilder.newJob(overlap.jobClass()).withIdentity("job", "project").storeDurably().build();
	}

	private static Trigger triggerFor(JobOverlap overlap) {
		return ScheduleJobReactor.buildTrigger(JobKey.jobKey("job", "project"), "0 0 12 * * ?",
				TimeZone.getTimeZone("UTC"), overlap);
	}
}
