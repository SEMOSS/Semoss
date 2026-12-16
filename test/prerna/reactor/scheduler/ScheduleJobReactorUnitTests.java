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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.TimeZone;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.quartz.CronTrigger;
import org.quartz.JobDetail;
import org.quartz.Scheduler;
import org.quartz.Trigger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.rpa.config.JobConfigKeys;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;

/**
 * Scheduling a job: only an admin can have it run each time the platform
 * starts, a new job is saved in the default category, and its time zone is the
 * one the call names or the platform's default.
 */
class ScheduleJobReactorUnitTests {

	private static final String CRON = "0 0 8 ? * MON";

	@Test
	void onlyAnAdminCanScheduleAJobThatRunsEachTimeThePlatformStarts() throws Exception {
		try (var mocks = new Mocks(false)) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.schedule("UTC", true));
			assertEquals(ScheduleJobReactor.RUN_ON_STARTUP_NEEDS_ADMIN, refused.getMessage());
			verify(mocks.scheduler, never()).scheduleJob(any(JobDetail.class), any(Trigger.class));
			mocks.recipes.verify(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(any(), any(), any(), any(),
					any(), any(), any(), any(), any(), any(), anyBoolean(), any(), any()), never());
		}
		try (var mocks = new Mocks(true)) {
			mocks.schedule("UTC", true);
			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).scheduleJob(job.capture(), any(Trigger.class));
			assertEquals(true, job.getValue().getJobDataMap().get(JobConfigKeys.TRIGGER_ON_LOAD));
			mocks.recipes.verify(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(any(), any(), anyString(),
					eq("Name"), eq("project"), eq(CRON), eq(TimeZone.getTimeZone("UTC")), eq("recipe"), eq(""),
					eq("Default"), eq(true), isNull(), any()));
		}
	}

	@Test
	void aJobThatWaitsIsSavedWithItsWaitLimit() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.maxWaitMinutes = 30;
			Object saved = mocks.schedule("UTC", false);
			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).scheduleJob(job.capture(), any(Trigger.class));
			assertEquals(30, job.getValue().getJobDataMap().get(JobConfigKeys.MAX_WAIT_MINUTES));
			mocks.recipes.verify(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(any(), any(), anyString(),
					any(), any(), any(), any(), any(), any(), any(), anyBoolean(), eq(30), any()));
			assertEquals(30, ((Map<?, ?>) saved).get(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()));
			assertEquals("WAIT", ((Map<?, ?>) saved).get(ReactorKeysEnum.OVERLAP.getKey()));
		}
		// left out or 0, the job has no limit
		for (Integer none : new Integer[] { null, 0 }) {
			try (var mocks = new Mocks(false)) {
				mocks.maxWaitMinutes = none;
				Object saved = mocks.schedule("UTC", false);
				ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
				verify(mocks.scheduler).scheduleJob(job.capture(), any(Trigger.class));
				assertFalse(job.getValue().getJobDataMap().containsKey(JobConfigKeys.MAX_WAIT_MINUTES));
				mocks.recipes.verify(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(any(), any(), anyString(),
						any(), any(), any(), any(), any(), any(), any(), anyBoolean(), isNull(), any()));
				assertNull(((Map<?, ?>) saved).get(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()));
			}
		}
	}

	@Test
	void aWaitLimitOnAJobThatDoesNotWaitIsRefusedBeforeTheJobIsScheduled() throws Exception {
		for (String overlap : new String[] { "SKIP", "ALLOW" }) {
			try (var mocks = new Mocks(false)) {
				mocks.overlap = overlap;
				mocks.maxWaitMinutes = 30;
				IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
						() -> mocks.schedule("UTC", false));
				assertEquals("Only a job that waits for its last run can skip late runs", refused.getMessage());
				verify(mocks.scheduler, never()).scheduleJob(any(JobDetail.class), any(Trigger.class));
			}
		}
		// 0 is no limit, which any job can have
		try (var mocks = new Mocks(false)) {
			mocks.overlap = "SKIP";
			mocks.maxWaitMinutes = 0;
			mocks.schedule("UTC", false);
			verify(mocks.scheduler).scheduleJob(any(JobDetail.class), any(Trigger.class));
		}
		try (var mocks = new Mocks(false)) {
			mocks.maxWaitMinutes = -5;
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.schedule("UTC", false));
			assertEquals("maxWaitMinutes must be a whole number of minutes from 1 to 10080, or 0 for no limit",
					refused.getMessage());
			verify(mocks.scheduler, never()).scheduleJob(any(JobDetail.class), any(Trigger.class));
		}
	}

	@Test
	void aJobScheduledWithNoTimeZoneRunsInThePlatformsDefault() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.utility.when(Utility::getApplicationTimeZoneId).thenReturn("America/Chicago");
			mocks.schedule(null, false);
			ArgumentCaptor<Trigger> trigger = ArgumentCaptor.forClass(Trigger.class);
			verify(mocks.scheduler).scheduleJob(any(JobDetail.class), trigger.capture());
			assertEquals(TimeZone.getTimeZone("America/Chicago"), ((CronTrigger) trigger.getValue()).getTimeZone());
		}
	}

	@Test
	void aTimeZoneThatNamesNoZoneIsRefusedBeforeTheJobIsScheduled() throws Exception {
		try (var mocks = new Mocks(true)) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.schedule("Not/AZone", false));
			assertEquals("Unknown time zone 'Not/AZone'", refused.getMessage());
			verify(mocks.scheduler, never()).scheduleJob(any(JobDetail.class), any(Trigger.class));
		}
	}

	@Test
	void aCronTimeZoneIsTheOneNamedOrThePlatformsDefault() {
		assertEquals(TimeZone.getTimeZone("Europe/Paris"), ScheduleJobReactor.readCronTimeZone(" Europe/Paris "));
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> ScheduleJobReactor.readCronTimeZone("Not/AZone"));
		assertEquals("Unknown time zone 'Not/AZone'", refused.getMessage());
		try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			utility.when(Utility::getApplicationTimeZoneId).thenReturn("America/Chicago");
			assertEquals(TimeZone.getTimeZone("America/Chicago"), ScheduleJobReactor.readCronTimeZone(null));
			assertEquals(TimeZone.getTimeZone("America/Chicago"), ScheduleJobReactor.readCronTimeZone("  "));
		}
	}

	/**
	 * The scheduler, the scheduler tables and a user who can edit every project,
	 * mocked for one test.
	 */
	private static final class Mocks implements AutoCloseable {

		private final MockedStatic<Utility> utility = mockStatic(Utility.class);
		private final MockedStatic<SecurityAdminUtils> security = mockStatic(SecurityAdminUtils.class);
		private final MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
		private final MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
		private final MockedStatic<SchedulerDatabaseUtility> recipes = mockStatic(SchedulerDatabaseUtility.class);
		private final MockedStatic<UserAuditTrailUtils> audit = mockStatic(UserAuditTrailUtils.class);
		private final Scheduler scheduler = mock(Scheduler.class);
		private final User user = mock(User.class);

		/** The overlap setting the call sends, or null to leave it out. */
		private String overlap;
		/** The wait limit the call sends, or null to leave it out. */
		private Integer maxWaitMinutes;

		private Mocks(boolean admin) {
			SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			when(factory.getScheduler()).thenReturn(scheduler);
			security.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(admin);
			projects.when(() -> SecurityProjectUtils.userCanEditProject(any(User.class), anyString())).thenReturn(true);
			recipes.when(() -> SchedulerDatabaseUtility.readRecipe(any())).thenReturn("recipe");
			recipes.when(() -> SchedulerDatabaseUtility.readRecipeParameters(any())).thenReturn("");
		}

		/**
		 * Schedules the job "Name" in the group "project" in a time zone, or with none,
		 * and with a startup setting, and gives what the reactor returns.
		 */
		private Object schedule(String cronTz, boolean triggerOnLoad) {
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(user);
			NounStore store = new NounStore("all");
			store.makeGenRowStruct(ReactorKeysEnum.JOB_NAME.getKey()).addLiteral("Name");
			store.makeGenRowStruct(ReactorKeysEnum.JOB_GROUP.getKey()).addLiteral("project");
			store.makeGenRowStruct(ReactorKeysEnum.CRON_EXPRESSION.getKey()).addLiteral(CRON);
			if (cronTz != null) {
				store.makeGenRowStruct(ReactorKeysEnum.CRON_TZ.getKey()).addLiteral(cronTz);
			}
			store.makeGenRowStruct(ReactorKeysEnum.RECIPE.getKey()).addLiteral("recipe");
			store.makeGenRowStruct(ScheduleJobReactor.TRIGGER_ON_LOAD).addBoolean(triggerOnLoad);
			if (overlap != null) {
				store.makeGenRowStruct(ReactorKeysEnum.OVERLAP.getKey()).addLiteral(overlap);
			}
			if (maxWaitMinutes != null) {
				store.makeGenRowStruct(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()).addInteger(maxWaitMinutes);
			}
			ScheduleJobReactor reactor = new ScheduleJobReactor();
			reactor.setInsight(insight);
			reactor.setNounStore(store);
			return reactor.execute().getValue();
		}

		@Override
		public void close() {
			audit.close();
			recipes.close();
			factories.close();
			projects.close();
			security.close();
			utility.close();
		}
	}
}
