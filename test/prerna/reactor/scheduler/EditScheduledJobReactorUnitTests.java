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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.Date;
import java.util.Map;
import java.util.TimeZone;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.quartz.CronTrigger;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.Trigger;
import org.quartz.Trigger.TriggerState;
import org.quartz.TriggerKey;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.rpa.config.JobConfigKeys;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Saving changes to a scheduled job: the time zone, recipe parameters and
 * startup setting a call leaves out are kept, a job keeps its category and its
 * paused schedule, a job moved to another group is scheduled under its new key
 * before it leaves its old one, and a job whose saved row cannot be updated is
 * put back as it was.
 */
class EditScheduledJobReactorUnitTests {

	private static final JobKey JOB = JobKey.jobKey("job", "project");
	private static final JobKey MOVED = JobKey.jobKey("job", "other");
	private static final TriggerKey TRIGGER = ScheduleJobReactor.getTriggerKey("job", "project");
	private static final TriggerKey MOVED_TRIGGER = ScheduleJobReactor.getTriggerKey("job", "other");
	private static final String CRON = "0 0 8 ? * MON";
	private static final TimeZone UTC = TimeZone.getTimeZone("UTC");
	private static final TimeZone STORED_ZONE = TimeZone.getTimeZone("America/Chicago");
	private static final String STORED_PARAMETERS = "x = 1";

	@Test
	void aCallThatLeavesTheStartupSettingOutKeepsTheJobsOwn() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(true, false);
			mocks.edit("project", null);
			ArgumentCaptor<JobDetail> saved = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).addJob(saved.capture(), eq(true));
			assertEquals(true, saved.getValue().getJobDataMap().get(JobConfigKeys.TRIGGER_ON_LOAD));
			mocks.verifyRowSaved("project", true);
		}
	}

	@Test
	void aCallThatLeavesTheTimeZoneAndRecipeParametersOutKeepsTheJobsOwn() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			mocks.cronTz = null;
			Object saved = mocks.edit("project", null);

			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			ArgumentCaptor<Trigger> trigger = ArgumentCaptor.forClass(Trigger.class);
			verify(mocks.scheduler).addJob(job.capture(), eq(true));
			verify(mocks.scheduler).rescheduleJob(eq(TRIGGER), trigger.capture());
			assertEquals(STORED_PARAMETERS, job.getValue().getJobDataMap().getString(JobConfigKeys.PIXEL_PARAMETERS));
			assertEquals(STORED_ZONE.getID(),
					job.getValue().getJobDataMap().getString(JobConfigKeys.JOB_CRON_TIMEZONE));
			assertEquals(STORED_ZONE, ((CronTrigger) trigger.getValue()).getTimeZone());
			mocks.verifyRowSaved("project", false, STORED_ZONE, STORED_PARAMETERS);
			assertEquals(STORED_PARAMETERS, ((Map<?, ?>) saved).get(JobConfigKeys.PIXEL_PARAMETERS));
		}
	}

	@Test
	void aWaitLimitTheCallLeavesOutIsKeptWhileTheJobWaits() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.storedMaxWaitMinutes = 30;
			mocks.jobExists(false, false);
			Object saved = mocks.edit("project", null);
			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).addJob(job.capture(), eq(true));
			assertEquals(30, job.getValue().getJobDataMap().get(JobConfigKeys.MAX_WAIT_MINUTES));
			mocks.verifyRowSavedWithLimit(30);
			assertEquals(30, ((Map<?, ?>) saved).get(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()));
		}
	}

	@Test
	void aWaitLimitACallSendsReplacesTheJobsOwnAndZeroClearsIt() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.storedMaxWaitMinutes = 30;
			mocks.jobExists(false, false);
			// a pixel number can come as a decimal
			mocks.maxWaitMinutes = 45.0;
			mocks.edit("project", null);
			mocks.verifyRowSavedWithLimit(45);
		}
		try (var mocks = new Mocks(false)) {
			mocks.storedMaxWaitMinutes = 30;
			mocks.jobExists(false, false);
			mocks.maxWaitMinutes = 0;
			Object saved = mocks.edit("project", null);
			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).addJob(job.capture(), eq(true));
			assertFalse(job.getValue().getJobDataMap().containsKey(JobConfigKeys.MAX_WAIT_MINUTES));
			mocks.verifyRowSavedWithLimit(null);
			assertNull(((Map<?, ?>) saved).get(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()));
		}
	}

	@Test
	void aSaveThatLeavesTheJobOtherThanWaitClearsItsLimit() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.storedMaxWaitMinutes = 30;
			mocks.jobExists(false, false);
			mocks.overlap = "SKIP";
			mocks.edit("project", null);
			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).addJob(job.capture(), eq(true));
			assertFalse(job.getValue().getJobDataMap().containsKey(JobConfigKeys.MAX_WAIT_MINUTES));
			mocks.verifyRowSavedWithLimit(null);
		}
	}

	@Test
	void aWaitLimitOnAJobThatDoesNotWaitIsRefusedBeforeTheJobChanges() throws Exception {
		// the call turns the job to ALLOW and sends a limit
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			mocks.overlap = "ALLOW";
			mocks.maxWaitMinutes = 30;
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("project", null));
			assertEquals("Only a job that waits for its last run can skip late runs", refused.getMessage());
			verify(mocks.scheduler, never()).addJob(any(JobDetail.class), anyBoolean());
			mocks.verifyRowNeverSaved();
		}
		// the job skips late runs already
		try (var mocks = new Mocks(false)) {
			mocks.storedOverlap = JobOverlap.SKIP;
			mocks.jobExists(false, false);
			mocks.maxWaitMinutes = 30;
			assertThrows(IllegalArgumentException.class, () -> mocks.edit("project", null));
			verify(mocks.scheduler, never()).addJob(any(JobDetail.class), anyBoolean());
		}
		// a limit that is not a whole number of minutes up to a week
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			mocks.maxWaitMinutes = JobRunWaitLimit.MAX_MINUTES + 1;
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("project", null));
			assertEquals("maxWaitMinutes must be a whole number of minutes from 1 to 10080, or 0 for no limit",
					refused.getMessage());
			verify(mocks.scheduler, never()).addJob(any(JobDetail.class), anyBoolean());
		}
	}

	@Test
	void recipeParametersACallSendsReplaceOrClearTheJobsOwn() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			mocks.recipeParameters = " y = 2 ";
			mocks.edit("project", null);
			mocks.verifyRowSaved("project", false, UTC, "y = 2");
		}
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			mocks.recipeParameters = "";
			mocks.edit("project", null);
			ArgumentCaptor<JobDetail> job = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler).addJob(job.capture(), eq(true));
			assertEquals("", job.getValue().getJobDataMap().getString(JobConfigKeys.PIXEL_PARAMETERS));
			mocks.verifyRowSaved("project", false, UTC, "");
		}
	}

	@Test
	void aTimeZoneThatNamesNoZoneIsRefusedBeforeTheJobChanges() throws Exception {
		try (var mocks = new Mocks(true)) {
			mocks.jobExists(false, false);
			mocks.cronTz = "Not/AZone";
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("project", null));
			assertEquals("Unknown time zone 'Not/AZone'", refused.getMessage());
			verify(mocks.scheduler, never()).addJob(any(JobDetail.class), anyBoolean());
			mocks.verifyRowNeverSaved();
		}
	}

	@Test
	void onlyAnAdminCanSetAJobToRunEachTimeThePlatformStarts() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("project", true));
			assertEquals(ScheduleJobReactor.RUN_ON_STARTUP_NEEDS_ADMIN, refused.getMessage());
			verify(mocks.scheduler, never()).addJob(any(JobDetail.class), anyBoolean());
			verify(mocks.scheduler, never()).scheduleJob(any(JobDetail.class), any(Trigger.class));
			mocks.verifyRowNeverSaved();
		}
		try (var mocks = new Mocks(true)) {
			mocks.jobExists(false, false);
			mocks.edit("project", true);
			mocks.verifyRowSaved("project", true);
		}
	}

	@Test
	void aPausedJobStaysPausedAndKeepsItsCategory() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, true);
			mocks.edit("project", null);
			var order = inOrder(mocks.scheduler);
			order.verify(mocks.scheduler).addJob(any(JobDetail.class), eq(true));
			order.verify(mocks.scheduler).rescheduleJob(eq(TRIGGER), any(Trigger.class));
			order.verify(mocks.scheduler).pauseTrigger(TRIGGER);
			mocks.verifyRowSaved("project", false);
		}
	}

	@Test
	void aJobMovedToAnotherGroupIsScheduledThereBeforeItLeavesItsGroup() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, true);
			mocks.edit("other", null);
			ArgumentCaptor<JobDetail> moved = ArgumentCaptor.forClass(JobDetail.class);
			ArgumentCaptor<Trigger> trigger = ArgumentCaptor.forClass(Trigger.class);
			var order = inOrder(mocks.scheduler);
			order.verify(mocks.scheduler).scheduleJob(moved.capture(), trigger.capture());
			order.verify(mocks.scheduler).pauseTrigger(MOVED_TRIGGER);
			order.verify(mocks.scheduler).deleteJob(JOB);
			assertEquals(MOVED, moved.getValue().getKey());
			assertEquals(MOVED_TRIGGER, trigger.getValue().getKey());
			verify(mocks.scheduler, never()).deleteJob(MOVED);
			mocks.verifyRowSaved("other", false);
		}
	}

	@Test
	void aJobThatCannotLeaveItsGroupStaysThere() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			when(mocks.scheduler.deleteJob(JOB)).thenThrow(new SchedulerException("refused"));
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("other", null));
			assertEquals("Unable to schedule the job. Error message = refused", refused.getMessage());
			// the job scheduled under its new key is deleted again
			var order = inOrder(mocks.scheduler);
			order.verify(mocks.scheduler).scheduleJob(any(JobDetail.class), any(Trigger.class));
			order.verify(mocks.scheduler).deleteJob(JOB);
			order.verify(mocks.scheduler).deleteJob(MOVED);
			mocks.verifyRowNeverSaved();
		}
	}

	@Test
	void aJobThatCannotBeScheduledInItsNewGroupIsLeftAsItWas() throws Exception {
		try (var mocks = new Mocks(false)) {
			mocks.jobExists(false, false);
			when(mocks.scheduler.scheduleJob(any(JobDetail.class), any(Trigger.class)))
					.thenThrow(new SchedulerException("exists"));
			assertThrows(IllegalArgumentException.class, () -> mocks.edit("other", null));
			verify(mocks.scheduler, never()).deleteJob(any(JobKey.class));
			mocks.verifyRowNeverSaved();
		}
	}

	@Test
	void aJobWhoseRowCannotBeUpdatedIsPutBackAsItWas() throws Exception {
		try (var mocks = new Mocks(false)) {
			JobDetail previous = mocks.jobExists(false, false);
			mocks.failRowUpdate();
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("project", null));
			assertEquals("The job's changes could not be saved, so it keeps its earlier settings",
					refused.getMessage());
			ArgumentCaptor<Trigger> restored = ArgumentCaptor.forClass(Trigger.class);
			var order = inOrder(mocks.scheduler);
			order.verify(mocks.scheduler).unscheduleJob(TRIGGER);
			order.verify(mocks.scheduler).addJob(previous, true);
			order.verify(mocks.scheduler).scheduleJob(restored.capture());
			assertEquals(TRIGGER, restored.getValue().getKey());
			// a job equals any other with its key, so the instances added are compared
			ArgumentCaptor<JobDetail> added = ArgumentCaptor.forClass(JobDetail.class);
			verify(mocks.scheduler, times(2)).addJob(added.capture(), eq(true));
			assertNotSame(previous, added.getAllValues().get(0));
			assertSame(previous, added.getAllValues().get(1));
			verify(mocks.scheduler, never()).pauseTrigger(any(TriggerKey.class));
		}
	}

	@Test
	void aMovedJobWhoseRowCannotBeUpdatedGoesBackToItsGroupPaused() throws Exception {
		try (var mocks = new Mocks(false)) {
			JobDetail previous = mocks.jobExists(false, true);
			mocks.failRowUpdate();
			assertThrows(IllegalArgumentException.class, () -> mocks.edit("other", null));
			ArgumentCaptor<Trigger> restored = ArgumentCaptor.forClass(Trigger.class);
			var order = inOrder(mocks.scheduler);
			order.verify(mocks.scheduler).deleteJob(JOB);
			order.verify(mocks.scheduler).deleteJob(MOVED);
			order.verify(mocks.scheduler).addJob(previous, true);
			order.verify(mocks.scheduler).scheduleJob(restored.capture());
			order.verify(mocks.scheduler).pauseTrigger(TRIGGER);
			assertEquals(JOB, restored.getValue().getJobKey());
		}
	}

	@Test
	void aJobWhoseSavedRowCannotBeReadIsNotChanged() throws Exception {
		try (var mocks = new Mocks(true)) {
			mocks.jobExists(false, false);
			mocks.recipes.when(() -> SchedulerDatabaseUtility.retrieveJobCategory("job", "project"))
					.thenThrow(new SQLException("down"));
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.edit("other", null));
			assertEquals("The job's saved settings could not be read", refused.getMessage());
			verify(mocks.scheduler, never()).scheduleJob(any(JobDetail.class), any(Trigger.class));
			verify(mocks.scheduler, never()).deleteJob(any(JobKey.class));
			mocks.verifyRowNeverSaved();
		}
	}

	/**
	 * The scheduler, the scheduler tables and a user who can edit every project,
	 * mocked for one test, with the time zone and recipe parameters the edit sends.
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

		/** The time zone the edit sends, or null to leave it out. */
		private String cronTz = "UTC";
		/** The recipe parameters the edit sends, or null to leave them out. */
		private String recipeParameters;
		/** The overlap setting the edit sends, or null to leave it out. */
		private String overlap;
		/** The wait limit the edit sends, or null to leave it out. */
		private Number maxWaitMinutes;
		/** The overlap setting the job has. */
		private JobOverlap storedOverlap = JobOverlap.WAIT;
		/** The wait limit the job has, or null for none. */
		private Integer storedMaxWaitMinutes;

		private Mocks(boolean admin) {
			SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			when(factory.getScheduler()).thenReturn(scheduler);
			security.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(admin);
			projects.when(() -> SecurityProjectUtils.userCanEditProject(any(User.class), anyString())).thenReturn(true);
			recipes.when(() -> SchedulerDatabaseUtility.readRecipe(any())).thenReturn("recipe");
			recipes.when(() -> SchedulerDatabaseUtility.readRecipeParameters(any()))
					.thenAnswer(call -> ValueUtils.trimToEmpty(call.getArgument(0)));
			recipes.when(() -> SchedulerDatabaseUtility.retrieveJobCategory("job", "project")).thenReturn("Reports");
			recipes.when(() -> SchedulerDatabaseUtility.updateJobRecipesTable(any(), any(), any(), any(), any(), any(),
					any(), any(), any(), any(), anyBoolean(), any(), any(), any())).thenReturn(true);
		}

		/**
		 * Puts the job "job" in the group "project" in Quartz, with its cron trigger,
		 * the time zone America/Chicago, the recipe parameters "x = 1", and its overlap
		 * setting and wait limit.
		 *
		 * @param triggerOnLoad whether the job runs each time the platform starts
		 * @param paused        whether its schedule is paused
		 * @return the job
		 */
		private JobDetail jobExists(boolean triggerOnLoad, boolean paused) throws SchedulerException {
			JobDetail job = JobBuilder.newJob(storedOverlap.jobClass()).withIdentity(JOB)
					.usingJobData(ScheduleJobReactor.getJobDataMap("job", "Name", "project", CRON, STORED_ZONE,
							"recipe", STORED_PARAMETERS, triggerOnLoad, storedMaxWaitMinutes, ""))
					.storeDurably().build();
			Trigger trigger = ScheduleJobReactor.buildTrigger(JOB, CRON, STORED_ZONE, storedOverlap);
			when(scheduler.checkExists(JOB)).thenReturn(true);
			when(scheduler.getTriggerState(TRIGGER)).thenReturn(paused ? TriggerState.PAUSED : TriggerState.NORMAL);
			when(scheduler.getJobDetail(JOB)).thenReturn(job);
			when(scheduler.getTrigger(TRIGGER)).thenReturn(trigger);
			when(scheduler.rescheduleJob(eq(TRIGGER), any(Trigger.class))).thenReturn(new Date());
			return job;
		}

		private void failRowUpdate() {
			recipes.when(() -> SchedulerDatabaseUtility.updateJobRecipesTable(any(), any(), any(), any(), any(), any(),
					any(), any(), any(), any(), anyBoolean(), any(), any(), any())).thenReturn(false);
		}

		/**
		 * Checks the job's row was saved in a group, from the group "project", in UTC,
		 * with the recipe parameters the job keeps, the category it keeps and a startup
		 * setting.
		 */
		private void verifyRowSaved(String jobGroup, boolean triggerOnLoad) {
			verifyRowSaved(jobGroup, triggerOnLoad, UTC, STORED_PARAMETERS);
		}

		/**
		 * Checks the job's row was saved in a group, from the group "project", with a
		 * time zone, recipe parameters, the category it keeps and a startup setting.
		 */
		private void verifyRowSaved(String jobGroup, boolean triggerOnLoad, TimeZone zone, String parameters) {
			recipes.verify(() -> SchedulerDatabaseUtility.updateJobRecipesTable(any(), any(), eq("job"), eq("Name"),
					eq(jobGroup), eq(CRON), eq(zone), eq("recipe"), eq(parameters), eq("Reports"), eq(triggerOnLoad),
					eq(storedMaxWaitMinutes), eq("project"), any()));
		}

		/**
		 * Checks the job's row was saved in the group "project" with a wait limit.
		 */
		private void verifyRowSavedWithLimit(Integer limit) {
			recipes.verify(() -> SchedulerDatabaseUtility.updateJobRecipesTable(any(), any(), eq("job"), any(),
					eq("project"), any(), any(), any(), any(), any(), anyBoolean(), eq(limit), eq("project"), any()));
		}

		private void verifyRowNeverSaved() {
			recipes.verify(() -> SchedulerDatabaseUtility.updateJobRecipesTable(any(), any(), any(), any(), any(),
					any(), any(), any(), any(), any(), anyBoolean(), any(), any(), any()), never());
		}

		/**
		 * Saves the job "job", now in the group "project", in a group, with a startup
		 * setting or none, and gives what the reactor returns.
		 */
		private Object edit(String jobGroup, Boolean triggerOnLoad) {
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(user);
			NounStore store = new NounStore("all");
			store.makeGenRowStruct(ReactorKeysEnum.JOB_ID.getKey()).addLiteral("job");
			store.makeGenRowStruct(ReactorKeysEnum.JOB_NAME.getKey()).addLiteral("Name");
			store.makeGenRowStruct(ReactorKeysEnum.JOB_GROUP.getKey()).addLiteral(jobGroup);
			store.makeGenRowStruct(ReactorKeysEnum.CRON_EXPRESSION.getKey()).addLiteral(CRON);
			if (cronTz != null) {
				store.makeGenRowStruct(ReactorKeysEnum.CRON_TZ.getKey()).addLiteral(cronTz);
			}
			store.makeGenRowStruct(ReactorKeysEnum.RECIPE.getKey()).addLiteral("recipe");
			if (recipeParameters != null) {
				store.makeGenRowStruct(ReactorKeysEnum.RECIPE_PARAMETERS.getKey()).addLiteral(recipeParameters);
			}
			store.makeGenRowStruct("curJobGroup").addLiteral("project");
			if (triggerOnLoad != null) {
				store.makeGenRowStruct(ScheduleJobReactor.TRIGGER_ON_LOAD).addBoolean(triggerOnLoad);
			}
			if (overlap != null) {
				store.makeGenRowStruct(ReactorKeysEnum.OVERLAP.getKey()).addLiteral(overlap);
			}
			if (maxWaitMinutes instanceof Double decimal) {
				store.makeGenRowStruct(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()).addDecimal(decimal);
			} else if (maxWaitMinutes != null) {
				store.makeGenRowStruct(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()).addInteger(maxWaitMinutes.intValue());
			}
			EditScheduledJobReactor reactor = new EditScheduledJobReactor();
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
