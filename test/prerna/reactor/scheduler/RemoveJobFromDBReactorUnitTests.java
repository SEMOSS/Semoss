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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.Trigger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;

class RemoveJobFromDBReactorUnitTests {

	private static final JobKey JOB = JobKey.jobKey("job", "project");

	@Test
	void aJobLeavesQuartzBeforeItsRowGoes() throws Exception {
		try (var mocks = new Mocks()) {
			List<String> steps = new ArrayList<>();
			when(mocks.scheduler.checkExists(JOB)).thenReturn(true, false);
			when(mocks.scheduler.deleteJob(JOB)).thenAnswer(invocation -> steps.add("quartz"));
			mocks.recipes.when(() -> SchedulerDatabaseUtility.removeFromJobRecipesTable("job", "project"))
					.thenAnswer(invocation -> steps.add("row"));
			assertEquals(Map.of("success", List.of("job"), "failed", List.of()), mocks.remove());
			assertEquals(List.of("quartz", "row"), steps);
		}
	}

	@Test
	void aJobQuartzCannotRemoveKeepsItsRow() throws Exception {
		try (var mocks = new Mocks()) {
			when(mocks.scheduler.checkExists(JOB)).thenReturn(true);
			when(mocks.scheduler.deleteJob(JOB)).thenThrow(new SchedulerException("refused"));
			assertEquals(Map.of("success", List.of(), "failed", List.of("job")), mocks.remove());
			mocks.recipes.verify(() -> SchedulerDatabaseUtility.removeFromJobRecipesTable(anyString(), anyString()),
					never());
		}
	}

	@Test
	void aJobWithATriggerLeftInQuartzKeepsItsRow() throws Exception {
		try (var mocks = new Mocks()) {
			when(mocks.scheduler.checkExists(JOB)).thenReturn(true, false);
			when(mocks.scheduler.deleteJob(JOB)).thenReturn(true);
			doReturn(List.of(mock(Trigger.class))).when(mocks.scheduler).getTriggersOfJob(JOB);
			assertEquals(Map.of("success", List.of(), "failed", List.of("job")), mocks.remove());
			mocks.recipes.verify(() -> SchedulerDatabaseUtility.removeFromJobRecipesTable(anyString(), anyString()),
					never());
		}
	}

	@Test
	void aJobOnlyItsRowHoldsIsRemoved() throws Exception {
		try (var mocks = new Mocks()) {
			mocks.recipes.when(() -> SchedulerDatabaseUtility.existsInJobRecipesTable("job", "project"))
					.thenReturn(true);
			mocks.recipes.when(() -> SchedulerDatabaseUtility.removeFromJobRecipesTable("job", "project"))
					.thenReturn(true);
			assertEquals(Map.of("success", List.of("job"), "failed", List.of()), mocks.remove());
		}
	}

	@Test
	void aJobWhoseRowCannotBeDeletedFails() throws Exception {
		try (var mocks = new Mocks()) {
			when(mocks.scheduler.checkExists(JOB)).thenReturn(true, false);
			when(mocks.scheduler.deleteJob(JOB)).thenReturn(true);
			assertEquals(Map.of("success", List.of(), "failed", List.of("job")), mocks.remove());
		}
	}

	@Test
	void aJobIdSentWithAGroupItIsNotInRemovesNothing() throws Exception {
		try (var mocks = new Mocks()) {
			assertEquals(Map.of("success", List.of(), "failed", List.of("job")), mocks.remove());
			verify(mocks.scheduler, never()).deleteJob(any(JobKey.class));
			mocks.recipes.verify(() -> SchedulerDatabaseUtility.removeFromJobRecipesTable(anyString(), anyString()),
					never());
		}
	}

	/**
	 * The scheduler, the scheduler tables and an admin user, mocked for one test.
	 */
	private static final class Mocks implements AutoCloseable {

		private final MockedStatic<Utility> utility = mockStatic(Utility.class);
		private final MockedStatic<SecurityAdminUtils> security = mockStatic(SecurityAdminUtils.class);
		private final MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
		private final MockedStatic<SchedulerDatabaseUtility> recipes = mockStatic(SchedulerDatabaseUtility.class);
		private final MockedStatic<UserAuditTrailUtils> audit = mockStatic(UserAuditTrailUtils.class);
		private final Scheduler scheduler = mock(Scheduler.class);
		private final User user = mock(User.class);

		private Mocks() {
			SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			when(factory.getScheduler()).thenReturn(scheduler);
			security.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(true);
		}

		/**
		 * Removes the job "job" in the group "project" and gives what the reactor
		 * returns.
		 */
		private Object remove() {
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(user);
			NounStore store = new NounStore("all");
			store.makeGenRowStruct(ReactorKeysEnum.JOB_ID.getKey()).addLiteral(JOB.getName());
			store.makeGenRowStruct(ReactorKeysEnum.JOB_GROUP.getKey()).addLiteral(JOB.getGroup());
			RemoveJobFromDBReactor reactor = new RemoveJobFromDBReactor();
			reactor.setInsight(insight);
			reactor.setNounStore(store);
			return reactor.execute().getValue();
		}

		@Override
		public void close() {
			audit.close();
			recipes.close();
			factories.close();
			security.close();
			utility.close();
		}
	}
}
