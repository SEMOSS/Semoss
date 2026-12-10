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
package prerna.auth.utils.reactors.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.scheduler.JobRunResult;
import prerna.reactor.scheduler.ScheduledJobFilter;
import prerna.reactor.scheduler.ScheduledJobOrder;
import prerna.reactor.scheduler.ScheduledJobStatus;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.reactor.scheduler.SchedulerDatabaseUtility.ScheduledJobCounts;
import prerna.reactor.scheduler.SchedulerDatabaseUtility.SchedulerAuditStats;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.Utility;

/**
 * The scheduler page's admin reactors read what a call asks for, refuse what
 * they cannot read before they read anything, and give the counts the page
 * shows.
 */
class AdminSchedulerReactorsUnitTests {

	@Test
	void theHistoryRefusesAStatusResultPageOrWindowItCannotRead() {
		try (var mocks = new Mocks()) {
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "jobStatus", "SLEEPING",
					"Unknown job status 'SLEEPING'");
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "result", "LOST", "Unknown run result 'LOST'");
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "limit", "0", "The limit must be from 1 to 500");
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "limit", "501", "The limit must be from 1 to 500");
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "offset", "-1", "The offset cannot be negative");
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "window", "0h", "Window must be positive: 0h");
			assertRefused(mocks, new AdminSchedulerHistoryReactor(), "window", "5y",
					"Unknown window unit 'y' in '5y', expected one of s/m/h/d");
			mocks.scheduler.verify(
					() -> SchedulerDatabaseUtility.retrieveRunPage(any(), any(), any(), anyLong(), anyLong()), never());
		}
	}

	@Test
	void theHistoryReadsTheRowsThatStartedInTheWindow() {
		try (var mocks = new Mocks()) {
			Instant before = Instant.now();
			mocks.run(new AdminSchedulerHistoryReactor(), Map.of("window", " 2H ", "jobStatus", "PAUSED"));
			Instant after = Instant.now();
			ArgumentCaptor<ScheduledJobFilter> filter = ArgumentCaptor.forClass(ScheduledJobFilter.class);
			ArgumentCaptor<Instant> since = ArgumentCaptor.forClass(Instant.class);
			mocks.scheduler.verify(() -> SchedulerDatabaseUtility.retrieveRunPage(filter.capture(), isNull(),
					since.capture(), eq(51L), eq(0L)));
			assertEquals(ScheduledJobStatus.PAUSED, filter.getValue().status());
			assertTrue(!since.getValue().isBefore(before.minus(Duration.ofHours(2))));
			assertTrue(!since.getValue().isAfter(after.minus(Duration.ofHours(2))));
		}
	}

	@Test
	void theHistoryReadsEveryRowWithNoWindowAndTellsWhetherRowsFollowThePage() {
		try (var mocks = new Mocks()) {
			List<Map<String, Object>> rows = List.of(Map.of("jobId", "a"), Map.of("jobId", "b"), Map.of("jobId", "c"));
			mocks.scheduler
					.when(() -> SchedulerDatabaseUtility.retrieveRunPage(any(), any(), any(), anyLong(), anyLong()))
					.thenReturn(rows);
			Map<?, ?> page = (Map<?, ?>) mocks.run(new AdminSchedulerHistoryReactor(),
					Map.of("limit", "2", "offset", "4", "result", "SKIPPED"));
			mocks.scheduler.verify(() -> SchedulerDatabaseUtility.retrieveRunPage(any(), eq(JobRunResult.SKIPPED),
					isNull(), eq(3L), eq(4L)));
			assertEquals(rows.subList(0, 2), page.get("runs"));
			assertEquals(true, page.get("hasMore"));
		}
	}

	@Test
	void theHistoryDescribesItsWindowAndItsDeletedJobs() {
		ReactorDefinition definition = new AdminSchedulerHistoryReactor().getReactorDefinition();
		assertTrue(definition.getProblems().isEmpty(), definition.getProblems().toString());
		assertTrue(definition.getDescription().startsWith("Admin Only: "));
		assertTrue(definition.getDescription().contains("jobDeleted"));
		assertNotNull(definition.getKey("window"));
	}

	@Test
	void theJobListRefusesAStatusOrderOrPageItCannotRead() {
		try (var mocks = new Mocks()) {
			// a job's last run is never run times a schedule dropped
			assertRefused(mocks, new AdminListScheduledJobsReactor(), "status", "SKIPPED",
					"Unknown job status 'SKIPPED'");
			assertRefused(mocks, new AdminListScheduledJobsReactor(), "status", "SLEEPING",
					"Unknown job status 'SLEEPING'");
			assertRefused(mocks, new AdminListScheduledJobsReactor(), "orderBy", "SIZE", "Unknown job order 'SIZE'");
			assertRefused(mocks, new AdminListScheduledJobsReactor(), "limit", "0", "The limit must be from 1 to 500");
			assertRefused(mocks, new AdminListScheduledJobsReactor(), "limit", "501",
					"The limit must be from 1 to 500");
			assertRefused(mocks, new AdminListScheduledJobsReactor(), "offset", "-3", "The offset cannot be negative");
			mocks.scheduler.verify(() -> SchedulerDatabaseUtility.retrieveJobPage(any(), any(), anyLong(), anyLong()),
					never());
		}
	}

	@Test
	void theJobListReadsAStateOrALastRunResultAsItsStatus() {
		try (var mocks = new Mocks()) {
			mocks.run(new AdminListScheduledJobsReactor(),
					Map.of("status", "FAILED", "orderBy", "NEXT_RUN", ReactorKeysEnum.SORT.getKey(), "desc"));
			ArgumentCaptor<ScheduledJobFilter> filter = ArgumentCaptor.forClass(ScheduledJobFilter.class);
			ArgumentCaptor<ScheduledJobOrder> order = ArgumentCaptor.forClass(ScheduledJobOrder.class);
			mocks.scheduler.verify(
					() -> SchedulerDatabaseUtility.retrieveJobPage(filter.capture(), order.capture(), eq(50L), eq(0L)));
			assertNull(filter.getValue().status());
			assertEquals(JobRunResult.FAILED, filter.getValue().lastRunResult());
			assertEquals(new ScheduledJobOrder(ScheduledJobOrder.Sort.NEXT_RUN, true), order.getValue());

			mocks.run(new AdminListScheduledJobsReactor(), Map.of("status", "RUNNING"));
			mocks.scheduler.verify(
					() -> SchedulerDatabaseUtility.retrieveJobPage(filter.capture(), any(), anyLong(), anyLong()),
					org.mockito.Mockito.times(2));
			assertEquals(ScheduledJobStatus.RUNNING, filter.getValue().status());
			assertNull(filter.getValue().lastRunResult());
		}
	}

	@Test
	void theSummaryTakesNoKeys() {
		ReactorDefinition definition = new AdminScheduledJobSummaryReactor().getReactorDefinition();
		assertTrue(definition.isNoKeys());
		assertTrue(definition.getProblems().isEmpty(), definition.getProblems().toString());
	}

	@Test
	void theStatsCountTheActiveAndPausedJobsAsTheSummaryDoes() {
		try (var mocks = new Mocks()) {
			mocks.scheduler.when(SchedulerDatabaseUtility::retrieveJobCounts)
					.thenReturn(new ScheduledJobCounts(9, 4, 2, 3, 1));
			Map<?, ?> stats = (Map<?, ?>) mocks.run(new AdminSchedulerStatsReactor(), Map.of("timeZone", "UTC"));
			assertEquals(4L, stats.get("activeJobs"));
			assertEquals(2L, stats.get("pausedJobs"));

			mocks.scheduler.when(SchedulerDatabaseUtility::retrieveJobCounts)
					.thenThrow(new java.sql.SQLException("down"));
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> mocks.run(new AdminSchedulerStatsReactor(), Map.of("timeZone", "UTC")));
			assertEquals("The scheduled jobs could not be counted", refused.getMessage());
		}
	}

	@Test
	void theStatsReadTheTimeZoneTheSchedulesUseWhenNoneIsGiven() {
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::getApplicationTimeZoneId).thenReturn("America/Chicago");
			assertEquals(ZoneId.of("America/Chicago"), AdminSchedulerStatsReactor.parseTimeZone(null));
			assertEquals(ZoneId.of("America/Chicago"), AdminSchedulerStatsReactor.parseTimeZone("   "));
			assertEquals(ZoneId.of("Europe/Paris"), AdminSchedulerStatsReactor.parseTimeZone(" Europe/Paris "));
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> AdminSchedulerStatsReactor.parseTimeZone("Nowhere/City"));
			assertEquals("Unknown time zone 'Nowhere/City'", refused.getMessage());
		}
	}

	@Test
	void aWindowIsAWholeNumberAndAUnit() {
		assertEquals(Duration.ofHours(24), AdminSchedulerStatsReactor.parseWindow(null));
		assertEquals(Duration.ofHours(24), AdminSchedulerStatsReactor.parseWindow(" "));
		assertEquals(Duration.ofSeconds(90), AdminSchedulerStatsReactor.parseWindow("90S"));
		assertEquals(Duration.ofMinutes(15), AdminSchedulerStatsReactor.parseWindow("15m"));
		assertEquals(Duration.ofHours(3), AdminSchedulerStatsReactor.parseWindow(" 3h "));
		assertEquals(Duration.ofDays(2), AdminSchedulerStatsReactor.parseWindow("2d"));
		for (String window : List.of("h", "x5h", "1.5h", "0d", "-2h", "10w")) {
			assertThrows(IllegalArgumentException.class, () -> AdminSchedulerStatsReactor.parseWindow(window), window);
		}
	}

	private static void assertRefused(Mocks mocks, AbstractReactor reactor, String key, String value, String message) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> mocks.run(reactor, Map.of(key, value)));
		assertEquals(message, refused.getMessage());
	}

	/**
	 * An admin, the scheduler tables and the scheduler switch, mocked for one test.
	 */
	private static final class Mocks implements AutoCloseable {

		private final MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		private final MockedStatic<SecurityAdminUtils> security = mockStatic(SecurityAdminUtils.class);
		private final MockedStatic<SchedulerDatabaseUtility> scheduler = mockStatic(SchedulerDatabaseUtility.class);
		private final User admin = mock(User.class);

		private Mocks() {
			utility.when(Utility::schedulerForceDisable).thenReturn(false);
			security.when(() -> SecurityAdminUtils.userIsAdmin(admin)).thenReturn(true);
			scheduler.when(() -> SchedulerDatabaseUtility.retrieveRunPage(any(), any(), any(), anyLong(), anyLong()))
					.thenReturn(List.of());
			scheduler.when(() -> SchedulerDatabaseUtility.retrieveJobPage(any(), any(), anyLong(), anyLong()))
					.thenReturn(List.of());
			scheduler.when(() -> SchedulerDatabaseUtility.computeSchedulerAuditStats(any(), any(), any()))
					.thenReturn(new SchedulerAuditStats(0, 0, 0, 0, 0, 0, null, null, 0, ChronoUnit.HOURS, List.of()));
		}

		/**
		 * Runs a reactor as the admin with the keys given, and gives what it returns.
		 */
		private Object run(AbstractReactor reactor, Map<String, String> keys) {
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(admin);
			NounStore store = new NounStore("all");
			new LinkedHashMap<>(keys).forEach((key, value) -> store.makeGenRowStruct(key).addLiteral(value));
			reactor.setInsight(insight);
			reactor.setNounStore(store);
			return reactor.execute().getValue();
		}

		@Override
		public void close() {
			scheduler.close();
			security.close();
			utility.close();
		}
	}
}
