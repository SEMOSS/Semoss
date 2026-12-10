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

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;

import org.junit.jupiter.api.Test;

class SchedulerRunTimelineUnitTests {

	private static final ZoneId NEW_YORK = ZoneId.of("America/New_York");

	@Test
	void slotsAreHoursUpToTwoDaysThenDaysThenMonths() {
		assertEquals(ChronoUnit.HOURS, SchedulerRunTimeline.slotUnitFor(Duration.ofHours(24)));
		assertEquals(ChronoUnit.HOURS, SchedulerRunTimeline.slotUnitFor(Duration.ofHours(48)));
		assertEquals(ChronoUnit.DAYS, SchedulerRunTimeline.slotUnitFor(Duration.ofHours(49)));
		assertEquals(ChronoUnit.DAYS, SchedulerRunTimeline.slotUnitFor(Duration.ofDays(30)));
		assertEquals(ChronoUnit.MONTHS, SchedulerRunTimeline.slotUnitFor(Duration.ofDays(187)));
	}

	@Test
	void hourlySlotsKeepBothOfTheHoursAClockChangeRepeats() {
		// New York's clocks go back from 02:00 EDT to 01:00 EST on November 1, 2026,
		// so 01:00 comes twice: at 05:00 and at 06:00 UTC
		SchedulerRunTimeline timeline = new SchedulerRunTimeline(Instant.parse("2026-11-01T04:00:00Z"),
				Instant.parse("2026-11-01T08:00:00Z"), NEW_YORK);
		timeline.add(Instant.parse("2026-11-01T05:30:00Z"), JobRunResult.SUCCESS, 0);
		timeline.add(Instant.parse("2026-11-01T06:30:00Z"), JobRunResult.FAILED, 0);

		assertEquals(ChronoUnit.HOURS, timeline.getSlotUnit());
		assertEquals(
				List.of(new SchedulerRunTimeline.Slot(Instant.parse("2026-11-01T04:00:00Z"), 0, 0, 0, 0),
						new SchedulerRunTimeline.Slot(Instant.parse("2026-11-01T05:00:00Z"), 1, 0, 0, 0),
						new SchedulerRunTimeline.Slot(Instant.parse("2026-11-01T06:00:00Z"), 0, 1, 0, 0),
						new SchedulerRunTimeline.Slot(Instant.parse("2026-11-01T07:00:00Z"), 0, 0, 0, 0),
						new SchedulerRunTimeline.Slot(Instant.parse("2026-11-01T08:00:00Z"), 0, 0, 0, 0)),
				timeline.getSlots());
	}

	@Test
	void dailySlotsStartAtMidnightOnBothSidesOfAClockChange() {
		// New York's clocks go forward on March 8, 2026, so its midnights move from
		// 05:00 to 04:00 UTC
		SchedulerRunTimeline timeline = new SchedulerRunTimeline(Instant.parse("2026-03-06T12:00:00Z"),
				Instant.parse("2026-03-10T12:00:00Z"), NEW_YORK);

		assertEquals(ChronoUnit.DAYS, timeline.getSlotUnit());
		assertEquals(
				List.of(Instant.parse("2026-03-06T05:00:00Z"), Instant.parse("2026-03-07T05:00:00Z"),
						Instant.parse("2026-03-08T05:00:00Z"), Instant.parse("2026-03-09T04:00:00Z"),
						Instant.parse("2026-03-10T04:00:00Z")),
				timeline.getSlots().stream().map(slot -> slot.start()).toList());
	}

	@Test
	void rowsCountOnlyInsideTheWindowAndDroppedTimesCountAtLeastOnce() {
		SchedulerRunTimeline timeline = new SchedulerRunTimeline(Instant.parse("2026-01-01T10:30:00Z"),
				Instant.parse("2026-01-01T11:30:00Z"), ZoneOffset.UTC);
		// before the window, though inside its first slot
		timeline.add(Instant.parse("2026-01-01T10:00:00Z"), JobRunResult.SUCCESS, 0);
		// after the window
		timeline.add(Instant.parse("2026-01-01T11:45:00Z"), JobRunResult.SUCCESS, 0);
		// no time or no result
		timeline.add(null, JobRunResult.SUCCESS, 0);
		timeline.add(Instant.parse("2026-01-01T10:45:00Z"), null, 0);
		// an older row of dropped times that kept no count
		timeline.add(Instant.parse("2026-01-01T10:45:00Z"), JobRunResult.SKIPPED, 0);
		timeline.add(Instant.parse("2026-01-01T11:15:00Z"), JobRunResult.ENDPOINT_ERROR, 0);

		assertEquals(
				List.of(new SchedulerRunTimeline.Slot(Instant.parse("2026-01-01T10:00:00Z"), 0, 0, 0, 1),
						new SchedulerRunTimeline.Slot(Instant.parse("2026-01-01T11:00:00Z"), 0, 0, 1, 0)),
				timeline.getSlots());
	}

	@Test
	void aWindowLongerThanTenYearsKeepsItsLatestTenYearsOfMonths() {
		SchedulerRunTimeline timeline = new SchedulerRunTimeline(Instant.EPOCH, Instant.parse("2026-01-01T00:00:00Z"),
				ZoneOffset.UTC);
		timeline.add(Instant.parse("2000-06-01T00:00:00Z"), JobRunResult.SUCCESS, 0);

		List<SchedulerRunTimeline.Slot> slots = timeline.getSlots();
		assertEquals(ChronoUnit.MONTHS, timeline.getSlotUnit());
		// 3660 days before 2026-01-01 is 2015-12-25, in December 2015
		assertEquals(122, slots.size());
		assertEquals(Instant.parse("2015-12-01T00:00:00Z"), slots.get(0).start());
		assertEquals(Instant.parse("2026-01-01T00:00:00Z"), slots.get(slots.size() - 1).start());
		assertEquals(0, slots.stream().mapToLong(slot -> slot.succeeded()).sum());
	}
}
