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

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Counts the runs of a window of time slot by slot, for a chart of how the
 * scheduler's runs went over the window. A slot is an hour, a day or a month of
 * a time zone, picked by how long the window is, and starts on the hour, at
 * midnight or on the first of the month in that zone. Each slot counts the runs
 * that started in it by how they ended, and the run times schedules dropped in
 * it. The window rarely starts or ends on a slot's edge, so its first and last
 * slots count only the part of them inside the window. A window longer than
 * {@link #LONGEST_TIMELINE} is counted over its latest part of that length, so
 * the timeline keeps a bounded number of slots.
 */
public final class SchedulerRunTimeline {

	/** The longest window counted by the hour. */
	static final Duration LONGEST_HOURLY_WINDOW = Duration.ofDays(2);

	/** The longest window counted by the day; a longer one is counted by month. */
	static final Duration LONGEST_DAILY_WINDOW = Duration.ofDays(186);

	/** The longest part of a window the timeline counts, about ten years. */
	static final Duration LONGEST_TIMELINE = Duration.ofDays(3660);

	// where each result is counted in a slot's counts
	private static final int SUCCEEDED = 0;
	private static final int FAILURES = 1;
	private static final int ENDPOINT_ERRORS = 2;
	private static final int SKIPPED_RUNS = 3;

	private final Instant timelineStart;
	private final Instant windowEnd;
	private final ZoneId zone;
	private final ChronoUnit slotUnit;
	// the counts of each slot by when the slot starts
	private final TreeMap<Instant, long[]> counts = new TreeMap<>();

	/**
	 * The runs of one slot of the window.
	 *
	 * @param start          when the slot starts
	 * @param succeeded      the runs whose pixel ran with no failed step
	 * @param failures       the runs whose pixel had a failed step
	 * @param endpointErrors the runs the scheduler endpoint did not run
	 * @param skippedRuns    the run times schedules dropped
	 */
	public record Slot(Instant start, long succeeded, long failures, long endpointErrors, long skippedRuns) {
	}

	/**
	 * Makes the empty slots of a window: every slot from the one the window starts
	 * in through the one it ends in.
	 *
	 * @param windowStart when the window starts, inclusive
	 * @param windowEnd   when the window ends, inclusive
	 * @param zone        the time zone the slots start in
	 */
	public SchedulerRunTimeline(Instant windowStart, Instant windowEnd, ZoneId zone) {
		Instant earliestStart = windowEnd.minus(LONGEST_TIMELINE);
		this.timelineStart = windowStart.isBefore(earliestStart) ? earliestStart : windowStart;
		this.windowEnd = windowEnd;
		this.zone = zone;
		this.slotUnit = slotUnitFor(Duration.between(windowStart, windowEnd));
		ZonedDateTime slot = slotStart(timelineStart);
		while (!slot.toInstant().isAfter(windowEnd)) {
			counts.put(slot.toInstant(), new long[4]);
			slot = nextSlotStart(slot);
		}
	}

	/**
	 * Picks how long a window's slots are: hours for a window of up to two days,
	 * days for one of up to about six months, and months for a longer one, so a
	 * chart of the window has a readable number of bars.
	 *
	 * @param window how long the window is
	 * @return {@link ChronoUnit#HOURS}, {@link ChronoUnit#DAYS} or
	 *         {@link ChronoUnit#MONTHS}
	 */
	static ChronoUnit slotUnitFor(Duration window) {
		if (window.compareTo(LONGEST_HOURLY_WINDOW) <= 0) {
			return ChronoUnit.HOURS;
		}
		if (window.compareTo(LONGEST_DAILY_WINDOW) <= 0) {
			return ChronoUnit.DAYS;
		}
		return ChronoUnit.MONTHS;
	}

	/**
	 * Counts one audit-trail row in the slot it started in. A row of run times a
	 * schedule dropped counts those times, and a row that keeps no result or falls
	 * outside the slots is not counted.
	 *
	 * @param startedAt    the row's EXECUTION_START, or null when it has none
	 * @param result       how the run ended, or null when the row keeps no result
	 * @param skippedCount the run times the row says were dropped
	 */
	void add(Instant startedAt, JobRunResult result, int skippedCount) {
		if (startedAt == null || result == null || startedAt.isBefore(timelineStart) || startedAt.isAfter(windowEnd)) {
			return;
		}
		Map.Entry<Instant, long[]> slot = counts.floorEntry(startedAt);
		if (slot == null) {
			return;
		}
		long[] slotCounts = slot.getValue();
		switch (result) {
		case SUCCESS -> slotCounts[SUCCEEDED]++;
		case FAILED -> slotCounts[FAILURES]++;
		case ENDPOINT_ERROR -> slotCounts[ENDPOINT_ERRORS]++;
		case SKIPPED -> slotCounts[SKIPPED_RUNS] += Math.max(skippedCount, 1);
		}
	}

	/**
	 * Gives how long each slot is.
	 *
	 * @return {@link ChronoUnit#HOURS}, {@link ChronoUnit#DAYS} or
	 *         {@link ChronoUnit#MONTHS}
	 */
	public ChronoUnit getSlotUnit() {
		return slotUnit;
	}

	/**
	 * Gives the slots counted so far, first to last, including those with no runs.
	 *
	 * @return the slots
	 */
	public List<Slot> getSlots() {
		List<Slot> slots = new ArrayList<>(counts.size());
		for (Map.Entry<Instant, long[]> slot : counts.entrySet()) {
			long[] slotCounts = slot.getValue();
			slots.add(new Slot(slot.getKey(), slotCounts[SUCCEEDED], slotCounts[FAILURES], slotCounts[ENDPOINT_ERRORS],
					slotCounts[SKIPPED_RUNS]));
		}
		return slots;
	}

	/**
	 * Gives the start of the slot a moment falls in.
	 *
	 * @param moment the moment
	 * @return the slot's start, in the timeline's time zone
	 */
	private ZonedDateTime slotStart(Instant moment) {
		ZonedDateTime time = moment.atZone(zone);
		return switch (slotUnit) {
		case HOURS -> time.truncatedTo(ChronoUnit.HOURS);
		case DAYS -> time.toLocalDate().atStartOfDay(zone);
		default -> time.toLocalDate().withDayOfMonth(1).atStartOfDay(zone);
		};
	}

	/**
	 * Gives the start of the slot after a slot. Days and months are stepped on the
	 * calendar, so a slot that a clock change makes shorter or longer still ends at
	 * the next midnight.
	 *
	 * @param slotStart the slot's start
	 * @return the next slot's start
	 */
	private ZonedDateTime nextSlotStart(ZonedDateTime slotStart) {
		return switch (slotUnit) {
		case HOURS -> slotStart.plusHours(1);
		case DAYS -> slotStart.toLocalDate().plusDays(1).atStartOfDay(zone);
		default -> slotStart.toLocalDate().plusMonths(1).atStartOfDay(zone);
		};
	}
}
