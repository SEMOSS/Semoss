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

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.reactor.scheduler.SchedulerDatabaseUtility.ScheduledJobCounts;
import prerna.reactor.scheduler.SchedulerDatabaseUtility.SchedulerAuditStats;
import prerna.reactor.scheduler.SchedulerRunTimeline;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Gives a snapshot of scheduler health for the scheduler page: the runs of a
 * window and how they ended, the jobs active and paused now, and the schedules
 * late or next to fire. The Collaboration routines' jobs and runs are left out.
 */
public class AdminSchedulerStatsReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminSchedulerStatsReactor.class);

	public static final String WINDOW = "window";
	private static final String DEFAULT_WINDOW = "24h";

	// the time zone the timeline's slots start in
	private static final String TIME_ZONE = "timeZone";

	public AdminSchedulerStatsReactor() {
		this.keysToGet = new String[] { WINDOW, TIME_ZONE };
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}
		organizeKeys();

		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException("User must be an admin to view scheduler stats");
		}

		Duration window = parseWindow(this.keyValue.get(WINDOW));
		ZoneId zone = parseTimeZone(this.keyValue.get(TIME_ZONE));
		Instant now = Instant.now();
		Instant windowStart = now.minus(window);

		SchedulerAuditStats audit = SchedulerDatabaseUtility.computeSchedulerAuditStats(windowStart, now, zone);
		long overdueJobs = SchedulerDatabaseUtility.getOverdueTriggerCount(now.toEpochMilli());
		Long nextRunMillis = SchedulerDatabaseUtility.getNextScheduledRunTime(now.toEpochMilli());
		// the active and paused jobs as the job summary counts them
		ScheduledJobCounts jobCounts;
		try {
			jobCounts = SchedulerDatabaseUtility.retrieveJobCounts();
		} catch (Exception e) {
			classLogger.error("Failed to count the scheduled jobs: {}", e.getMessage(), e);
			throw new IllegalArgumentException("The scheduled jobs could not be counted", e);
		}

		// a run succeeded when its pixel ran with no failed step; no runs in the window
		// counts as full success, and the rate keeps three decimal places
		long succeeded = audit.totalRuns() - audit.failures() - audit.endpointErrors();
		double successRate = audit.totalRuns() == 0 ? 1.0 : succeeded / (double) audit.totalRuns();
		successRate = Math.round(successRate * 1000.0) / 1000.0;

		Map<String, Object> stats = new LinkedHashMap<>();
		stats.put("totalRuns", audit.totalRuns());
		stats.put("failures", audit.failures());
		stats.put("endpointErrors", audit.endpointErrors());
		stats.put("skippedRuns", audit.skippedRuns());
		stats.put("successRate", successRate);
		stats.put("avgDurationMs", audit.avgDurationMs());
		stats.put("p95DurationMs", audit.p95DurationMs());
		stats.put("activeJobs", jobCounts.active());
		stats.put("pausedJobs", jobCounts.paused());
		stats.put("overdueJobs", overdueJobs);
		stats.put("nextRunAt", nextRunMillis == null ? null
				: DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochMilli(nextRunMillis)));

		if (audit.worstConsecutiveFailures() > 0 && audit.worstJobId() != null) {
			Map<String, Object> worst = new LinkedHashMap<>();
			worst.put("jobId", audit.worstJobId());
			worst.put("name", audit.worstJobName());
			worst.put("consecutiveFailures", audit.worstConsecutiveFailures());
			stats.put("worstJob", worst);
		} else {
			stats.put("worstJob", null);
		}

		List<Map<String, Object>> timeline = new ArrayList<>();
		for (SchedulerRunTimeline.Slot slot : audit.timeline()) {
			Map<String, Object> slotStats = new LinkedHashMap<>();
			slotStats.put("start", DateTimeFormatter.ISO_INSTANT.format(slot.start()));
			slotStats.put("succeeded", slot.succeeded());
			slotStats.put("failures", slot.failures());
			slotStats.put("endpointErrors", slot.endpointErrors());
			slotStats.put("skippedRuns", slot.skippedRuns());
			timeline.add(slotStats);
		}
		stats.put("timelineSlotUnit", audit.timelineSlotUnit().name());
		stats.put("timeline", timeline);

		return new NounMetadata(stats, PixelDataType.MAP);
	}

	/**
	 * Reads the time zone the timeline's slots start in.
	 *
	 * @param raw the time zone's id, such as America/New_York, or null
	 * @return the zone; the time zone schedules use when none is given
	 * @throws IllegalArgumentException when the id names no time zone
	 */
	static ZoneId parseTimeZone(String raw) {
		String timeZone = ValueUtils.trimToNull(raw);
		if (timeZone == null) {
			timeZone = Utility.getApplicationTimeZoneId();
		}
		try {
			return ZoneId.of(timeZone);
		} catch (DateTimeException e) {
			throw new IllegalArgumentException("Unknown time zone '" + timeZone + "'");
		}
	}

	/**
	 * Reads a window of time written as a positive whole number and a unit: s
	 * (seconds), m (minutes), h (hours) or d (days), such as 24h.
	 *
	 * @param raw the window, or null
	 * @return the window; 24 hours when none is given
	 * @throws IllegalArgumentException when the window is not a positive number
	 *                                  with one of the units
	 */
	static Duration parseWindow(String raw) {
		String text = ValueUtils.trimToNull(raw);
		String window = text == null ? DEFAULT_WINDOW : text.toLowerCase(Locale.ROOT);
		int len = window.length();
		if (len < 2) {
			throw new IllegalArgumentException(
					"Invalid window '" + raw + "', expected <number><unit> with unit in s/m/h/d (e.g. 24h)");
		}
		char unit = window.charAt(len - 1);
		long value;
		try {
			value = Long.parseLong(window.substring(0, len - 1));
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(
					"Invalid window '" + raw + "', expected <number><unit> with unit in s/m/h/d (e.g. 24h)");
		}
		if (value <= 0) {
			throw new IllegalArgumentException("Window must be positive: " + raw);
		}
		switch (unit) {
		case 's':
			return Duration.ofSeconds(value);
		case 'm':
			return Duration.ofMinutes(value);
		case 'h':
			return Duration.ofHours(value);
		case 'd':
			return Duration.ofDays(value);
		default:
			throw new IllegalArgumentException(
					"Unknown window unit '" + unit + "' in '" + raw + "', expected one of s/m/h/d");
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Returns a snapshot of scheduler health: the runs that started (totalRuns), \
				those with a failed step (failures), those the scheduler endpoint failed (endpointErrors), \
				the run times schedules dropped (skippedRuns), success rate, average and p95 duration \
				over the given window, plus the jobs whose schedule runs (activeJobs) and is paused \
				(pausedJobs), counted as the job summary counts them, the schedules late to fire \
				(overdueJobs), when a schedule next fires (nextRunAt), and the job with the longest \
				current run of consecutive failed runs within the window (worstJob, named by the job, \
				or by the name its runs keep when the job is deleted). The Collaboration routines' \
				jobs and runs are left out. The window's runs are also given slot by slot (timeline): \
				hours for a window of up to two days, days for one of up to about six months, and \
				months beyond (timelineSlotUnit). Each slot gives its start and the runs that started \
				in it by how they ended (succeeded, failures, endpointErrors) and the run times \
				schedules dropped in it (skippedRuns).""").key(WINDOW, """
				Time window applied to execution-derived stats (totalRuns, failures, endpointErrors, \
				skippedRuns, successRate, durations, worstJob). Format: <number><unit> with unit in \
				s (seconds), m (minutes), h (hours), or d (days). Defaults to '24h'. \
				The job and schedule stats (activeJobs, pausedJobs, overdueJobs, nextRunAt) reflect \
				the current state and are not window-filtered.""").key(TIME_ZONE, """
				The time zone the timeline's slots start in, such as America/New_York, so each slot \
				starts on the hour, at midnight or on the first of the month there. Defaults to the \
				time zone schedules use.""");
	}
}
