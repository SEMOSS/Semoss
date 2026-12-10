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

import java.text.ParseException;
import java.util.Date;
import java.util.function.LongPredicate;

import org.quartz.CronExpression;
import org.quartz.CronTrigger;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobKey;
import org.quartz.Trigger;

import prerna.rpa.config.JobConfigKeys;
import prerna.util.ValueUtils;

/**
 * The wait limit of a job whose overlap setting is {@link JobOverlap#WAIT}: the
 * most minutes a run the job's schedule fires waits past its time for the last
 * run to end. Quartz holds a waiting job's run until the run before it ends,
 * and the run times that pass meanwhile start as one run. With a limit, that
 * run is skipped when the newest of those times passed more than the limit
 * before it starts; when the newest is within the limit, the run goes ahead for
 * it and the older times are skipped. The times a run skips are kept in the run
 * history as one {@link SkippedJobRun}. A run a user asks for and a run at the
 * platform's start always run.
 * <p>
 * A job keeps its limit in SMSS_JOB_RECIPES.MAX_WAIT_MINUTES and in its Quartz
 * job data as {@link JobConfigKeys#MAX_WAIT_MINUTES}, which the run reads.
 * </p>
 */
public final class JobRunWaitLimit {

	/** The longest limit, in minutes: one week. */
	public static final int MAX_MINUTES = 10_080;

	/** What the limit does, for the definitions of the reactors that save a job. */
	public static final String DESCRIPTION = """
			For a job whose overlap is WAIT, the most minutes a run its schedule fires waits past its time \
			for the last run to end, from 1 to %d, or 0 for no limit. A run that would start later is \
			skipped; when several run times pass while the job waits, the newest runs if it is within the \
			limit and the older ones are skipped. Skipped times are kept in the run history as SKIPPED. Runs \
			a user asks for and runs at the platform's start always run""".formatted(MAX_MINUTES);

	/** Why a limit is refused for a job that does not wait for its last run. */
	public static final String ONLY_WAITING_JOBS = "Only a job that waits for its last run can skip late runs";

	/** Why a limit a call sends is refused. */
	static final String INVALID_LIMIT = "maxWaitMinutes must be a whole number of minutes from 1 to " + MAX_MINUTES
			+ ", or 0 for no limit";

	private static final long MINUTE_MS = 60_000L;

	/**
	 * What a run does under its job's wait limit.
	 *
	 * @param runs    whether the run goes ahead and runs the job's pixel
	 * @param dueAt   when the run was due, in epoch milliseconds: for a run that
	 *                goes ahead after skipping older times, the newest time it
	 *                waited through
	 * @param skipped the run times skipped, or null when none are
	 */
	public record Decision(boolean runs, long dueAt, SkippedJobRun skipped) {
	}

	private JobRunWaitLimit() {

	}

	/**
	 * Reads the limit a call sends.
	 *
	 * @param value the limit in minutes, 0 for none, or blank when the call leaves
	 *              it out
	 * @return the limit, 0 for none, or null when the call leaves it out
	 * @throws IllegalArgumentException when the value is not a whole number from 0
	 *                                  to {@link #MAX_MINUTES}
	 */
	public static Integer parse(String value) {
		Integer minutes;
		try {
			minutes = ValueUtils.parseWholeNumber(value);
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(INVALID_LIMIT);
		}
		if (minutes != null && (minutes < 0 || minutes > MAX_MINUTES)) {
			throw new IllegalArgumentException(INVALID_LIMIT);
		}
		return minutes;
	}

	/**
	 * Gives the limit a job is saved with. A call that leaves the limit out keeps
	 * the job's limit while the job waits for its last run, and a job saved with
	 * another overlap setting has none.
	 *
	 * @param requested the limit the call sends, 0 for none, or null when the call
	 *                  leaves it out
	 * @param current   the job's limit now, or null when it has none or is new
	 * @param overlap   the overlap setting the job is saved with
	 * @return the limit in minutes, or null for none
	 * @throws IllegalArgumentException when the call sets a limit on a job that
	 *                                  does not wait for its last run
	 */
	public static Integer limitToSave(Integer requested, Integer current, JobOverlap overlap) {
		if (requested == null) {
			return overlap == JobOverlap.WAIT ? current : null;
		}
		if (requested == 0) {
			return null;
		}
		if (overlap != JobOverlap.WAIT) {
			throw new IllegalArgumentException(ONLY_WAITING_JOBS);
		}
		return requested;
	}

	/**
	 * Reads the limit a job's data keeps.
	 *
	 * @param data the job's data, or a run's data with its trigger's merged in
	 * @return the limit in minutes, or null when the job has none
	 */
	public static Integer read(JobDataMap data) {
		return data.get(JobConfigKeys.MAX_WAIT_MINUTES) instanceof Number minutes && minutes.intValue() > 0
				? minutes.intValue()
				: null;
	}

	/**
	 * Decides what a run does under its job's wait limit. Only a run the job's cron
	 * schedule fires, for a job with a limit, is held to it; any other run goes
	 * ahead, due when {@link JobRun#dueAt(Trigger, Date, Date, long)} says.
	 *
	 * @param context    the run as Quartz fired it
	 * @param start      when the run starts, in epoch milliseconds
	 * @param runGoingAt tells whether a run of the job was going at a moment, in
	 *                   epoch milliseconds
	 * @return what the run does
	 */
	public static Decision decide(JobExecutionContext context, long start, LongPredicate runGoingAt) {
		Trigger trigger = context.getTrigger();
		JobDataMap data = context.getMergedJobDataMap();
		long firstDue = JobRun.dueAt(trigger, context.getScheduledFireTime(), context.getPreviousFireTime(), start);
		Integer limit = read(data);
		if (limit == null || JobRunTrigger.of(trigger, data) != JobRunTrigger.SCHEDULE
				|| !(trigger instanceof CronTrigger cron)) {
			return new Decision(true, firstDue, null);
		}
		CronExpression schedule;
		try {
			schedule = new CronExpression(cron.getCronExpression());
		} catch (ParseException e) {
			return new Decision(true, firstDue, null);
		}
		schedule.setTimeZone(cron.getTimeZone());
		return decide(context.getJobDetail().getKey(), schedule, limit, firstDue, start, readPausedUntil(data),
				runGoingAt);
	}

	/**
	 * Decides what a run its schedule fires does under a wait limit. The run waited
	 * through the times on the schedule from the one it was first due at through
	 * its start; the newest of them decides whether it runs.
	 *
	 * @param job          the job
	 * @param schedule     the job's cron schedule, in its time zone
	 * @param limitMinutes the job's limit, in minutes
	 * @param firstDue     the first time the run was due, in epoch milliseconds
	 * @param start        when the run starts, in epoch milliseconds
	 * @param pausedUntil  when the job's schedule was last resumed after a pause,
	 *                     in epoch milliseconds, or null when it never was
	 * @param runGoingAt   tells whether a run of the job was going at a moment
	 * @return what the run does
	 */
	static Decision decide(JobKey job, CronExpression schedule, int limitMinutes, long firstDue, long start,
			Long pausedUntil, LongPredicate runGoingAt) {
		// the newest time on the schedule from the first one due through the start,
		// stepped to as SkippedJobRun counts the times
		Date startedAt = new Date(start);
		Date newest = new Date(firstDue);
		int times = 1;
		Date next = schedule.getNextValidTimeAfter(newest);
		while (next != null && !next.after(startedAt) && times < SkippedJobRun.MAX_COUNT) {
			newest = next;
			times++;
			next = schedule.getNextValidTimeAfter(next);
		}
		long newestDue = newest.getTime();

		if (start - newestDue > limitMinutes * MINUTE_MS) {
			return new Decision(false, firstDue, skipped(job, firstDue, start, times, pausedUntil, runGoingAt));
		}
		if (times > 1) {
			return new Decision(true, newestDue, skipped(job, firstDue, start, times - 1, pausedUntil, runGoingAt));
		}
		return new Decision(true, firstDue, null);
	}

	/**
	 * Gives why a run's times were skipped, as {@link SkippedJobRunListener} gives
	 * it: the times before the schedule was last resumed passed while it was
	 * paused; otherwise a run of the job was going when the first of them was due,
	 * or the scheduler was not there to start them.
	 *
	 * @param firstDue    the first time skipped, in epoch milliseconds
	 * @param pausedUntil when the job's schedule was last resumed after a pause, or
	 *                    null when it never was
	 * @param runGoingAt  tells whether a run of the job was going at a moment
	 * @return why the times were skipped
	 */
	static JobRunSkipReason reason(long firstDue, Long pausedUntil, LongPredicate runGoingAt) {
		if (pausedUntil != null && firstDue < pausedUntil) {
			return JobRunSkipReason.SCHEDULE_PAUSED;
		}
		return runGoingAt.test(firstDue) ? JobRunSkipReason.LAST_RUN_GOING : JobRunSkipReason.SCHEDULER_UNAVAILABLE;
	}

	/**
	 * Gives the times a run skips, as one row of the run history.
	 *
	 * @param job         the job
	 * @param firstDue    the first time skipped, in epoch milliseconds
	 * @param skippedAt   when the times were skipped, in epoch milliseconds
	 * @param count       how many times were skipped
	 * @param pausedUntil when the job's schedule was last resumed after a pause, or
	 *                    null when it never was
	 * @param runGoingAt  tells whether a run of the job was going at a moment
	 * @return the skipped times
	 */
	private static SkippedJobRun skipped(JobKey job, long firstDue, long skippedAt, int count, Long pausedUntil,
			LongPredicate runGoingAt) {
		return new SkippedJobRun(job.getName(), job.getGroup(), firstDue, skippedAt, count,
				reason(firstDue, pausedUntil, runGoingAt));
	}

	/**
	 * Reads when a job's schedule was last resumed after a pause, as
	 * {@link SkippedJobRunListener} marks its trigger.
	 *
	 * @param data the run's data, with its trigger's merged in
	 * @return the moment, in epoch milliseconds, or null when the trigger has no
	 *         mark
	 */
	private static Long readPausedUntil(JobDataMap data) {
		return data.get(JobConfigKeys.SCHEDULE_PAUSED_UNTIL) instanceof Number moment ? moment.longValue() : null;
	}
}
