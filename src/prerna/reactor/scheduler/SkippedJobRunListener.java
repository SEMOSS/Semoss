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
import java.util.TimeZone;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.quartz.CronExpression;
import org.quartz.CronTrigger;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.Trigger;
import org.quartz.TriggerKey;
import org.quartz.listeners.TriggerListenerSupport;

import prerna.rpa.config.JobConfigKeys;

/**
 * Records the run times a job's schedule drops. Quartz tells a trigger listener
 * when a trigger's time passed by more than the misfire threshold without the
 * trigger firing, before it applies the trigger's misfire instruction. A cron
 * trigger set to do nothing then drops every time that passed and goes on from
 * its next one, which is what a job whose overlap setting is
 * {@link JobOverlap#SKIP} does. The times are read from the trigger here and
 * kept as a {@link SkippedJobRun}, since no run starts to record them.
 *
 * <p>
 * A trigger that runs a time that passed once it can, rather than dropping it,
 * drops nothing here. When such a cron trigger resumes after a pause, it is
 * marked with the moment it resumes
 * ({@link JobConfigKeys#SCHEDULE_PAUSED_UNTIL} in its job data), which Quartz
 * stores with the trigger as it applies the trigger's misfire instruction. A
 * run that {@link JobRunWaitLimit} skips reads the mark: a time before it
 * passed while the schedule was paused.
 * </p>
 * <p>
 * Quartz calls {@link #triggerMisfired(Trigger)} while it holds its lock on the
 * triggers, so that call only reads and marks the trigger, and the counting and
 * saving run on a thread of the listener's own.
 * </p>
 */
public class SkippedJobRunListener extends TriggerListenerSupport {

	private static final Logger classLogger = LogManager.getLogger(SkippedJobRunListener.class);

	private static final String NAME = "skippedJobRuns";

	// set on a thread while it resumes a trigger; Quartz drops the times a pause
	// passed on that thread, as the trigger resumes
	private static final ThreadLocal<Boolean> RESUMING = new ThreadLocal<>();

	private final Executor recorder;

	/**
	 * The run times a trigger is about to drop, as read from the trigger.
	 *
	 * @param jobKey         the job the trigger fires
	 * @param cronExpression the trigger's cron expression
	 * @param timeZone       the time zone the expression is read in
	 * @param first          the first time dropped
	 * @param droppedAt      when the times are dropped
	 * @param paused         whether they passed while the trigger was paused
	 */
	record DroppedTimes(JobKey jobKey, String cronExpression, TimeZone timeZone, Date first, Date droppedAt,
			boolean paused) {
	}

	/**
	 * Makes a listener that counts and saves the dropped run times on one thread of
	 * its own, in the order they were dropped.
	 */
	public SkippedJobRunListener() {
		this(Executors.newSingleThreadExecutor(work -> {
			Thread thread = new Thread(work, "scheduler-skipped-runs");
			thread.setDaemon(true);
			return thread;
		}));
	}

	/**
	 * Makes a listener that counts and saves the dropped run times on the given
	 * executor.
	 *
	 * @param recorder runs the counting and saving
	 */
	SkippedJobRunListener(Executor recorder) {
		this.recorder = recorder;
	}

	@Override
	public String getName() {
		return NAME;
	}

	/**
	 * Resumes a paused trigger. The run times that passed while it was paused are
	 * dropped as it resumes, and are recorded as skipped because the schedule was
	 * paused.
	 *
	 * @param scheduler  the scheduler
	 * @param triggerKey the trigger to resume
	 * @throws SchedulerException when the trigger cannot be resumed
	 */
	public static void resumeTrigger(Scheduler scheduler, TriggerKey triggerKey) throws SchedulerException {
		RESUMING.set(Boolean.TRUE);
		try {
			scheduler.resumeTrigger(triggerKey);
		} finally {
			RESUMING.remove();
		}
	}

	@Override
	public void triggerMisfired(Trigger trigger) {
		// Quartz reports an exception that leaves a listener as a scheduler error, so
		// none leaves this one
		try {
			Date now = new Date();
			boolean resuming = RESUMING.get() != null;
			if (resuming) {
				markPausedUntil(trigger, now);
			}
			DroppedTimes dropped = readDroppedTimes(trigger, now, resuming);
			if (dropped != null) {
				recorder.execute(() -> record(dropped));
			}
		} catch (RuntimeException e) {
			classLogger.error("Failed to read the run times trigger {} dropped", trigger.getKey(), e);
		}
	}

	/**
	 * Marks a cron trigger that runs a time that passed once it can with the moment
	 * it resumes after a pause. Quartz stores the trigger, and the job data it
	 * holds, once its listeners are told, so the runs it fires read the mark in
	 * their merged job data. A trigger set to do nothing drops the times that
	 * passed, which {@link #record(DroppedTimes)} keeps, and is not marked.
	 *
	 * @param trigger   the trigger resuming
	 * @param resumedAt the moment it resumes
	 */
	static void markPausedUntil(Trigger trigger, Date resumedAt) {
		if (trigger instanceof CronTrigger cron
				&& cron.getMisfireInstruction() != CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING) {
			cron.getJobDataMap().put(JobConfigKeys.SCHEDULE_PAUSED_UNTIL, resumedAt.getTime());
		}
	}

	/**
	 * Reads the run times a trigger is about to drop.
	 *
	 * @param trigger the trigger whose time passed
	 * @param now     the moment the times are dropped
	 * @param paused  whether the times passed while the trigger was paused
	 * @return the times, or null when the trigger drops none: it is not a cron
	 *         trigger set to do nothing, or it has no time that passed
	 */
	static DroppedTimes readDroppedTimes(Trigger trigger, Date now, boolean paused) {
		if (!(trigger instanceof CronTrigger cron)
				|| cron.getMisfireInstruction() != CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING) {
			return null;
		}
		Date first = cron.getNextFireTime();
		if (first == null || first.after(now)) {
			return null;
		}
		return new DroppedTimes(cron.getJobKey(), cron.getCronExpression(), cron.getTimeZone(), first, now, paused);
	}

	/**
	 * Counts the run times a trigger dropped, works out why they were dropped, and
	 * saves them. Times that did not pass during a pause were dropped behind a run
	 * of the job when one was going at the first of them, and otherwise because the
	 * scheduler was not there to start them.
	 *
	 * @param dropped the times, as read from the trigger
	 * @return true when they were saved; false when they were not (error logged)
	 */
	static boolean record(DroppedTimes dropped) {
		String jobId = dropped.jobKey().getName();
		String jobGroup = dropped.jobKey().getGroup();
		try {
			CronExpression schedule = new CronExpression(dropped.cronExpression());
			schedule.setTimeZone(dropped.timeZone());
			int count = SkippedJobRun.count(schedule, dropped.first(), dropped.droppedAt());
			long dueAt = dropped.first().getTime();

			JobRunSkipReason reason = JobRunSkipReason.SCHEDULE_PAUSED;
			if (!dropped.paused()) {
				reason = SchedulerDatabaseUtility.jobRunWasGoingAt(jobId, jobGroup, dueAt)
						? JobRunSkipReason.LAST_RUN_GOING
						: JobRunSkipReason.SCHEDULER_UNAVAILABLE;
			}
			return SchedulerDatabaseUtility.insertSkippedJobRun(
					new SkippedJobRun(jobId, jobGroup, dueAt, dropped.droppedAt().getTime(), count, reason));
		} catch (ParseException | RuntimeException e) {
			classLogger.error("Failed to record the skipped runs of job '{}', jobGroup '{}'", jobId, jobGroup, e);
			return false;
		}
	}
}
