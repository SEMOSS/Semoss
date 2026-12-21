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

import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

import org.quartz.CronScheduleBuilder;
import org.quartz.CronTrigger;
import org.quartz.Job;
import org.quartz.JobDetail;
import org.quartz.Trigger;

import prerna.rpa.quartz.jobs.insight.NonConcurrentRunPixelJobFromDB;
import prerna.rpa.quartz.jobs.insight.RunPixelJobFromDB;
import prerna.util.ValueUtils;

/**
 * What a scheduled job does when a run is due while an earlier run of it is
 * still going. Quartz holds the setting in two places: the job's class says
 * whether runs of the job can overlap, and the cron trigger's misfire
 * instruction says what happens to a run held more than the scheduler's misfire
 * threshold, one minute, past its time.
 */
public enum JobOverlap {

	/** Starts the run beside the one still going. */
	ALLOW,

	/**
	 * Holds the run until the one still going ends, then runs it once. A job with a
	 * wait limit skips a run its schedule fires that would start later than the
	 * limit allows; see {@link JobRunWaitLimit}.
	 */
	WAIT,

	/**
	 * Holds the run until the one still going ends, and drops it when it would
	 * start more than a minute late. {@link SkippedJobRunListener} keeps the run
	 * times it drops in the history.
	 */
	SKIP;

	/** The setting a new job takes when none is given. */
	public static final JobOverlap DEFAULT = WAIT;

	/**
	 * What each setting does, for the definitions of the reactors that save a job.
	 */
	public static final String DESCRIPTION = """
			What the job does when a run is due while an earlier run of it is still going: ALLOW starts it \
			beside that run, WAIT runs it once that run ends (maxWaitMinutes can limit how long it waits), \
			SKIP drops it when it would start more than a minute late""";

	/**
	 * Gives the Quartz job class that runs a job with this setting.
	 *
	 * @return {@link RunPixelJobFromDB} for {@link #ALLOW}, otherwise
	 *         {@link NonConcurrentRunPixelJobFromDB}, which Quartz runs one at a
	 *         time
	 */
	public Class<? extends Job> jobClass() {
		return this == ALLOW ? RunPixelJobFromDB.class : NonConcurrentRunPixelJobFromDB.class;
	}

	/**
	 * Sets what a cron schedule does with a run held past the misfire threshold:
	 * {@link #SKIP} drops it, and the other settings run it once as soon as they
	 * can.
	 *
	 * @param schedule the job's cron schedule
	 * @return the schedule
	 */
	public CronScheduleBuilder applyTo(CronScheduleBuilder schedule) {
		return this == SKIP ? schedule.withMisfireHandlingInstructionDoNothing() : schedule;
	}

	/**
	 * Reads the setting from what Quartz stores for a job.
	 *
	 * @param nonConcurrent      whether Quartz runs the job one at a time, as
	 *                           QRTZ_JOB_DETAILS.IS_NONCONCURRENT holds it
	 * @param misfireInstruction the cron trigger's misfire instruction, as
	 *                           QRTZ_TRIGGERS.MISFIRE_INSTR holds it
	 * @return the setting
	 */
	public static JobOverlap of(boolean nonConcurrent, int misfireInstruction) {
		if (!nonConcurrent) {
			return ALLOW;
		}
		return misfireInstruction == CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING ? SKIP : WAIT;
	}

	/**
	 * Reads the setting of a saved job.
	 *
	 * @param job     the job
	 * @param trigger the job's cron trigger, or null when it has none
	 * @return the setting
	 */
	public static JobOverlap of(JobDetail job, Trigger trigger) {
		int misfireInstruction = trigger == null ? Trigger.MISFIRE_INSTRUCTION_SMART_POLICY
				: trigger.getMisfireInstruction();
		return of(job.isConcurrentExecutionDisallowed(), misfireInstruction);
	}

	/**
	 * Reads the setting a caller sent, in any letter case.
	 *
	 * @param value the setting's name, or blank for none
	 * @return the setting, or null when the value is blank
	 * @throws IllegalArgumentException when the value names no setting
	 */
	public static JobOverlap parse(String value) {
		String name = ValueUtils.trimToNull(value);
		if (name == null) {
			return null;
		}
		try {
			return valueOf(name.toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException("Overlap must be one of "
					+ Arrays.stream(values()).map(overlap -> overlap.name()).collect(Collectors.joining(", ")));
		}
	}
}
