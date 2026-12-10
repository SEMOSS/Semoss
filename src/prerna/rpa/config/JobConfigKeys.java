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
package prerna.rpa.config;

public final class JobConfigKeys {

	/**
	 * The job's id, the name of its Quartz job key. The job keeps it in its data,
	 * and a run sends it to the scheduler endpoint, which runs the pixel only when
	 * it matches the job the run's {@link #EXEC_ID} was saved for.
	 */
	public static final String JOB_ID = "-jobId";
	/** The job's name, as the job keeps it in its data. */
	public static final String JOB_NAME = "-jobName";
	/**
	 * The job's group: the id of the project it runs for, or the default group of a
	 * job that runs for no project. The job keeps it in its data, and a run sends
	 * it to the scheduler endpoint beside {@link #JOB_ID}.
	 */
	public static final String JOB_GROUP = "-jobGroup";
	/**
	 * The kind of job, as the job keeps it in its data: "RunPixelJob" for a job
	 * that runs a pixel.
	 */
	public static final String JOB_CLASS_NAME = "-jobClass";
	/**
	 * The Quartz cron expression the job runs on, as the job keeps it in its data.
	 */
	public static final String JOB_CRON_EXPRESSION = "-jobCronExpression";
	/**
	 * The id of the time zone the job's cron expression is read in, such as
	 * America/New_York, as the job keeps it in its data.
	 */
	public static final String JOB_CRON_TIMEZONE = "-jobCronTimeZone";
	/**
	 * Whether the job also runs each time the platform starts, as the job keeps it
	 * in its data.
	 */
	public static final String TRIGGER_ON_LOAD = "-jobTriggerOnLoad";
	/**
	 * The wait limit of a job that waits for its last run, in minutes, when it has
	 * one; see {@link prerna.reactor.scheduler.JobRunWaitLimit}.
	 */
	public static final String MAX_WAIT_MINUTES = "-jobMaxWaitMinutes";
	/**
	 * On a job's cron trigger, when its schedule was last resumed after a pause, in
	 * epoch milliseconds: a run time before it passed while the schedule was
	 * paused.
	 */
	public static final String SCHEDULE_PAUSED_UNTIL = "-jobSchedulePausedUntil";
	/** On a one-time run's trigger, what started the run when a request did not. */
	public static final String RUN_TRIGGER = "-jobRunTrigger";
	/** On a one-time run's trigger, the id of the user who asked for the run. */
	public static final String RUN_REQUESTED_BY = "-jobRunRequestedBy";
	/** On a one-time run's trigger, the login type of the user who asked for it. */
	public static final String RUN_REQUESTED_BY_TYPE = "-jobRunRequestedByType";
	/** A job data key that no scheduler code reads or writes. */
	public static final String ACTIVE = "-active";
	/**
	 * The logins of the user the job runs as, each written as {@code PROVIDER:id}
	 * and joined by commas. The job keeps them in its data, and a run sends them to
	 * the scheduler endpoint, which signs that user in to run the pixel.
	 */
	public static final String USER_ACCESS = "-userAccess";
	/**
	 * The pixel a run executes: the job's recipe in the job's data, or, in a
	 * one-time run's trigger data, a pixel that run executes in place of the
	 * recipe. A run sends the pixel to the scheduler endpoint under this name too,
	 * with the {@link #PIXEL_PARAMETERS} pixel put before it.
	 */
	public static final String PIXEL = "pixel";
	/**
	 * Pixel the job runs before its recipe on each run, as the job keeps it in its
	 * data.
	 */
	public static final String PIXEL_PARAMETERS = "pixelParameters";

	// execution side
	/**
	 * The id of one run. The run saves it in SMSS_EXECUTION with its job and sends
	 * it to the scheduler endpoint, which runs the pixel only for a saved id, so
	 * only the scheduler can start a run there.
	 */
	public static final String EXEC_ID = "-execId";

	private JobConfigKeys() {

	}

}
