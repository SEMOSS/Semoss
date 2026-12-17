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

import java.util.Map;

import org.quartz.CronTrigger;
import org.quartz.JobDataMap;
import org.quartz.Trigger;

import prerna.rpa.config.JobConfigKeys;

/**
 * What started a run of a scheduled job. The job's cron trigger fires the runs
 * on its schedule. Every other run is fired once by a trigger made for it,
 * which carries {@link JobConfigKeys#RUN_TRIGGER} when the platform's start
 * made it.
 */
public enum JobRunTrigger {

	/** The job's schedule. */
	SCHEDULE,

	/** A request to run the job once, such as running it now. */
	REQUEST,

	/** The platform's start, for a job set to run on startup. */
	STARTUP;

	/**
	 * Gives what started the run a trigger fired.
	 *
	 * @param trigger the trigger that fired the run
	 * @param data    the run's job data, with the trigger's own merged in
	 * @return what started the run
	 */
	public static JobRunTrigger of(Trigger trigger, JobDataMap data) {
		if (trigger instanceof CronTrigger) {
			return SCHEDULE;
		}
		return STARTUP.name().equals(data.get(JobConfigKeys.RUN_TRIGGER)) ? STARTUP : REQUEST;
	}

	/**
	 * Gives the job data a one-time run carries so that it is recorded as started
	 * by this.
	 *
	 * @return the job data for the run's trigger
	 */
	public JobDataMap jobData() {
		return new JobDataMap(Map.of(JobConfigKeys.RUN_TRIGGER, name()));
	}
}
