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

/**
 * A state a list of scheduled jobs, or the run history of the jobs, is narrowed
 * to: the job's schedule is running or paused, the job needs someone to look at
 * it, or a run of it is going. These are the states the scheduler page counts
 * and lists the jobs by.
 */
public enum ScheduledJobStatus {

	/**
	 * The job's schedule is running it: its cron trigger is neither paused nor
	 * stopped.
	 */
	ACTIVE,

	/** The job's schedule is paused, a run of it going or not. */
	PAUSED,

	/**
	 * The job needs someone to look at it: the scheduler stopped its schedule or
	 * holds none for it, or its last run failed or never reached its pixel.
	 */
	ATTENTION,

	/** A run of the job is going. */
	RUNNING;

	/**
	 * Reads a status as a caller names it.
	 *
	 * @param value the status's name, such as ACTIVE
	 * @return the status, or null when the value names none
	 */
	public static ScheduledJobStatus read(String value) {
		for (ScheduledJobStatus status : values()) {
			if (status.name().equals(value)) {
				return status;
			}
		}
		return null;
	}
}
