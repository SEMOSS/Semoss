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

import java.util.Date;

import org.quartz.CronExpression;

/**
 * The run times a job's schedule dropped at one moment, which SMSS_AUDIT_TRAIL
 * keeps as one row whose result is {@link JobRunResult#SKIPPED}. A schedule
 * drops the times that passed while it could not fire, and goes on from its
 * next time.
 *
 * @param jobId     the job's id
 * @param jobGroup  the job's group
 * @param dueAt     the first run time dropped, in epoch milliseconds
 * @param skippedAt when the times were dropped, in epoch milliseconds
 * @param count     how many run times were dropped, counted up to
 *                  {@link #MAX_COUNT}
 * @param reason    why they were dropped
 */
public record SkippedJobRun(String jobId, String jobGroup, long dueAt, long skippedAt, int count,
		JobRunSkipReason reason) {

	/** The most run times that are counted. */
	public static final int MAX_COUNT = 100_000;

	/**
	 * Counts the times of a schedule from one of its times through a later moment.
	 *
	 * @param schedule the cron schedule, in its time zone
	 * @param first    the first time to count, a time on the schedule
	 * @param last     the moment to count through
	 * @return how many times there are, up to {@link #MAX_COUNT}
	 */
	public static int count(CronExpression schedule, Date first, Date last) {
		int count = 0;
		Date time = first;
		while (time != null && !time.after(last) && count < MAX_COUNT) {
			count++;
			time = schedule.getNextValidTimeAfter(time);
		}
		return count;
	}
}
