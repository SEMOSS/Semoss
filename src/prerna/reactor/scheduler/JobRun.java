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

import org.quartz.CronExpression;
import org.quartz.CronTrigger;
import org.quartz.Trigger;

/**
 * One finished run of a scheduled job, as SMSS_AUDIT_TRAIL keeps it. The run
 * times a schedule drops are kept beside the runs, as a {@link SkippedJobRun}.
 *
 * @param jobId     the job's id
 * @param jobGroup  the job's group
 * @param dueAt     when the run was due, in epoch milliseconds
 * @param startedAt when the run started, in epoch milliseconds
 * @param endedAt   when the run ended, in epoch milliseconds
 * @param result    how the run ended
 * @param trigger   what started the run
 * @param requester the user who asked for the run, or null when no user did
 * @param steps     what the run's pixel did
 * @param output    the scheduler endpoint's response, or null when it gave none
 */
public record JobRun(String jobId, String jobGroup, long dueAt, long startedAt, long endedAt, JobRunResult result,
		JobRunTrigger trigger, JobRunRequester requester, JobRunSteps steps, String output) {

	/**
	 * Gives when a run was due. A run its schedule fires on time is due at the time
	 * Quartz planned it for. A run Quartz held past the scheduler's misfire
	 * threshold, because an earlier run of the job was still going, the job was
	 * paused or the scheduler was down, is planned again for the moment it can
	 * start, so its planned time is no longer a time on the schedule; that run was
	 * due at the first time on the schedule after the run before it.
	 *
	 * @param trigger   the trigger that fired the run
	 * @param planned   the time Quartz planned the run for, or null when it gives
	 *                  none
	 * @param previous  the time Quartz planned the trigger's run before this one
	 *                  for, or null when this is its first
	 * @param startedAt when the run started, in epoch milliseconds
	 * @return when the run was due, in epoch milliseconds
	 */
	public static long dueAt(Trigger trigger, Date planned, Date previous, long startedAt) {
		if (planned == null) {
			return startedAt;
		}
		if (!(trigger instanceof CronTrigger cron) || previous == null) {
			return planned.getTime();
		}
		try {
			CronExpression schedule = new CronExpression(cron.getCronExpression());
			schedule.setTimeZone(cron.getTimeZone());
			if (schedule.isSatisfiedBy(planned)) {
				return planned.getTime();
			}
			Date firstMissed = schedule.getNextValidTimeAfter(previous);
			return firstMissed != null && firstMissed.before(planned) ? firstMissed.getTime() : planned.getTime();
		} catch (ParseException e) {
			return planned.getTime();
		}
	}
}
