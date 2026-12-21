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

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.SchedulerException;
import org.quartz.Trigger;
import org.quartz.Trigger.TriggerState;
import org.quartz.TriggerKey;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.ReactorDefinition;
import prerna.rpa.config.JobConfigKeys;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Saves changes to a scheduled job: its name, group, schedule, recipe, tags,
 * whether it runs at server start, and what it does when a run is due while an
 * earlier run is still going, with its wait limit when it waits for that run. A
 * call that leaves out the time zone, the recipe parameters, the overlap
 * setting, the wait limit or the startup setting keeps the job's current one; a
 * job saved with an overlap setting other than WAIT has no wait limit. The job
 * keeps its id and the category its saved row keeps, and a paused job stays
 * paused. A job moved to another group is scheduled under its new key before it
 * is deleted under its old one, so a failure leaves it where it was. When its
 * saved row cannot be updated, the Quartz job is put back as it was and the
 * edit fails.
 */
public class EditScheduledJobReactor extends ScheduleJobReactor {

	private static final Logger classLogger = LogManager.getLogger(EditScheduledJobReactor.class);

	// Inputs
	private static final String CURRENT_JOB_GROUP = "curJobGroup";

	public EditScheduledJobReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.JOB_ID.getKey(), ReactorKeysEnum.JOB_NAME.getKey(),
				ReactorKeysEnum.JOB_GROUP.getKey(), ReactorKeysEnum.CRON_EXPRESSION.getKey(),
				ReactorKeysEnum.CRON_TZ.getKey(), ReactorKeysEnum.RECIPE.getKey(),
				ReactorKeysEnum.RECIPE_PARAMETERS.getKey(), TRIGGER_ON_LOAD, TRIGGER_NOW, CURRENT_JOB_GROUP,
				ReactorKeysEnum.JOB_TAGS.getKey(), ReactorKeysEnum.OVERLAP.getKey(),
				ReactorKeysEnum.MAX_WAIT_MINUTES.getKey() };
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}
		organizeKeys();

		String jobId = this.keyValue.get(ReactorKeysEnum.JOB_ID.getKey());
		String jobName = this.keyValue.get(ReactorKeysEnum.JOB_NAME.getKey());
		String jobGroup = this.keyValue.get(ReactorKeysEnum.JOB_GROUP.getKey());
		String cronExpression = this.keyValue.get(ReactorKeysEnum.CRON_EXPRESSION.getKey());
		TimeZone requestedTimeZone = getRequestedCronTimeZone();
		List<String> jobTags = getJobTags();

		SchedulerDatabaseUtility.validateInput(jobName, jobGroup, cronExpression);

		// the group the job is in now; without one the job stays in its group
		String curJobGroup = this.keyValue.get(CURRENT_JOB_GROUP);
		if (curJobGroup == null) {
			curJobGroup = jobGroup;
		}

		// the job group is the project the job runs for, and only an admin or an
		// editor of the project the job is in and the one it moves to can change it
		User user = requireUser();
		boolean isAdmin = SecurityAdminUtils.userIsAdmin(user);
		if (!isAdmin && (!SecurityProjectUtils.userCanEditProject(user, jobGroup)
				|| !SecurityProjectUtils.userCanEditProject(user, curJobGroup))) {
			throw new IllegalArgumentException("User does not have proper permissions to schedule jobs");
		}

		String recipe = SchedulerDatabaseUtility.readRecipe(this.keyValue.get(ReactorKeysEnum.RECIPE.getKey()));
		String sentRecipeParameters = this.keyValue.get(ReactorKeysEnum.RECIPE_PARAMETERS.getKey());
		String requestedRecipeParameters = sentRecipeParameters == null ? null
				: SchedulerDatabaseUtility.readRecipeParameters(sentRecipeParameters);
		Boolean requestedTriggerOnLoad = getTriggerOnLoad();
		boolean triggerNow = getTriggerNow();
		JobOverlap requestedOverlap = getOverlap();
		Integer requestedMaxWaitMinutes = getMaxWaitMinutes();

		try {
			scheduler = SchedulerFactorySingleton.getInstance().getScheduler();
			SchedulerDatabaseUtility.startScheduler(scheduler);

			JobOwner owner = getJobOwner(user);
			JobKey currentKey = JobKey.jobKey(jobId, curJobGroup);
			if (!scheduler.checkExists(currentKey)) {
				classLogger.error("Job {} could not be found to edit", Utility.cleanLogString(currentKey.toString()));
				throw new IllegalArgumentException(
						"job " + Utility.cleanLogString(currentKey.toString()) + " could not be found to edit");
			}

			// the job keeps the category its saved row keeps
			String jobCategory = readJobCategory(jobId, curJobGroup);

			TriggerKey currentTriggerKey = getTriggerKey(jobId, curJobGroup);
			boolean paused = scheduler.getTriggerState(currentTriggerKey) == TriggerState.PAUSED;

			// a call that leaves the overlap setting out keeps the job's current one
			JobDetail currentJob = scheduler.getJobDetail(currentKey);
			Trigger currentTrigger = scheduler.getTrigger(currentTriggerKey);
			JobOverlap overlap = requestedOverlap != null ? requestedOverlap
					: JobOverlap.of(currentJob, currentTrigger);

			// a call that leaves the time zone or the recipe parameters out keeps the
			// job's current ones, and an empty value clears the parameters
			JobDataMap currentData = currentJob.getJobDataMap();
			TimeZone cronTimeZone = requestedTimeZone != null ? requestedTimeZone
					: readCronTimeZone(currentData.getString(JobConfigKeys.JOB_CRON_TIMEZONE));
			String recipeParameters = requestedRecipeParameters != null ? requestedRecipeParameters
					: Objects.requireNonNullElse(currentData.getString(JobConfigKeys.PIXEL_PARAMETERS), "");

			// a call that leaves the startup setting out keeps the job's current one, and
			// only an admin can set a job to run each time the platform starts
			boolean currentTriggerOnLoad = Boolean
					.parseBoolean(String.valueOf(currentData.get(JobConfigKeys.TRIGGER_ON_LOAD)));
			boolean triggerOnLoad = Objects.requireNonNullElse(requestedTriggerOnLoad, currentTriggerOnLoad);
			if (triggerOnLoad && !currentTriggerOnLoad && !isAdmin) {
				throw new IllegalArgumentException(RUN_ON_STARTUP_NEEDS_ADMIN);
			}

			// a call that leaves the wait limit out keeps the job's current one while the
			// job waits for its last run
			Integer maxWaitMinutes = JobRunWaitLimit.limitToSave(requestedMaxWaitMinutes,
					JobRunWaitLimit.read(currentData), overlap);

			// the job keeps its settings, takes the new data and key, and runs on the
			// class its overlap setting needs
			JobKey jobKey = JobKey.jobKey(jobId, jobGroup);
			JobDataMap jobDataMap = getJobDataMap(jobId, jobName, jobGroup, cronExpression, cronTimeZone, recipe,
					recipeParameters, triggerOnLoad, maxWaitMinutes, owner.userAccess());
			JobDetail job = currentJob.getJobBuilder().ofType(overlap.jobClass()).withIdentity(jobKey)
					.setJobData(jobDataMap).build();
			Trigger trigger = buildTrigger(jobKey, cronExpression, cronTimeZone, overlap);
			if (jobKey.equals(currentKey)) {
				scheduler.addJob(job, true);
				// a job whose trigger is missing gets a new one
				if (scheduler.rescheduleJob(currentTriggerKey, trigger) == null) {
					scheduler.scheduleJob(trigger);
				}
				if (paused) {
					scheduler.pauseTrigger(trigger.getKey());
				}
			} else {
				moveJob(currentKey, job, trigger, paused);
			}

			if (!SchedulerDatabaseUtility.updateJobRecipesTable(owner.userId(), owner.userType(), jobId, jobName,
					jobGroup, cronExpression, cronTimeZone, recipe, recipeParameters, jobCategory, triggerOnLoad,
					maxWaitMinutes, curJobGroup, jobTags)) {
				restoreJob(currentJob, currentTrigger, job, trigger, paused);
				throw new IllegalArgumentException(
						"The job's changes could not be saved, so it keeps its earlier settings");
			}

			if (triggerNow) {
				triggerJobNow(jobKey, user);
			}

			Map<String, Object> retMap = createRetMap(jobId, jobName, jobGroup, cronExpression, cronTimeZone, recipe,
					recipeParameters, triggerOnLoad, overlap, maxWaitMinutes);
			UserAuditTrailUtils.recordJobEvent(user, AuditEventType.JOB_UPDATE, jobId, jobName, jobGroup,
					Map.of("cronExpression", String.valueOf(cronExpression), "triggerNow", triggerNow, "overlap",
							overlap.name()));

			return new NounMetadata(retMap, PixelDataType.MAP, PixelOperationType.SCHEDULE_JOB);
		} catch (SchedulerException se) {
			classLogger.error("Failed to edit Quartz job for jobId '{}', jobGroup '{}': {}", jobId, jobGroup,
					se.getMessage(), se);
			throw new IllegalArgumentException("Unable to schedule the job. Error message = " + se.getMessage());
		}
	}

	/**
	 * Reads the time zone the call gives the cron expression, as
	 * {@link ScheduleJobReactor#readCronTimeZone(String)} reads it.
	 *
	 * @return the time zone, or null when the call leaves it out
	 * @throws IllegalArgumentException when the given id names no time zone
	 */
	private TimeZone getRequestedCronTimeZone() {
		String cronTz = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.CRON_TZ.getKey()));
		return cronTz == null ? null : readCronTimeZone(cronTz);
	}

	/**
	 * Reads the category the job's saved row keeps, before the edit changes
	 * anything.
	 *
	 * @param jobId    the job's id
	 * @param jobGroup the group the job is in now
	 * @return the category, or null when the row keeps none
	 * @throws IllegalArgumentException when the row cannot be read
	 */
	private static String readJobCategory(String jobId, String jobGroup) {
		try {
			return SchedulerDatabaseUtility.retrieveJobCategory(jobId, jobGroup);
		} catch (Exception e) {
			classLogger.error("Failed to read the category of jobId '{}', jobGroup '{}': {}", jobId, jobGroup,
					e.getMessage(), e);
			throw new IllegalArgumentException("The job's saved settings could not be read", e);
		}
	}

	/**
	 * Moves a job to another group: schedules it under its new key, pauses it there
	 * when it was paused, and only then deletes it under its old key, so the job is
	 * never left with neither. When pausing or deleting fails, the job under its
	 * new key is deleted again and the job stays where it was.
	 *
	 * @param currentKey the job's key now
	 * @param job        the job under its new key
	 * @param trigger    the job's trigger under its new key
	 * @param paused     whether the job is paused
	 * @throws SchedulerException when the job cannot be scheduled under its new
	 *                            key, or cannot leave its old one
	 */
	private void moveJob(JobKey currentKey, JobDetail job, Trigger trigger, boolean paused) throws SchedulerException {
		scheduler.scheduleJob(job, trigger);
		try {
			if (paused) {
				scheduler.pauseTrigger(trigger.getKey());
			}
			scheduler.deleteJob(currentKey);
		} catch (SchedulerException e) {
			try {
				scheduler.deleteJob(job.getKey());
			} catch (SchedulerException undo) {
				classLogger.error("Failed to delete job '{}' after it could not leave '{}': {}", job.getKey(),
						currentKey, undo.getMessage(), undo);
			}
			throw e;
		}
	}

	/**
	 * Puts a job back in Quartz as it was before an edit whose saved row could not
	 * be updated: the edited job is deleted, or only its trigger when it kept its
	 * key, and the job before the edit is added again with its trigger, paused when
	 * it was. The trigger is built again to fire from now on, so the times passed
	 * meanwhile do not fire it. A failure is logged, as the edit has already
	 * failed.
	 *
	 * @param previousJob     the job before the edit
	 * @param previousTrigger the job's trigger before the edit, or null for none
	 * @param editedJob       the job the edit scheduled
	 * @param editedTrigger   the trigger the edit scheduled
	 * @param paused          whether the job was paused
	 */
	private void restoreJob(JobDetail previousJob, Trigger previousTrigger, JobDetail editedJob, Trigger editedTrigger,
			boolean paused) {
		try {
			if (editedJob.getKey().equals(previousJob.getKey())) {
				scheduler.unscheduleJob(editedTrigger.getKey());
			} else {
				scheduler.deleteJob(editedJob.getKey());
			}
			scheduler.addJob(previousJob, true);
			if (previousTrigger != null) {
				Trigger restored = previousTrigger.getTriggerBuilder().startNow().build();
				scheduler.scheduleJob(restored);
				if (paused) {
					scheduler.pauseTrigger(restored.getKey());
				}
			}
		} catch (SchedulerException e) {
			classLogger.error("Failed to put job '{}' back as it was before the edit: {}", previousJob.getKey(),
					e.getMessage(), e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Saves changes to a scheduled job. The values are sent as ScheduleJob takes them; the time \
				zone, recipe parameters, overlap setting, wait limit and startup setting a call leaves out \
				keep the job's current ones, a job saved with an overlap setting other than WAIT has no \
				wait limit, and a call that leaves the tags out leaves the job with none. The job keeps \
				its id and category, and a paused job stays paused. The user must be an admin or an \
				editor of the project the job is in and the one it moves to, and only an admin can set \
				the job to run each time the platform starts.""")
				.key(ReactorKeysEnum.JOB_ID, "The id of the job to change").key(CURRENT_JOB_GROUP, """
						The group the job is in now, when the job group moves it to another group; left \
						out, the job stays in its group""").key(ReactorKeysEnum.CRON_TZ, """
						The time zone the cron expression is read in, such as America/New_York; left out, \
						the job keeps its current one""").key(ReactorKeysEnum.RECIPE_PARAMETERS, """
						Pixel run before the recipe on each run, joined to it with a pipe, such as variable \
						assignments; left out, the job keeps its current ones, and an empty value clears \
						them""")
				.key(ReactorKeysEnum.JOB_TAGS, "Tags that label the job for filtering; left out, the job has none")
				.key(TRIGGER_ON_LOAD, key -> key.description("""
						Whether the job also runs each time the platform starts; left out, the job keeps \
						its current setting. Only an admin can turn it on"""))
				.key(ReactorKeysEnum.OVERLAP,
						key -> key
								.description(JobOverlap.DESCRIPTION + "; left out, the job keeps its current setting"))
				.key(ReactorKeysEnum.MAX_WAIT_MINUTES, key -> key.description(JobRunWaitLimit.DESCRIPTION + """
						; left out, the job keeps its current limit, unless the save leaves the job with an \
						overlap setting other than WAIT, which clears it""")).output(Map.class, """
						The saved job: its id, name, group, schedule, recipe, overlap setting and wait limit \
						(maxWaitMinutes, null for none)""");
	}

}
