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

import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.quartz.CronScheduleBuilder;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.TriggerKey;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.rpa.config.JobConfigKeys;
import prerna.rpa.quartz.jobs.insight.RunPixelJobFromDB;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Schedules a pixel recipe to run on a cron schedule. The job is a Quartz job
 * that {@link RunPixelJobFromDB} runs as the user who saved it, one run at a
 * time unless its {@link JobOverlap} allows runs to overlap, and a row in
 * SMSS_JOB_RECIPES that the job listings read.
 */
public class ScheduleJobReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ScheduleJobReactor.class);

	// Inputs
	public static final String TRIGGER_NOW = "triggerNow";
	public static final String TRIGGER_ON_LOAD = "triggerOnLoad";

	/**
	 * Why a user who is not an admin cannot have a job run each time the platform
	 * starts.
	 */
	protected static final String RUN_ON_STARTUP_NEEDS_ADMIN = "Only an admin can set a job to run each time the platform starts";

	/** The category a new job is saved with. */
	protected static final String DEFAULT_JOB_CATEGORY = "Default";

	protected Scheduler scheduler = null;

	/**
	 * The login a job runs as and is listed under: the user's last login, by its id
	 * and login type, and every login of the user in the form
	 * {@link RunPixelJobFromDB} signs in with.
	 *
	 * @param userId     the id of the user's last login
	 * @param userType   the login type of that login, such as {@code NATIVE}
	 * @param userAccess each login as {@code PROVIDER:id}, comma separated
	 */
	protected record JobOwner(String userId, String userType, String userAccess) {
	}

	public ScheduleJobReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.JOB_NAME.getKey(), ReactorKeysEnum.JOB_GROUP.getKey(),
				ReactorKeysEnum.CRON_EXPRESSION.getKey(), ReactorKeysEnum.CRON_TZ.getKey(),
				ReactorKeysEnum.RECIPE.getKey(), ReactorKeysEnum.RECIPE_PARAMETERS.getKey(), TRIGGER_ON_LOAD,
				TRIGGER_NOW, ReactorKeysEnum.JOB_TAGS.getKey(), ReactorKeysEnum.OVERLAP.getKey(),
				ReactorKeysEnum.MAX_WAIT_MINUTES.getKey() };
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}
		organizeKeys();

		String jobId = UUID.randomUUID().toString();
		String jobName = this.keyValue.get(ReactorKeysEnum.JOB_NAME.getKey());
		String jobGroup = this.keyValue.get(ReactorKeysEnum.JOB_GROUP.getKey());
		String cronExpression = this.keyValue.get(ReactorKeysEnum.CRON_EXPRESSION.getKey());
		TimeZone cronTimeZone = getCronTimeZone();
		List<String> jobTags = getJobTags();

		SchedulerDatabaseUtility.validateInput(jobName, jobGroup, cronExpression);

		// the job group is the project the job runs for, and only an admin or an
		// editor of that project can schedule a job in it
		User user = requireUser();
		boolean isAdmin = SecurityAdminUtils.userIsAdmin(user);
		if (!isAdmin && !SecurityProjectUtils.userCanEditProject(user, jobGroup)) {
			throw new IllegalArgumentException("User does not have proper permissions to schedule jobs");
		}

		String recipe = SchedulerDatabaseUtility.readRecipe(this.keyValue.get(ReactorKeysEnum.RECIPE.getKey()));
		String recipeParameters = SchedulerDatabaseUtility
				.readRecipeParameters(this.keyValue.get(ReactorKeysEnum.RECIPE_PARAMETERS.getKey()));
		boolean triggerOnLoad = Objects.requireNonNullElse(getTriggerOnLoad(), false);
		boolean triggerNow = getTriggerNow();
		JobOverlap overlap = Objects.requireNonNullElse(getOverlap(), JobOverlap.DEFAULT);
		Integer maxWaitMinutes = JobRunWaitLimit.limitToSave(getMaxWaitMinutes(), null, overlap);

		// only an admin can set a job to run each time the platform starts
		if (triggerOnLoad && !isAdmin) {
			throw new IllegalArgumentException(RUN_ON_STARTUP_NEEDS_ADMIN);
		}

		try {
			scheduler = SchedulerFactorySingleton.getInstance().getScheduler();
			SchedulerDatabaseUtility.startScheduler(scheduler);

			JobOwner owner = getJobOwner(user);
			JobKey jobKey = JobKey.jobKey(jobId, jobGroup);
			if (scheduler.checkExists(jobKey)) {
				classLogger.error("Job {} already exists", Utility.cleanLogString(jobKey.toString()));
				throw new IllegalArgumentException(
						"job " + Utility.cleanLogString(jobKey.toString()) + " already exists");
			}

			JobDataMap jobDataMap = getJobDataMap(jobId, jobName, jobGroup, cronExpression, cronTimeZone, recipe,
					recipeParameters, triggerOnLoad, maxWaitMinutes, owner.userAccess());
			JobDetail job = JobBuilder.newJob(overlap.jobClass()).withIdentity(jobKey).usingJobData(jobDataMap)
					.storeDurably().build();
			scheduler.scheduleJob(job, buildTrigger(jobKey, cronExpression, cronTimeZone, overlap));
			classLogger.info("Scheduled {} to run on the following schedule: {}.", Utility.cleanLogString(jobId),
					Utility.cleanLogString(cronExpression));

			if (triggerNow) {
				triggerJobNow(jobKey, user);
			}

			classLogger.info("Saving JobId to database: {}", jobId);
			SchedulerDatabaseUtility.insertIntoJobRecipesTable(owner.userId(), owner.userType(), jobId, jobName,
					jobGroup, cronExpression, cronTimeZone, recipe, recipeParameters, DEFAULT_JOB_CATEGORY,
					triggerOnLoad, maxWaitMinutes, jobTags);

			Map<String, Object> retMap = createRetMap(jobId, jobName, jobGroup, cronExpression, cronTimeZone, recipe,
					recipeParameters, triggerOnLoad, overlap, maxWaitMinutes);
			UserAuditTrailUtils.recordJobEvent(user, AuditEventType.JOB_CREATE, jobId, jobName, jobGroup,
					Map.of("cronExpression", String.valueOf(cronExpression), "triggerNow", triggerNow, "overlap",
							overlap.name()));

			return new NounMetadata(retMap, PixelDataType.MAP, PixelOperationType.SCHEDULE_JOB);
		} catch (SchedulerException se) {
			classLogger.error("Failed to schedule Quartz job for jobId '{}', jobGroup '{}': {}", jobId, jobGroup,
					se.getMessage(), se);
			throw new IllegalArgumentException("Unable to schedule the job. Error message = " + se.getMessage());
		}
	}

	////////////////// Helper Methods ////////////////////////

	/**
	 * Fires the job once now, beside its schedule, as a run the user asked for. A
	 * failure is logged, since the job is already saved.
	 *
	 * @param jobKey the job to fire
	 * @param user   the signed in user saving the job, who the run's history names
	 */
	protected void triggerJobNow(JobKey jobKey, User user) {
		try {
			if (scheduler.checkExists(jobKey)) {
				scheduler.triggerJob(jobKey, JobRunRequester.of(user).jobData());
			}
		} catch (SchedulerException se) {
			classLogger.error("Failed to trigger Quartz job '{}': {}", jobKey, se.getMessage(), se);
		}
	}

	/**
	 * Reads the time zone the cron expression is read in, as
	 * {@link #readCronTimeZone(String)} reads it.
	 *
	 * @return the time zone
	 * @throws IllegalArgumentException when the given id names no time zone
	 */
	protected TimeZone getCronTimeZone() {
		return readCronTimeZone(this.keyValue.get(ReactorKeysEnum.CRON_TZ.getKey()));
	}

	/**
	 * Reads the time zone a cron expression is read in: the given time zone, or the
	 * platform's default time zone when none is given.
	 *
	 * @param cronTz the time zone's id, such as America/New_York, or null
	 * @return the time zone
	 * @throws IllegalArgumentException when the id names no time zone
	 */
	static TimeZone readCronTimeZone(String cronTz) {
		String timeZone = ValueUtils.trimToNull(cronTz);
		if (timeZone == null) {
			timeZone = Utility.getApplicationTimeZoneId();
		}
		try {
			return TimeZone.getTimeZone(ZoneId.of(timeZone));
		} catch (DateTimeException e) {
			throw new IllegalArgumentException("Unknown time zone '" + timeZone + "'");
		}
	}

	/**
	 * Gives the login a job saved by this user runs as and is listed under.
	 *
	 * @param user the signed in user saving the job
	 * @return the job's owner
	 */
	protected static JobOwner getJobOwner(User user) {
		String userId = null;
		String userType = null;
		List<AuthProvider> authProviders = user.getLogins();
		StringBuilder userAccess = new StringBuilder();
		for (int i = 0; i < authProviders.size(); i++) {
			AuthProvider authProvider = authProviders.get(i);
			AccessToken token = user.getAccessToken(authProvider);
			// the job's owner is the last login, by its id and login type
			userId = token.getId();
			userType = authProvider.getLabel();
			userAccess.append(authProvider.name()).append(":").append(token.getId());
			if (i != authProviders.size() - 1) {
				userAccess.append(",");
			}
		}
		return new JobOwner(userId, userType, userAccess.toString());
	}

	/**
	 * Gives the key of a job's trigger: the job id followed by {@code Trigger}, in
	 * the job group followed by {@code TriggerGroup}.
	 *
	 * @param jobId    the job's id
	 * @param jobGroup the job's group
	 * @return the trigger's key
	 */
	public static TriggerKey getTriggerKey(String jobId, String jobGroup) {
		return TriggerKey.triggerKey(jobId + "Trigger", jobGroup + "TriggerGroup");
	}

	/**
	 * Builds the cron trigger that fires a job on its schedule, in its time zone,
	 * with what the job's overlap setting does with a run held past its time.
	 *
	 * @param jobKey         the job the trigger fires
	 * @param cronExpression the Quartz cron expression
	 * @param cronTimeZone   the time zone the expression is read in
	 * @param overlap        what the job does when a run is due while an earlier
	 *                       run is still going
	 * @return the trigger
	 */
	protected static Trigger buildTrigger(JobKey jobKey, String cronExpression, TimeZone cronTimeZone,
			JobOverlap overlap) {
		CronScheduleBuilder schedule = CronScheduleBuilder.cronSchedule(cronExpression).inTimeZone(cronTimeZone);
		return TriggerBuilder.newTrigger().withIdentity(getTriggerKey(jobKey.getName(), jobKey.getGroup()))
				.forJob(jobKey).withSchedule(overlap.applyTo(schedule)).build();
	}

	/**
	 * Builds the data a scheduled job's Quartz job keeps: what it runs, when, and
	 * the logins {@link RunPixelJobFromDB} runs it as.
	 *
	 * @param jobId            the job's id
	 * @param jobName          the job's name
	 * @param jobGroup         the job's group
	 * @param cronExpression   the Quartz cron expression
	 * @param cronTimeZone     the time zone the expression is read in
	 * @param recipe           the pixel the job runs
	 * @param recipeParameters pixel run before the recipe, or empty for none
	 * @param triggerOnLoad    whether the job also runs at every server start
	 * @param maxWaitMinutes   the job's wait limit in minutes, or null for none;
	 *                         see {@link JobRunWaitLimit}
	 * @param userAccess       each login of the owner as {@code PROVIDER:id}
	 * @return the job data
	 */
	public static JobDataMap getJobDataMap(String jobId, String jobName, String jobGroup, String cronExpression,
			TimeZone cronTimeZone, String recipe, String recipeParameters, boolean triggerOnLoad,
			Integer maxWaitMinutes, String userAccess) {
		JobDataMap jobDataMap = new JobDataMap();
		jobDataMap.put(JobConfigKeys.JOB_ID, jobId);
		jobDataMap.put(JobConfigKeys.JOB_NAME, jobName);
		jobDataMap.put(JobConfigKeys.JOB_GROUP, jobGroup);
		jobDataMap.put(JobConfigKeys.JOB_CRON_EXPRESSION, cronExpression);
		jobDataMap.put(JobConfigKeys.JOB_CRON_TIMEZONE, cronTimeZone.getID());
		jobDataMap.put(JobConfigKeys.TRIGGER_ON_LOAD, triggerOnLoad);
		if (maxWaitMinutes != null) {
			jobDataMap.put(JobConfigKeys.MAX_WAIT_MINUTES, maxWaitMinutes);
		}
		jobDataMap.put(JobConfigKeys.JOB_CLASS_NAME, "RunPixelJob");
		jobDataMap.put(JobConfigKeys.PIXEL, recipe);
		jobDataMap.put(JobConfigKeys.PIXEL_PARAMETERS, recipeParameters);
		jobDataMap.put(JobConfigKeys.USER_ACCESS, userAccess);
		return jobDataMap;
	}

	/**
	 * Builds the map a save returns: the job as it was saved.
	 *
	 * @param jobId            the job's id
	 * @param jobName          the job's name
	 * @param jobGroup         the job's group
	 * @param cronExpression   the Quartz cron expression
	 * @param cronTimeZone     the time zone the expression is read in
	 * @param recipe           the pixel the job runs
	 * @param recipeParameters pixel run before the recipe, or empty for none
	 * @param triggerOnLoad    whether the job also runs at every server start
	 * @param overlap          what the job does when a run is due while an earlier
	 *                         run is still going
	 * @param maxWaitMinutes   the job's wait limit in minutes, or null for none
	 * @return the saved job
	 */
	public static Map<String, Object> createRetMap(String jobId, String jobName, String jobGroup, String cronExpression,
			TimeZone cronTimeZone, String recipe, String recipeParameters, boolean triggerOnLoad, JobOverlap overlap,
			Integer maxWaitMinutes) {
		Map<String, Object> retMap = new HashMap<>();
		retMap.put(JobConfigKeys.JOB_ID, jobId);
		retMap.put(JobConfigKeys.JOB_NAME, jobName);
		retMap.put(JobConfigKeys.JOB_GROUP, jobGroup);
		retMap.put(JobConfigKeys.JOB_CRON_EXPRESSION, cronExpression);
		retMap.put(JobConfigKeys.JOB_CRON_TIMEZONE, cronTimeZone.getID());
		retMap.put(JobConfigKeys.TRIGGER_ON_LOAD, triggerOnLoad);
		retMap.put(JobConfigKeys.JOB_CLASS_NAME, "RunPixelJob");
		retMap.put(JobConfigKeys.PIXEL, recipe);
		retMap.put(JobConfigKeys.PIXEL_PARAMETERS, recipeParameters);
		retMap.put(ReactorKeysEnum.OVERLAP.getKey(), overlap.name());
		retMap.put(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey(), maxWaitMinutes);
		return retMap;
	}

	/**
	 * Reads whether the job also runs each time the platform starts.
	 *
	 * @return the setting, or null when the call leaves it out
	 */
	protected Boolean getTriggerOnLoad() {
		GenRowStruct boolGrs = this.store.getGenRowStruct(TRIGGER_ON_LOAD);
		if (boolGrs != null && !boolGrs.isEmpty()) {
			List<Object> val = boolGrs.getValuesOfType(PixelDataType.BOOLEAN);
			if (val != null && !val.isEmpty()) {
				return (Boolean) val.get(0);
			}
		}

		return null;
	}

	protected boolean getTriggerNow() {
		GenRowStruct boolGrs = this.store.getGenRowStruct(TRIGGER_NOW);
		if (boolGrs != null && !boolGrs.isEmpty()) {
			List<Object> val = boolGrs.getValuesOfType(PixelDataType.BOOLEAN);
			if (val != null && !val.isEmpty()) {
				return (boolean) val.get(0);
			}
		}

		return false;
	}

	protected List<String> getJobTags() {
		List<String> jobTags = null;
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.JOB_TAGS.getKey());
		if (grs != null && !grs.isEmpty()) {
			jobTags = new ArrayList<>();
			int size = grs.size();
			for (int i = 0; i < size; i++) {
				jobTags.add(grs.get(i) + "");
			}
		}
		return jobTags;
	}

	/**
	 * Reads what the job does when a run is due while an earlier run of it is still
	 * going.
	 *
	 * @return the setting, or null when the call leaves it out
	 * @throws IllegalArgumentException when the value names no setting
	 */
	protected JobOverlap getOverlap() {
		return JobOverlap.parse(this.keyValue.get(ReactorKeysEnum.OVERLAP.getKey()));
	}

	/**
	 * Reads the wait limit the call sends, as {@link JobRunWaitLimit#parse(String)}
	 * reads it.
	 *
	 * @return the limit in minutes, 0 for none, or null when the call leaves it out
	 * @throws IllegalArgumentException when the value is not a whole number from 0
	 *                                  to {@link JobRunWaitLimit#MAX_MINUTES}
	 */
	protected Integer getMaxWaitMinutes() {
		return JobRunWaitLimit.parse(this.keyValue.get(ReactorKeysEnum.MAX_WAIT_MINUTES.getKey()));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Schedules a pixel recipe to run on a cron schedule as the signed in user. The user must be \
				an admin or an editor of the project the job group names.""")
				.key(ReactorKeysEnum.JOB_NAME, "The job's name")
				.key(ReactorKeysEnum.JOB_GROUP, "The job's group: the id of the project the job runs for")
				.key(ReactorKeysEnum.CRON_EXPRESSION, """
						When the job runs, as a Quartz cron expression such as 0 0 8 ? * MON (seconds first; \
						day of week 1-7 or SUN-SAT, with 1 as Sunday)""").key(ReactorKeysEnum.CRON_TZ, """
						The time zone the cron expression is read in, such as America/New_York; left out, the \
						platform's default time zone""").key(ReactorKeysEnum.RECIPE, """
						The pixel the job runs, kept exactly as written; text that is entirely URI-encoded is \
						decoded first""").key(ReactorKeysEnum.RECIPE_PARAMETERS, """
						Pixel run before the recipe on each run, joined to it with a pipe, such as variable \
						assignments""")
				.key(TRIGGER_ON_LOAD, key -> key.type(Boolean.class).description(
						"Whether the job also runs each time the platform starts; only an admin can turn it on"))
				.key(TRIGGER_NOW,
						key -> key.type(Boolean.class)
								.description("Whether the job also runs once as soon as it is saved"))
				.key(ReactorKeysEnum.JOB_TAGS,
						key -> key.list(String.class).description("Tags that label the job for filtering"))
				.key(ReactorKeysEnum.OVERLAP,
						key -> key.type(JobOverlap.class)
								.description(JobOverlap.DESCRIPTION + "; left out, " + JobOverlap.DEFAULT))
				.key(ReactorKeysEnum.MAX_WAIT_MINUTES,
						key -> key.type(Integer.class).description(JobRunWaitLimit.DESCRIPTION + "; left out, none"))
				.output(Map.class, """
						The saved job: its id, name, group, schedule, recipe, overlap setting and wait limit \
						(maxWaitMinutes, null for none)""");
	}
}
