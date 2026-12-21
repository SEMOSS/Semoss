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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Lists persisted scheduler jobs, optionally filtered by project, by the login
 * that owns them (user id and login type), and by job tags. A job's group is
 * the id of the project the job runs for, so each job also gives the name that
 * project shows as {@code jobGroupName}, when the group names a project.
 *
 * <p>
 * Project-scoped requests apply the standard SEMOSS project view-permission
 * check before scheduler metadata is returned.
 */
public class ListAllJobsReactor extends AbstractReactor {

	// inputs
	private static final String MY_JOBS = "myJobs";

	// outputs: the name the project a job's group names shows
	private static final String JOB_GROUP_NAME = "jobGroupName";

	public ListAllJobsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.USERNAME.getKey(), MY_JOBS,
				ReactorKeysEnum.JOB_TAGS.getKey(), ReactorKeysEnum.USER_TYPE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}

		Map<String, Map<String, String>> jobMap = null;
		organizeKeys();

		String projectId = this.keyValue.get(this.keysToGet[0]);
		String userId = this.keyValue.get(this.keysToGet[1]);
		String userType = ValueUtils.trimToNull(this.keyValue.get(this.keysToGet[4]));
		if (userType != null) {
			userType = AuthProvider.getProviderLabel(userType);
		}
		List<String> jobTags = getJobTags();
		User user = this.insight.getUser();
		if (projectId != null && !SecurityAdminUtils.userIsAdmin(user)
				&& !SecurityProjectUtils.userCanViewProject(user, projectId)) {
			throw new IllegalArgumentException(
					"Project does not exist or user does not have permission to view its scheduled jobs");
		}

		if (projectId == null && userId == null) {
			// TODO: check if admin if not admin throw permissions error
			// security utils. isAdmin() to check if user is admin *******
			// return all jobs
			jobMap = SchedulerDatabaseUtility.retrieveAllJobs(jobTags);
		} else if (projectId != null && userId == null) {
			jobMap = SchedulerDatabaseUtility.retrieveJobsForProject(projectId, jobTags);
		} else if (projectId == null) {
			jobMap = SchedulerDatabaseUtility.retrieveUsersJobs(userId, userType, jobTags);
		} else {
			jobMap = SchedulerDatabaseUtility.retrieveUsersJobsForProject(projectId, userId, userType, jobTags);
		}
		addJobGroupNames(jobMap);

		return new NounMetadata(jobMap, PixelDataType.MAP, PixelOperationType.LIST_JOB);
	}

	/**
	 * Gives each job the name the project its group names shows. The names are read
	 * in one lookup, and a job whose group names no project, such as the default
	 * group, is given none.
	 *
	 * @param jobMap the listed jobs, each given its group's name in place
	 */
	private static void addJobGroupNames(Map<String, Map<String, String>> jobMap) {
		Set<String> jobGroups = new HashSet<>();
		for (Map<String, String> job : jobMap.values()) {
			String jobGroup = ValueUtils.trimToNull(job.get(ReactorKeysEnum.JOB_GROUP.getKey()));
			if (jobGroup != null) {
				jobGroups.add(jobGroup);
			}
		}
		Map<String, String> groupNames = SecurityProjectUtils.getProjectDisplayNamesByIds(jobGroups);
		for (Map<String, String> job : jobMap.values()) {
			String groupName = groupNames.get(ValueUtils.trimToNull(job.get(ReactorKeysEnum.JOB_GROUP.getKey())));
			if (groupName != null) {
				job.put(JOB_GROUP_NAME, groupName);
			}
		}
	}

	private List<String> getJobTags() {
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

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Lists the scheduled jobs: a project's, those one login owns, those one login owns in a \
				project, or every job, optionally narrowed to jobs with any of the given tags. A job's \
				group is the id of the project it runs for, and each job gives the name of that project \
				as jobGroupName, what it does when a run is due while its last run is still going \
				(overlap), and for a job that waits for that run, the most minutes a scheduled run waits \
				past its time before it is skipped (maxWaitMinutes, null for no limit).""")
				.key(ReactorKeysEnum.PROJECT, "The id of the project whose scheduled jobs to list")
				.key(ReactorKeysEnum.USERNAME, "The user id of the login whose scheduled jobs to list")
				.key(ReactorKeysEnum.USER_TYPE, """
						The login type of that user, such as NATIVE; left out, the id matches under any \
						login type""").key(ReactorKeysEnum.JOB_TAGS, "Lists only the jobs that have any of these tags");
	}
}
