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
package prerna.auth.utils.reactors.admin;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.reactor.scheduler.SchedulerDatabaseUtility.ScheduledJobCounts;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Sums up every scheduled job for the scheduler page: how many jobs there are
 * and how many are in each state, the projects that have jobs, and when the run
 * history last gained a row. Each is read with a count or a group in the
 * database, so the page never reads every job to count them. The Collaboration
 * routines' jobs and runs are left out of each.
 */
public class AdminScheduledJobSummaryReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminScheduledJobSummaryReactor.class);

	// keys of the answer
	private static final String JOB_COUNT = "jobCount";
	private static final String ACTIVE_JOBS = "activeJobs";
	private static final String PAUSED_JOBS = "pausedJobs";
	private static final String ATTENTION_JOBS = "attentionJobs";
	private static final String RUNNING_JOBS = "runningJobs";
	private static final String PROJECTS = "projects";
	private static final String HISTORY_UPDATED_AT = "historyUpdatedAt";

	// keys of a project
	private static final String JOB_GROUP = "jobGroup";
	private static final String JOB_GROUP_NAME = "jobGroupName";

	/**
	 * A group that has jobs, with the name of the project it names.
	 *
	 * @param group    the group: the id of the project its jobs run for
	 * @param name     the project's name, or null when the group names no project
	 * @param jobCount how many jobs run for it
	 */
	private record JobProject(String group, String name, long jobCount) {
	}

	public AdminScheduledJobSummaryReactor() {
		this.keysToGet = new String[0];
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}

		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException("User must be an admin to sum up every scheduled job");
		}

		ScheduledJobCounts counts;
		Map<String, Long> groupCounts;
		String historyUpdatedAt;
		try {
			counts = SchedulerDatabaseUtility.retrieveJobCounts();
			groupCounts = SchedulerDatabaseUtility.retrieveJobGroupCounts();
			historyUpdatedAt = SchedulerDatabaseUtility.retrieveHistoryUpdatedAt();
		} catch (Exception e) {
			classLogger.error("Failed to sum up scheduled jobs: {}", e.getMessage(), e);
			throw new IllegalArgumentException("The scheduled jobs could not be counted", e);
		}

		Map<String, String> names = SecurityProjectUtils.getProjectDisplayNamesByIds(groupCounts.keySet());
		List<JobProject> projects = new ArrayList<>();
		for (Map.Entry<String, Long> group : groupCounts.entrySet()) {
			projects.add(new JobProject(group.getKey(), names.get(group.getKey()), group.getValue()));
		}
		projects.sort(AdminScheduledJobSummaryReactor::compareProjects);
		List<Map<String, Object>> projectList = new ArrayList<>();
		for (JobProject project : projects) {
			Map<String, Object> projectMap = new LinkedHashMap<>();
			projectMap.put(JOB_GROUP, project.group());
			projectMap.put(JOB_GROUP_NAME, project.name());
			projectMap.put(JOB_COUNT, project.jobCount());
			projectList.add(projectMap);
		}

		Map<String, Object> summary = new LinkedHashMap<>();
		summary.put(JOB_COUNT, counts.all());
		summary.put(ACTIVE_JOBS, counts.active());
		summary.put(PAUSED_JOBS, counts.paused());
		summary.put(ATTENTION_JOBS, counts.attention());
		summary.put(RUNNING_JOBS, counts.running());
		summary.put(PROJECTS, projectList);
		summary.put(HISTORY_UPDATED_AT, historyUpdatedAt);
		return new NounMetadata(summary, PixelDataType.MAP);
	}

	/**
	 * Orders the projects that have jobs by name ignoring case, the groups that
	 * name no project last, and then by group.
	 *
	 * @param a a project
	 * @param b another project
	 * @return below zero when a goes first, above zero when b does
	 */
	private static int compareProjects(JobProject a, JobProject b) {
		if ((a.name() == null) != (b.name() == null)) {
			return a.name() == null ? 1 : -1;
		}
		int byName = a.name() == null ? 0 : String.CASE_INSENSITIVE_ORDER.compare(a.name(), b.name());
		return byName != 0 ? byName : a.group().compareTo(b.group());
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Sums up every scheduled job: how many jobs there are (jobCount), how many \
				have a running schedule (activeJobs), a paused one (pausedJobs), need someone to look at \
				them (attentionJobs: the schedule stopped or missing, or the last run FAILED or an \
				ENDPOINT_ERROR) or have a run going (runningJobs); the projects that have jobs \
				(projects), each with its id (jobGroup), its name (jobGroupName, null for a group that \
				names no project) and its jobs (jobCount), by name; and when the run history last gained \
				a row (historyUpdatedAt), as an ISO instant or null. The Collaboration routines' jobs \
				and runs are left out of each.""").noKeys();
	}
}
