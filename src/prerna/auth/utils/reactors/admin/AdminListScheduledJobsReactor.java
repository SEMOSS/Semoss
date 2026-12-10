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

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.scheduler.JobRunResult;
import prerna.reactor.scheduler.ScheduledJobFilter;
import prerna.reactor.scheduler.ScheduledJobOrder;
import prerna.reactor.scheduler.ScheduledJobStatus;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Lists one page of every scheduled job, for the scheduler page: the jobs a
 * search, a project and a status keep, in an order. The database narrows,
 * orders and pages the jobs, and counts the jobs the filters keep, so the page
 * never reads a job it does not show. The Collaboration routines' jobs are left
 * out.
 */
public class AdminListScheduledJobsReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminListScheduledJobsReactor.class);

	// the state the jobs are in or how their last runs ended, and what they are
	// ordered by
	private static final String STATUS = "status";
	private static final String ORDER_BY = "orderBy";

	// keys of the answer, and the key that gives a job its project's name
	private static final String JOBS = "jobs";
	private static final String TOTAL = "total";
	private static final String JOB_GROUP_NAME = "jobGroupName";

	private static final int DEFAULT_LIMIT = 50;
	private static final int MAX_LIMIT = 500;

	public AdminListScheduledJobsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.SEARCH.getKey(), ReactorKeysEnum.JOB_GROUP.getKey(),
				ReactorKeysEnum.JOB_ID.getKey(), STATUS, ORDER_BY, ReactorKeysEnum.SORT.getKey(),
				ReactorKeysEnum.LIMIT.getKey(), ReactorKeysEnum.OFFSET.getKey() };
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}
		organizeKeys();

		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException("User must be an admin to list every scheduled job");
		}

		// a status is a job state or how the jobs' last runs ended; a last run is
		// never one a schedule dropped
		String status = ValueUtils.trimToNull(this.keyValue.get(STATUS));
		ScheduledJobStatus jobStatus = ScheduledJobStatus.read(status);
		JobRunResult lastRunResult = jobStatus == null ? JobRunResult.read(status) : null;
		if (status != null && jobStatus == null && (lastRunResult == null || lastRunResult == JobRunResult.SKIPPED)) {
			throw new IllegalArgumentException("Unknown job status '" + status + "'");
		}
		String orderBy = ValueUtils.trimToNull(this.keyValue.get(ORDER_BY));
		ScheduledJobOrder.Sort sort = ScheduledJobOrder.Sort.read(orderBy);
		if (orderBy != null && sort == null) {
			throw new IllegalArgumentException("Unknown job order '" + orderBy + "'");
		}
		boolean descending = "desc".equalsIgnoreCase(this.keyValue.get(ReactorKeysEnum.SORT.getKey()));
		Integer limit = ValueUtils.parseNonNegativeWholeNumber(this.keyValue.get(ReactorKeysEnum.LIMIT.getKey()),
				"limit");
		if (limit != null && (limit < 1 || limit > MAX_LIMIT)) {
			throw new IllegalArgumentException("The limit must be from 1 to " + MAX_LIMIT);
		}
		Integer offset = ValueUtils.parseNonNegativeWholeNumber(this.keyValue.get(ReactorKeysEnum.OFFSET.getKey()),
				"offset");

		List<Map<String, String>> jobs;
		long total;
		try {
			ScheduledJobFilter filter = ScheduledJobFilter.of(this.keyValue.get(ReactorKeysEnum.JOB_ID.getKey()),
					this.keyValue.get(ReactorKeysEnum.JOB_GROUP.getKey()),
					this.keyValue.get(ReactorKeysEnum.SEARCH.getKey()), jobStatus, lastRunResult);
			jobs = SchedulerDatabaseUtility.retrieveJobPage(filter, new ScheduledJobOrder(sort, descending),
					limit == null ? DEFAULT_LIMIT : limit, offset == null ? 0 : offset);
			total = SchedulerDatabaseUtility.countJobs(filter);
		} catch (Exception e) {
			classLogger.error("Failed to list scheduled jobs: {}", e.getMessage(), e);
			throw new IllegalArgumentException("The scheduled jobs could not be read", e);
		}
		addJobGroupNames(jobs);

		Map<String, Object> page = new LinkedHashMap<>();
		page.put(JOBS, jobs);
		page.put(TOTAL, total);
		return new NounMetadata(page, PixelDataType.MAP);
	}

	/**
	 * Gives each job the name of the project its group names, read in one lookup. A
	 * job whose group names no project, such as the default group, is given none.
	 *
	 * @param jobs the jobs, each given its project's name in place
	 */
	private static void addJobGroupNames(List<Map<String, String>> jobs) {
		Set<String> groups = new HashSet<>();
		for (Map<String, String> job : jobs) {
			String group = ValueUtils.trimToNull(job.get(ReactorKeysEnum.JOB_GROUP.getKey()));
			if (group != null) {
				groups.add(group);
			}
		}
		Map<String, String> names = SecurityProjectUtils.getProjectDisplayNamesByIds(groups);
		for (Map<String, String> job : jobs) {
			String name = names.get(ValueUtils.trimToNull(job.get(ReactorKeysEnum.JOB_GROUP.getKey())));
			if (name != null) {
				job.put(JOB_GROUP_NAME, name);
			}
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Lists one page of every scheduled job: the jobs a search, a project and a \
				status keep, in an order. Gives the page's jobs (jobs), each as ListAllJobs gives a job, \
				with its overlap setting (overlap) and wait limit in minutes (maxWaitMinutes, null for no \
				limit), and how many jobs the filters keep (total). The Collaboration routines' jobs are left \
				out.""").key(ReactorKeysEnum.SEARCH.getKey(), """
				Keeps the jobs whose name, id, project id, project name or one of whose tags contains \
				this text, ignoring case.""").key(ReactorKeysEnum.JOB_GROUP.getKey(), """
				Keeps the jobs of this group: the id of the project they run for.""")
				.key(ReactorKeysEnum.JOB_ID.getKey(), """
						Keeps the job with this id, to read one job.""").key(STATUS, """
						Keeps the jobs in a state, ACTIVE, PAUSED, ATTENTION (the schedule stopped or \
						missing, or the last run FAILED or an ENDPOINT_ERROR) or RUNNING, or the jobs \
						whose last run ended SUCCESS, FAILED or ENDPOINT_ERROR.""").key(ORDER_BY, """
						What orders the jobs: NAME (the default), LAST_RUN or NEXT_RUN. Jobs with the \
						same value go by name, and a job with no time comes last either way.""")
				.key(ReactorKeysEnum.SORT.getKey(), """
						The order's direction: asc (the default) or desc.""").key(ReactorKeysEnum.LIMIT.getKey(), """
						The most jobs to give, from 1 to 500. Defaults to 50.""")
				.key(ReactorKeysEnum.OFFSET.getKey(), """
						The jobs to skip before the page. Defaults to 0.""");
	}
}
