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

import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.ValueUtils;

/**
 * What narrows a list of scheduled jobs, and so the run history of the jobs it
 * keeps: one job, one project, a search, a state, and how the jobs' last runs
 * ended. A part left null narrows nothing, and every part given must match.
 * {@link SchedulerDatabaseUtility} turns it into the conditions of its job and
 * run queries, so the database narrows the rows before it pages them.
 *
 * @param jobId         the id of the one job to keep
 * @param jobGroup      the group of the jobs to keep: the id of the project
 *                      they run for
 * @param search        text that the job's name, id, project id, project name
 *                      or one of its tags contains, ignoring case
 * @param searchGroups  the groups whose project's name contains the search,
 *                      among the groups of the jobs and of the runs; empty when
 *                      there is no search
 * @param status        the state the jobs are in
 * @param lastRunResult how the jobs' last runs ended
 */
public record ScheduledJobFilter(String jobId, String jobGroup, String search, Set<String> searchGroups,
		ScheduledJobStatus status, JobRunResult lastRunResult) {

	/** The filter that keeps every job. */
	public static final ScheduledJobFilter NONE = new ScheduledJobFilter(null, null, null, Set.of(), null, null);

	/**
	 * Keeps blank text out of the filter, as it narrows nothing, and the project
	 * groups out of a filter with no search.
	 */
	public ScheduledJobFilter {
		jobId = ValueUtils.trimToNull(jobId);
		jobGroup = ValueUtils.trimToNull(jobGroup);
		search = ValueUtils.trimToNull(search);
		searchGroups = search == null || searchGroups == null ? Set.of() : Set.copyOf(searchGroups);
	}

	/**
	 * Builds the filter for what a caller asked for. A search also keeps the jobs
	 * and runs of the projects whose name contains it, which the security database
	 * names, so those projects are found here, among the groups of the jobs and of
	 * the runs, the runs of deleted jobs too.
	 *
	 * @param jobId         the id of the one job to keep, or null
	 * @param jobGroup      the group of the jobs to keep, or null
	 * @param search        the text searched for, or null
	 * @param status        the state the jobs are in, or null
	 * @param lastRunResult how the jobs' last runs ended, or null
	 * @return the filter
	 * @throws Exception when the groups of the jobs and runs cannot be read
	 */
	public static ScheduledJobFilter of(String jobId, String jobGroup, String search, ScheduledJobStatus status,
			JobRunResult lastRunResult) throws Exception {
		String text = ValueUtils.trimToNull(search);
		Set<String> searchGroups = text == null ? Set.of() : findGroupsNamed(text);
		return new ScheduledJobFilter(jobId, jobGroup, text, searchGroups, status, lastRunResult);
	}

	/**
	 * Finds the groups of the jobs and of the runs whose project's name contains
	 * text, ignoring case.
	 *
	 * @param text the text
	 * @return the groups
	 * @throws Exception when the groups of the jobs and runs cannot be read
	 */
	private static Set<String> findGroupsNamed(String text) throws Exception {
		String lowerText = text.toLowerCase(Locale.ROOT);
		Map<String, String> names = SecurityProjectUtils
				.getProjectDisplayNamesByIds(SchedulerDatabaseUtility.retrieveJobAndRunGroups());
		Set<String> groups = new HashSet<>();
		for (Map.Entry<String, String> name : names.entrySet()) {
			if (name.getValue() != null && name.getValue().toLowerCase(Locale.ROOT).contains(lowerText)) {
				groups.add(name.getKey());
			}
		}
		return groups;
	}
}
