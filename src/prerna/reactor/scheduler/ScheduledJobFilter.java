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
