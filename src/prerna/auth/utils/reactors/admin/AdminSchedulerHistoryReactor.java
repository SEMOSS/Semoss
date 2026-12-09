package prerna.auth.utils.reactors.admin;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.scheduler.JobRunResult;
import prerna.reactor.scheduler.ScheduledJobFilter;
import prerna.reactor.scheduler.ScheduledJobStatus;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Lists one page of the run history of every scheduled job, newest first, for
 * the scheduler page: the runs, and the run times schedules dropped, of the
 * jobs that exist and of deleted jobs, narrowed by a search, a project, a job
 * state, how the rows ended and a window of time. A row of a deleted job keeps
 * the job's name and group from when it was written. The Collaboration
 * routines' rows are left out. The database narrows, orders and pages the rows,
 * so the page never reads a row it does not show; see
 * {@link SchedulerDatabaseUtility#retrieveRunPage}.
 */
public class AdminSchedulerHistoryReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminSchedulerHistoryReactor.class);

	// the state the rows' jobs are in, how the rows ended, and how far back they
	// started
	private static final String JOB_STATUS = "jobStatus";
	private static final String RESULT = "result";
	private static final String WINDOW = "window";

	// keys of the answer
	private static final String RUNS = "runs";
	private static final String HAS_MORE = "hasMore";

	private static final int DEFAULT_LIMIT = 50;
	private static final int MAX_LIMIT = 500;

	public AdminSchedulerHistoryReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.SEARCH.getKey(), ReactorKeysEnum.JOB_GROUP.getKey(),
				ReactorKeysEnum.JOB_ID.getKey(), JOB_STATUS, RESULT, WINDOW, ReactorKeysEnum.LIMIT.getKey(),
				ReactorKeysEnum.OFFSET.getKey() };
	}

	@Override
	public NounMetadata execute() {
		if (Utility.schedulerForceDisable()) {
			throw new IllegalArgumentException("Scheduler is not enabled");
		}
		organizeKeys();

		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException("User must be an admin to read the run history of every job");
		}

		String jobStatusValue = ValueUtils.trimToNull(this.keyValue.get(JOB_STATUS));
		ScheduledJobStatus jobStatus = ScheduledJobStatus.read(jobStatusValue);
		if (jobStatusValue != null && jobStatus == null) {
			throw new IllegalArgumentException("Unknown job status '" + jobStatusValue + "'");
		}
		String resultValue = ValueUtils.trimToNull(this.keyValue.get(RESULT));
		JobRunResult result = JobRunResult.read(resultValue);
		if (resultValue != null && result == null) {
			throw new IllegalArgumentException("Unknown run result '" + resultValue + "'");
		}
		Integer limit = ValueUtils.parseNonNegativeWholeNumber(this.keyValue.get(ReactorKeysEnum.LIMIT.getKey()),
				"limit");
		if (limit != null && (limit < 1 || limit > MAX_LIMIT)) {
			throw new IllegalArgumentException("The limit must be from 1 to " + MAX_LIMIT);
		}
		int pageSize = limit == null ? DEFAULT_LIMIT : limit;
		Integer offset = ValueUtils.parseNonNegativeWholeNumber(this.keyValue.get(ReactorKeysEnum.OFFSET.getKey()),
				"offset");
		// the rows that started in the window, read as the stats read it
		String windowValue = ValueUtils.trimToNull(this.keyValue.get(WINDOW));
		Instant since = windowValue == null ? null
				: Instant.now().minus(AdminSchedulerStatsReactor.parseWindow(windowValue));

		List<Map<String, Object>> rows;
		try {
			ScheduledJobFilter filter = ScheduledJobFilter.of(this.keyValue.get(ReactorKeysEnum.JOB_ID.getKey()),
					this.keyValue.get(ReactorKeysEnum.JOB_GROUP.getKey()),
					this.keyValue.get(ReactorKeysEnum.SEARCH.getKey()), jobStatus, null);
			// one row past the page tells whether rows follow it
			rows = SchedulerDatabaseUtility.retrieveRunPage(filter, result, since, pageSize + 1L,
					offset == null ? 0 : offset);
		} catch (Exception e) {
			classLogger.error("Failed to read the run history: {}", e.getMessage(), e);
			throw new IllegalArgumentException("The run history could not be read", e);
		}

		Map<String, Object> page = new LinkedHashMap<>();
		page.put(RUNS, rows.size() > pageSize ? rows.subList(0, pageSize) : rows);
		page.put(HAS_MORE, rows.size() > pageSize);
		return new NounMetadata(page, PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Lists one page of the run history of every scheduled job, newest first: the \
				runs, and the run times schedules dropped (result SKIPPED), of the jobs that exist and \
				of deleted jobs, narrowed by a search, a project, a job state, how the rows ended and a \
				window of time. Gives the rows (runs), each with its job (jobId, jobName, jobGroup) and \
				whether the job is deleted (jobDeleted), when it was due, started and ended (dueAt, \
				startedAt, endedAt, ISO instants), how long it took (durationMs), how it ended \
				(result), what started it (trigger) and who asked for it (requesterId, requesterType), \
				what its pixel's steps did (stepCount, failedStepCount, errorMessage), the run times \
				dropped and why (skippedCount, skipReason) and what it returned (output); and whether \
				rows follow the page (hasMore). A row of a job that exists gives the job's name and \
				group now; a row of a deleted job gives the name and group the row keeps from when it \
				was written, and a null name when the row keeps none. The Collaboration routines' rows \
				are left out.""").key(ReactorKeysEnum.SEARCH.getKey(), """
				Keeps the rows whose job's name, id, group or project name, or for a job that exists \
				one of its tags, contains this text, ignoring case. A row of a deleted job is matched \
				by the name and group it keeps.""").key(ReactorKeysEnum.JOB_GROUP.getKey(), """
				Keeps the rows whose jobGroup is this group: the id of the project the job runs for \
				now, or for a deleted job the group the row keeps.""").key(ReactorKeysEnum.JOB_ID.getKey(), """
				Keeps the rows of the job with this id, deleted or not.""").key(JOB_STATUS, """
				Keeps the rows of the jobs in a state now: ACTIVE, PAUSED, ATTENTION (the \
				schedule stopped or missing, or the last run FAILED or an ENDPOINT_ERROR) or \
				RUNNING. A deleted job is in no state, so its rows are left out.""").key(RESULT, """
				Keeps the rows that ended so: SUCCESS, FAILED, ENDPOINT_ERROR or SKIPPED.""").key(WINDOW, """
				Keeps the rows that started within this much time before now, written as \
				<number><unit> with unit s (seconds), m (minutes), h (hours) or d (days), such \
				as 24h. Leave it out for every row.""").key(ReactorKeysEnum.LIMIT.getKey(), """
				The most rows to give, from 1 to 500. Defaults to 50.""").key(ReactorKeysEnum.OFFSET.getKey(), """
				The rows to skip before the page. Defaults to 0.""");
	}
}
