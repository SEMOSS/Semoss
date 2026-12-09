package prerna.reactor.scheduler;

/**
 * Why a job's schedule dropped run times, as SMSS_AUDIT_TRAIL.SKIP_REASON holds
 * it.
 */
public enum JobRunSkipReason {

	/**
	 * An earlier run of the job was still going when the first of the times was
	 * due.
	 */
	LAST_RUN_GOING,

	/**
	 * The job's schedule was paused, and the times passed before it was resumed.
	 */
	SCHEDULE_PAUSED,

	/**
	 * The scheduler was not there to start the runs: it was stopped, or every one
	 * of its threads was busy with other jobs.
	 */
	SCHEDULER_UNAVAILABLE
}
