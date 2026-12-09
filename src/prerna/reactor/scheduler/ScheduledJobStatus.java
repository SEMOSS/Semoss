package prerna.reactor.scheduler;

/**
 * A state a list of scheduled jobs, or the run history of the jobs, is narrowed
 * to: the job's schedule is running or paused, the job needs someone to look at
 * it, or a run of it is going. These are the states the scheduler page counts
 * and lists the jobs by.
 */
public enum ScheduledJobStatus {

	/**
	 * The job's schedule is running it: its cron trigger is neither paused nor
	 * stopped.
	 */
	ACTIVE,

	/** The job's schedule is paused, a run of it going or not. */
	PAUSED,

	/**
	 * The job needs someone to look at it: the scheduler stopped its schedule or
	 * holds none for it, or its last run failed or never reached its pixel.
	 */
	ATTENTION,

	/** A run of the job is going. */
	RUNNING;

	/**
	 * Reads a status as a caller names it.
	 *
	 * @param value the status's name, such as ACTIVE
	 * @return the status, or null when the value names none
	 */
	public static ScheduledJobStatus read(String value) {
		for (ScheduledJobStatus status : values()) {
			if (status.name().equals(value)) {
				return status;
			}
		}
		return null;
	}
}
