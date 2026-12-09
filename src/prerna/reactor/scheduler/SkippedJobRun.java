package prerna.reactor.scheduler;

import java.util.Date;

import org.quartz.CronExpression;

/**
 * The run times a job's schedule dropped at one moment, which SMSS_AUDIT_TRAIL
 * keeps as one row whose result is {@link JobRunResult#SKIPPED}. A schedule
 * drops the times that passed while it could not fire, and goes on from its
 * next time.
 *
 * @param jobId     the job's id
 * @param jobGroup  the job's group
 * @param dueAt     the first run time dropped, in epoch milliseconds
 * @param skippedAt when the times were dropped, in epoch milliseconds
 * @param count     how many run times were dropped, counted up to
 *                  {@link #MAX_COUNT}
 * @param reason    why they were dropped
 */
public record SkippedJobRun(String jobId, String jobGroup, long dueAt, long skippedAt, int count,
		JobRunSkipReason reason) {

	/** The most run times that are counted. */
	public static final int MAX_COUNT = 100_000;

	/**
	 * Counts the times of a schedule from one of its times through a later moment.
	 *
	 * @param schedule the cron schedule, in its time zone
	 * @param first    the first time to count, a time on the schedule
	 * @param last     the moment to count through
	 * @return how many times there are, up to {@link #MAX_COUNT}
	 */
	public static int count(CronExpression schedule, Date first, Date last) {
		int count = 0;
		Date time = first;
		while (time != null && !time.after(last) && count < MAX_COUNT) {
			count++;
			time = schedule.getNextValidTimeAfter(time);
		}
		return count;
	}
}
