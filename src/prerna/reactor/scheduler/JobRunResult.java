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

/**
 * How a run of a scheduled job ended, as SMSS_AUDIT_TRAIL.EXECUTION_RESULT
 * holds it. The scheduler endpoint is what runs a job's pixel, so a run can end
 * without its pixel ever running, and a run that was due can never start.
 */
public enum JobRunResult {

	/** The pixel ran and none of its steps failed. */
	SUCCESS,

	/** The pixel ran and one of its steps failed. */
	FAILED,

	/**
	 * The pixel did not run: the scheduler endpoint is not defined, could not be
	 * reached, or answered without running it. The scheduler's setup is what to
	 * look at, and the job's pixel is not.
	 */
	ENDPOINT_ERROR,

	/**
	 * The run never started: its job's schedule dropped it, as a
	 * {@link SkippedJobRun} tells.
	 */
	SKIPPED;

	/** The status of a scheduler endpoint that gave no answer. */
	public static final int NO_ANSWER = -1;

	/**
	 * Reads how a run ended from the scheduler endpoint's answer. The endpoint
	 * answers with success and the pixel's steps once the pixel has run, so any
	 * other answer, such as an error status or a response that lists no steps, is a
	 * run whose pixel did not run.
	 *
	 * @param status the HTTP status the endpoint answered with, or
	 *               {@link #NO_ANSWER}
	 * @param steps  what the endpoint's response says the pixel did
	 * @return how the run ended
	 */
	public static JobRunResult of(int status, JobRunSteps steps) {
		boolean pixelRan = status >= 200 && status < 300 && steps.stepCount() != null;
		if (!pixelRan) {
			return ENDPOINT_ERROR;
		}
		return steps.succeeded() ? SUCCESS : FAILED;
	}

	/**
	 * Reads a result as SMSS_AUDIT_TRAIL.EXECUTION_RESULT holds it.
	 *
	 * @param value the stored value
	 * @return the result, or null when the value names none
	 */
	public static JobRunResult read(String value) {
		for (JobRunResult result : values()) {
			if (result.name().equals(value)) {
				return result;
			}
		}
		return null;
	}
}
