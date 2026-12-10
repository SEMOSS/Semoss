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

import java.util.Map;

import org.javatuples.Pair;
import org.quartz.JobDataMap;

import prerna.auth.User;
import prerna.rpa.config.JobConfigKeys;
import prerna.util.ValueUtils;

/**
 * The user who asked for a run of a scheduled job, such as by running it now.
 * The run's one-time trigger carries the user to the run, which keeps them in
 * SMSS_AUDIT_TRAIL.REQUESTED_BY and REQUESTED_BY_TYPE.
 *
 * @param userId   the id of the login the user asked with
 * @param userType the login type of that login, such as {@code NATIVE}
 */
public record JobRunRequester(String userId, String userType) {

	/**
	 * Gives the user as the requester of a run, by their primary login.
	 *
	 * @param user the signed in user asking for the run
	 * @return the requester
	 */
	public static JobRunRequester of(User user) {
		Pair<String, String> login = User.getPrimaryUserIdAndTypePair(user);
		return new JobRunRequester(login.getValue0(), login.getValue1());
	}

	/**
	 * Reads who asked for a run from the run's job data.
	 *
	 * @param data the run's job data, with its trigger's own merged in
	 * @return the requester, or null for a run no user asked for
	 */
	public static JobRunRequester read(JobDataMap data) {
		String userId = ValueUtils.trimToNull(data.get(JobConfigKeys.RUN_REQUESTED_BY));
		if (userId == null) {
			return null;
		}
		return new JobRunRequester(userId, ValueUtils.trimToNull(data.get(JobConfigKeys.RUN_REQUESTED_BY_TYPE)));
	}

	/**
	 * Gives the job data a one-time run carries so that it is recorded as asked for
	 * by this user.
	 *
	 * @return the job data for the run's trigger
	 */
	public JobDataMap jobData() {
		return new JobDataMap(
				Map.of(JobConfigKeys.RUN_REQUESTED_BY, userId, JobConfigKeys.RUN_REQUESTED_BY_TYPE, userType));
	}
}
