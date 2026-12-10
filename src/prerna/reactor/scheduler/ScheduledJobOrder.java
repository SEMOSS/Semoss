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

import java.util.Objects;

/**
 * How a list of scheduled jobs is ordered: by name, by when the jobs last ran
 * or by when they run next, either way. Jobs with the same value go by name and
 * then id, so the order is the same on every read and pages never share or skip
 * a job. A job with no time to order by, one that has not run or whose schedule
 * is not running, comes after the jobs that have one, either way.
 *
 * @param sort       what the jobs are ordered by
 * @param descending whether the order runs from the last value to the first
 */
public record ScheduledJobOrder(Sort sort, boolean descending) {

	/** Jobs by name, A to Z. */
	public static final ScheduledJobOrder BY_NAME = new ScheduledJobOrder(Sort.NAME, false);

	/** What a list of jobs is ordered by. */
	public enum Sort {

		/** The job's name, ignoring case. */
		NAME,

		/** When the job's last run started. */
		LAST_RUN,

		/** When the job's schedule runs it next. */
		NEXT_RUN;

		/**
		 * Reads what a caller orders the jobs by.
		 *
		 * @param value the sort's name, such as LAST_RUN
		 * @return the sort, or null when the value names none
		 */
		public static Sort read(String value) {
			for (Sort sort : values()) {
				if (sort.name().equals(value)) {
					return sort;
				}
			}
			return null;
		}
	}

	/**
	 * Orders the jobs by name when no sort is given.
	 */
	public ScheduledJobOrder {
		sort = Objects.requireNonNullElse(sort, Sort.NAME);
	}
}
