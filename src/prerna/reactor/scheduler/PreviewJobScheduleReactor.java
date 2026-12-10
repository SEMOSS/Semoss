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

import java.text.ParseException;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import org.quartz.CronExpression;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Gives the next times a cron expression runs a job, read as the scheduler
 * reads it, so a schedule can be checked before it is saved. It reads the time
 * zone as {@link ScheduleJobReactor#readCronTimeZone(String)} does, and saves
 * nothing.
 */
public class PreviewJobScheduleReactor extends AbstractReactor {

	private static final int DEFAULT_LIMIT = 5;
	private static final int MAX_LIMIT = 50;
	private static final String NEXT_RUNS = "nextRuns";

	public PreviewJobScheduleReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CRON_EXPRESSION.getKey(), ReactorKeysEnum.CRON_TZ.getKey(),
				ReactorKeysEnum.LIMIT.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String cronExpression = ValueUtils.requireNonBlank(this.keyValue.get(ReactorKeysEnum.CRON_EXPRESSION.getKey()),
				"Must provide a cron expression");
		String cronTz = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.CRON_TZ.getKey()));
		Integer limit = ValueUtils.parseNonNegativeWholeNumber(this.keyValue.get(ReactorKeysEnum.LIMIT.getKey()),
				"limit");

		CronExpression schedule;
		try {
			schedule = new CronExpression(cronExpression);
		} catch (ParseException e) {
			throw new IllegalArgumentException("Must provide a valid cron expression: " + e.getMessage());
		}
		// with no time zone, the schedule is read in the one ScheduleJob saves a job
		// with
		TimeZone timeZone = ScheduleJobReactor.readCronTimeZone(cronTz);
		schedule.setTimeZone(timeZone);

		// a schedule that ends, such as one for a
		// single year, gives the runs it has left
		int runs = Math.min(limit != null ? limit : DEFAULT_LIMIT, MAX_LIMIT);
		List<String> nextRuns = new ArrayList<>();
		Date next = schedule.getNextValidTimeAfter(new Date());
		while (next != null && nextRuns.size() < runs) {
			nextRuns.add(DateTimeFormatter.ISO_INSTANT.format(next.toInstant()));
			next = schedule.getNextValidTimeAfter(next);
		}

		Map<String, Object> preview = new HashMap<>();
		preview.put(ReactorKeysEnum.CRON_EXPRESSION.getKey(), cronExpression);
		preview.put(ReactorKeysEnum.CRON_TZ.getKey(), timeZone.getID());
		preview.put(NEXT_RUNS, nextRuns);
		return new NounMetadata(preview, PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Gives the next times a cron expression runs a job, so a schedule can be checked before it \
				is saved. Saves nothing.""").key(ReactorKeysEnum.CRON_EXPRESSION, """
				The schedule, as a Quartz cron expression such as 0 0 8 ? * MON (seconds first; day of \
				week 1-7 or SUN-SAT, with 1 as Sunday)""").key(ReactorKeysEnum.CRON_TZ, """
				The time zone the cron expression is read in, such as America/New_York; left out, the \
				platform's default time zone""")
				.key(ReactorKeysEnum.LIMIT,
						key -> key.type(Integer.class).description(
								"The most run times to give, up to " + MAX_LIMIT + "; left out, " + DEFAULT_LIMIT))
				.output(Map.class, """
						The cron expression, the id of the time zone it was read in (cronTz), and nextRuns, \
						the next run times as ISO instants, soonest first""");
	}
}
