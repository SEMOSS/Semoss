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
package prerna.auth.utils;

import java.util.List;

import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.ModelUsageLimitRule.Counts;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.access.ModelUsageLimitRule.Window;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * Makes and saves the daily model usage limits the tests give people and teams.
 */
final class UnitTestUsageLimits {

	private UnitTestUsageLimits() {

	}

	/**
	 * Makes a limit on tokens that each person has to themselves.
	 *
	 * @param amount the tokens each person may use in a day
	 * @return the limit
	 */
	static ModelUsageLimit tokensADay(long amount) {
		return aDay(Metric.TOKENS, amount, Counts.EACH_PERSON);
	}

	/**
	 * Makes a limit on tokens that everyone it covers uses up together.
	 *
	 * @param amount the tokens they may use in a day
	 * @return the limit
	 */
	static ModelUsageLimit sharedTokensADay(long amount) {
		return aDay(Metric.TOKENS, amount, Counts.SHARED);
	}

	/**
	 * Makes a limit on cost that each person has to themselves.
	 *
	 * @param micros the cost each person may reach in a day, in millionths of the
	 *               currency
	 * @return the limit
	 */
	static ModelUsageLimit costADay(long micros) {
		return aDay(Metric.COST, micros, Counts.EACH_PERSON);
	}

	/**
	 * Saves a limit directly, without checking who may set it.
	 *
	 * @param key   the model and the person, team or app the limit is for
	 * @param limit the limit
	 * @throws Exception when the limit cannot be saved
	 */
	static void saveLimit(ModelUsageLimitKey key, ModelUsageLimit limit) throws Exception {
		QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
			SecurityModelUsageLimitUtils.setLimit(connection, key, limit, null);
			return null;
		});
	}

	private static ModelUsageLimit aDay(Metric metric, long amount, Counts counts) {
		return ModelUsageLimit.of(List.of(new ModelUsageLimitRule(metric, amount, Window.DAY, counts)));
	}
}
