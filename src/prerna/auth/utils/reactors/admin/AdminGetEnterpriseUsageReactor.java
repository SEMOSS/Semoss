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
package prerna.auth.utils.reactors.admin;

import prerna.auth.utils.EnterpriseUsageUtils;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Admin-only, bounded usage analytics. All SQL is owned by the server. */
public class AdminGetEnterpriseUsageReactor extends AbstractReactor {

	public AdminGetEnterpriseUsageReactor() {
		this.keysToGet = new String[] { "source", "view", "startDate", "endDate", "user", "app", "model", "engine",
				"dimension", "limit", "offset" };
	}

	@Override
	public NounMetadata execute() {
		if (SecurityAdminUtils.getInstance(this.insight.getUser()) == null) {
			throw new IllegalArgumentException("User must be an admin to perform this function");
		}
		organizeKeys();
		var source = EnterpriseUsageUtils.option(EnterpriseUsageUtils.Source.class, keyValue.get("source"));
		var view = EnterpriseUsageUtils.option(EnterpriseUsageUtils.View.class, keyValue.get("view"));
		int limit = EnterpriseUsageUtils.boundedInteger(keyValue.get("limit"), 25, 1, EnterpriseUsageUtils.MAX_LIMIT);
		// The highest offset leaves room to add the largest limit without passing
		// Integer.MAX_VALUE
		int offset = EnterpriseUsageUtils.boundedInteger(keyValue.get("offset"), 0, 0,
				Integer.MAX_VALUE - EnterpriseUsageUtils.MAX_LIMIT);
		return new NounMetadata(EnterpriseUsageUtils.report(source, view, keyValue.get("startDate"),
				keyValue.get("endDate"), keyValue.get("user"), keyValue.get("app"),
				keyValue.getOrDefault("engine", keyValue.get("model")), keyValue.get("dimension"), limit, offset),
				PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Admin Only: Enterprise usage summary, daily trends, latency, feedback, rankings, or paginated metadata from model/activity logs, or a summary and paginated metadata of the audit trail's access changes, denied requests and usage limit changes. Model summaries, trends and rankings include their cost in millionths of a dollar, recorded and estimated; user rankings include the login type of an id that used only one; log rows include their user's login type; model log rows include their token parts, cost and whom the call was billed to. Dates are inclusive; filters match name/ID fragments or =exact IDs. No SQL input is accepted.")
				.key("app",
						"Filters to apps whose id or name contains this text, or to the exact app id given after a leading =. Audit logs match the app id only.")
				.key("dimension",
						"What the ranking view groups model usage by: user, app or model. Used by the ranking view only.")
				.key("engine",
						"Filters to engines whose id or name contains this text, or to the exact engine id given after a leading =.")
				.key("limit", key -> key.type(Integer.class))
				.key("model", "The engine filter, used when engine is not given. It matches the same way engine does.")
				.key("offset", key -> key.type(Integer.class))
				.key("source", "Which logs to read: model, activity or audit.")
				.key("user",
						"Filters to users whose id or name contains this text, or to the exact user id given after a leading =. Audit logs match the acting or the affected user.")
				.key("view",
						"The report to return: summary, trend, latency, feedback, ranking or logs. The activity source supports summary, trend and logs, and the audit source supports summary and logs.");
	}
}
