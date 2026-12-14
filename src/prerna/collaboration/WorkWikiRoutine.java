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
package prerna.collaboration;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.om.Insight;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.util.Constants;

/**
 * Opt-in weekly knowledge-wiki maintenance routine: runs structural lint and log rotation on the owner's
 * {@code llm-wiki} bundle, checks active pages against the last 7 days of live Microsoft 365 email and
 * Teams messages for stale claims or contradictions, and keeps a concise maintenance summary, emailed only when the owner opts in.
 */
public final class WorkWikiRoutine {
	public static final String ID = "wiki-maintenance";
	/** AUTOMATION_ID of the maintenance runs in the scheduler database. */
	public static final String AUTOMATION_ID = "collaboration:" + ID;
	static final int LOOKBACK_DAYS = 7;

	static final WorkRoutine.Kind KIND = new WorkRoutine.Kind(ID, "WORK_WIKI_ROUTINE", "WorkRunWikiRoutine();",
			"Weekly notes maintenance", "wiki-maintenance.automation.json", "maintenance", "weekly notes maintenance",
			"maintenance report",
			Map.of("time", "08:00", "days", List.of("MON"), "timezone", "UTC", "preferences", "", "emailReport", false),
			WorkWikiRoutine::settings, WorkWikiRoutine::inputs, null);

	private WorkWikiRoutine() {
	}

	public static Map<String, Object> get(Insight insight) {
		return WorkRoutine.get(KIND, insight);
	}

	public static Map<String, Object> get(User user) {
		return WorkRoutine.get(KIND, user);
	}

	public static Map<String, Object> save(User user, Map<String, Object> changes) {
		return WorkRoutine.save(KIND, user, changes);
	}

	public static Map<String, Object> run(Insight insight) {
		return WorkRoutine.run(KIND, insight);
	}

	/** Run now's run, which runNow fires on the scheduler: on any day, and recorded as started by hand. */
	public static Map<String, Object> runManual(Insight insight) {
		return WorkRoutine.run(KIND, insight, null, true);
	}

	/** Starts wiki maintenance now, off the schedule, on the routine's own job. */
	public static void runNow(User user) {
		WorkRoutine.runNow(KIND, user, null, "WorkRunWikiRoutine(manual=[true]);");
	}

	static Map<String, Object> validate(Map<String, Object> input) {
		return WorkRoutine.validate(KIND, input);
	}

	private static void settings(Map<String, Object> input, Map<String, Object> config) {
		if (((List<?>) config.get("days")).size() != 1) {
			throw new IllegalArgumentException("Choose one day of the week for notes maintenance");
		}
		// the report is always kept in Routines; the email is the owner's choice
		Object email = input.getOrDefault("emailReport", false);
		if (!(email instanceof Boolean)) {
			throw new IllegalArgumentException("emailReport must be true or false");
		}
		config.put("emailReport", email);
	}

	private static Map<String, Object> inputs(Map<String, Object> row, Map<String, Object> config) {
		Map<String, Object> inputs = new LinkedHashMap<>();
		inputs.put("lookback_days", LOOKBACK_DAYS);
		inputs.put("brain_enabled", CollaborationUtils.brainEnabled());
		inputs.put("email_report", Boolean.TRUE.equals(config.get("emailReport")));
		Path skillDir = SkillProjects.resolveSkillDir(Constants.SKILL_COLLABORATION);
		Path scriptsDir = skillDir == null ? null : skillDir.resolve("references/wiki/scripts");
		inputs.put("wiki_scripts_dir",
				scriptsDir != null && Files.isDirectory(scriptsDir) ? scriptsDir.toAbsolutePath().toString() : "");
		return inputs;
	}
}
