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
package prerna.reactor.playwright;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Returns the variables of a recording of a project: its title and description,
 * and the label and text of every step that types a value. The user must be
 * able to view the project.
 */
public class GetPlaywrightScriptVariablesReactor extends AbstractReactor {

	private final static String SCRIPT_KEY = "Script";

	public GetPlaywrightScriptVariablesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), SCRIPT_KEY };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		String projectId = this.keyValue.get(this.keysToGet[0]);
		String fileName = this.keyValue.get(this.keysToGet[1]);
		if (projectId == null || (projectId = projectId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must input a project id");
		}
		if (!SecurityProjectUtils.userCanViewProject(this.insight.getUser(), projectId)) {
			throw new IllegalArgumentException(
					"Project does not exist or user does not have access to view the project");
		}

		if (fileName == null || fileName.trim().isEmpty()) {
			throw new IllegalArgumentException("File name cannot be null or empty");
		}

		if (!fileName.toLowerCase().endsWith(".json")) {
			fileName += ".json";
		}

		File scriptFile = PlaywrightUtility.resolveRecordingPath(projectId, fileName).toFile();

		if (!scriptFile.exists()) {
			throw new IllegalArgumentException("Script file not found: " + fileName + " in recordings folder");
		}

		List<VariableRecord> variables = new ArrayList<>();

		StepsEnvelope recording = PlaywrightUtility.loadStepsFromFile(projectId, fileName);
		if (recording == null) {
			throw new IllegalArgumentException("Script file is empty: " + fileName);
		}

		RecordingMeta meta = recording.meta();
		if (meta != null) {
			if (meta.title() != null && !meta.title().isEmpty()) {
				variables.add(new VariableRecord("title", meta.title()));
			}
			if (meta.description() != null && !meta.description().isEmpty()) {
				variables.add(new VariableRecord("description", meta.description()));
			}
		}

		// the steps are kept by tab, and in a tab by page
		if (recording.steps() != null) {
			for (List<List<PlaywrightStep>> pages : recording.steps().values()) {
				for (List<PlaywrightStep> page : pages) {
					for (PlaywrightStep step : page) {
						if (step.type() == PlaywrightStepType.TYPE && !ValueUtils.isBlank(step.label())
								&& step.text() != null) {
							variables.add(new VariableRecord(step.label(), step.text(), step.isPassword()));
						}
					}
				}
			}
		}

		return new NounMetadata(variables, PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Extracts variables (TYPE steps) from a Playwright script JSON file, returning them as a list of VariableRecord objects.")
				.key(SCRIPT_KEY, "The name of the JSON file (e.g., 'script-1.json') located in the recordings folder.");
	}
}