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
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Writes a copy of a recording of a project in which the steps with the given
 * labels type new values, and returns the name of the copy. The user must be
 * able to edit the project.
 */
public class UpdatePlaywrightScriptVariablesReactor extends AbstractReactor {

	private final static String SCRIPT_KEY = "Script";
	private final static String VARIABLES_KEY = "Variables";
	private final static String OUTPUT_SCRIPT_KEY = "OutputScript";

	public UpdatePlaywrightScriptVariablesReactor() {
		this.keysToGet = new String[] { SCRIPT_KEY, VARIABLES_KEY, OUTPUT_SCRIPT_KEY,
				ReactorKeysEnum.PROJECT.getKey() };
		this.keyRequired = new int[] { 1, 1, 0, 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		String fileName = this.keyValue.get(SCRIPT_KEY);
		String outputFileName = this.keyValue.get(OUTPUT_SCRIPT_KEY);
		// Get the variables map from the noun store
		Map<String, Object> variablesToUpdate = getVariablesMap();
		String projectId = this.keyValue.get(ReactorKeysEnum.PROJECT.getKey());
		if (projectId == null || (projectId = projectId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must input a project id");
		}
		if (!SecurityProjectUtils.userCanEditProject(this.insight.getUser(), projectId)) {
			throw new IllegalArgumentException(
					"Project does not exist or user does not have access to edit the project");
		}

		if (fileName == null || fileName.trim().isEmpty()) {
			throw new IllegalArgumentException("Script file name cannot be null or empty");
		}

		if (variablesToUpdate == null || variablesToUpdate.isEmpty()) {
			throw new IllegalArgumentException("Variables map cannot be null or empty");
		}

		if (!fileName.toLowerCase().endsWith(".json")) {
			fileName += ".json";
		}

		if (outputFileName == null || outputFileName.trim().isEmpty()) {
			String baseName = fileName.substring(0, fileName.lastIndexOf('.'));
			outputFileName = baseName + "-updated.json";
		} else if (!outputFileName.toLowerCase().endsWith(".json")) {
			outputFileName += ".json";
		}

		Path inputPath = PlaywrightUtility.resolveRecordingPath(projectId, fileName);
		Path outputPath = PlaywrightUtility.resolveRecordingPath(projectId, outputFileName);

		File inputFile = inputPath.toFile();

		if (!inputFile.exists()) {
			throw new IllegalArgumentException("Script file not found: " + fileName + " in recordings folder");
		}

		StepsEnvelope recording = PlaywrightUtility.loadStepsFromFile(projectId, fileName);
		if (recording == null) {
			throw new IllegalArgumentException("Script file is empty: " + fileName);
		}

		// the steps are kept by tab, and in a tab by page
		if (recording.steps() != null) {
			for (List<List<PlaywrightStep>> pages : recording.steps().values()) {
				for (List<PlaywrightStep> page : pages) {
					page.replaceAll(step -> withNewText(step, variablesToUpdate));
				}
			}
		}

		// Write the updated recording to the output file
		try {
			PlaywrightUtility.writeStepsEnvelope(outputPath.toFile(), recording);
		} catch (IOException e) {
			throw new IllegalArgumentException("Error writing script file: " + outputFileName, e);
		}
		PlaywrightUtility.pushRecordings(projectId);

		// Return the name of the new JSON file
		return new NounMetadata(outputFileName, PixelDataType.CONST_STRING);
	}

	/**
	 * Gives a step the new value for its label.
	 *
	 * @param step      the step
	 * @param variables the new values by label
	 * @return a copy of the step that types the new value, or the step itself when
	 *         it types nothing or its label has no new value
	 */
	private static PlaywrightStep withNewText(PlaywrightStep step, Map<String, Object> variables) {
		if (step.type() != PlaywrightStepType.TYPE || ValueUtils.isBlank(step.label())
				|| !variables.containsKey(step.label())) {
			return step;
		}
		return new PlaywrightStep(step, ValueUtils.toStringOrNull(variables.get(step.label())));
	}

	/**
	 * Returns the new values from the Variables key. Several maps are joined into
	 * one.
	 *
	 * @return the value of each variable by its label, or null when no map is given
	 */
	private Map<String, Object> getVariablesMap() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(VARIABLES_KEY);
		Map<String, Object> output = new HashMap<>();
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				for (int i = 0; i < mapInputs.size(); i++) {
					output.putAll(ValueUtils.toStringKeyMap(mapInputs.get(i).getValue()));
				}
				return output;
			}
		}
		return null;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Update TYPE elements in a Playwright script JSON file with new values and save as a new file in the recordings folder")
				.key(SCRIPT_KEY,
						"The name of the original JSON file (e.g., 'script-1.json') located in the recordings folder")
				.key(VARIABLES_KEY,
						"Map containing the label-value pairs to update in the script (e.g., {\"username\": \"newUser\", \"password\": \"newPass\"})")
				.key(OUTPUT_SCRIPT_KEY,
						"The name of the new JSON file to save (e.g., 'script-1-updated.json'). If not provided, will append '-updated' to the original filename");
	}
}