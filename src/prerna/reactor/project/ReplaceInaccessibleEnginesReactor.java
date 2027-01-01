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
package prerna.reactor.project;

import java.io.File;
import java.nio.charset.CharacterCodingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * Replaces engine ids in the code and settings files of a project's assets
 * folder, following a map from each id to the id that takes its place. Returns
 * under "success", for each replaced id, the files it was found in and the name
 * of the new engine, under "failed" the ids that are in none of the files, and
 * under "skipped" the files that are not UTF-8 text, which are left as they
 * are. The changed files are pushed to cloud storage. The user must be able to
 * edit the project.
 */
public class ReplaceInaccessibleEnginesReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ReplaceInaccessibleEnginesReactor.class);

	// list of file extensions where UUIDs need to be replaced
	private static final String[] DEPENDENCIES_FILE_EXTENSIONS = { ".js", ".jsx", ".java", ".env", ".py", ".ts", ".tsx",
			".json" };

	public ReplaceInaccessibleEnginesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.MAP.getKey() };
		this.keyRequired = new int[] { 1, 0, 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		String projectId = this.keyValue.get(this.keysToGet[0]);
		if (!SecurityProjectUtils.userCanEditProject(user, projectId)) {
			throw new IllegalArgumentException(
					"The user does not have access to edit this project or project id is invalid");
		}

		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Could not find or load project = " + projectId);
		}

		String fileRelativePath = this.keyValue.get(keysToGet[1]);

		// getting the asset folder path where UUIDs are present
		String assetsFileLocation = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
				project.getProjectId(), project.getProjectName());
		File projectF = Utility.fileInFolder(assetsFileLocation, fileRelativePath);
		Path assetsFolder = Path.of(assetsFileLocation);

		// map of inaccessible engineIds to their accessible replacements
		Map<String, String> replacementMap = getReplacementMap();
		if (replacementMap == null || replacementMap.isEmpty()) {
			throw new IllegalArgumentException("Replacement map is missing or empty.");
		}

		// tracking whether each UUID was found in a file and replaced
		Map<String, Boolean> uuidSuccessStatus = new HashMap<>();
		Set<String> skippedFiles = new HashSet<>();

		// will include engine name of accessible engine Id as well.
		Map<String, Map<String, Object>> uuidSuccessFiles = new HashMap<>();

		replacementMap.keySet().forEach(k -> {
			uuidSuccessStatus.put(k, false);

			Map<String, Object> successInfo = new HashMap<>();
			successInfo.put("files", new HashSet<String>());
			successInfo.put("engineName", SecurityEngineUtils.getEngineAliasForId(replacementMap.get(k)));
			uuidSuccessFiles.put(k, successInfo);
		});

		// the longest id first, so an id that starts with another one is matched whole
		Pattern inaccessibleEngineIds = Pattern
				.compile(replacementMap.keySet().stream().sorted(Comparator.comparingInt(String::length).reversed())
						.map(Pattern::quote).collect(Collectors.joining("|")));

		try (Stream<Path> stream = Files.walk(Paths.get(projectF.getAbsolutePath()))) {
			// the files are written back, so one that a link reaches outside the assets
			// folder is left alone
			stream.filter(Files::isRegularFile).filter(path -> !Utility.isLinkOutOfFolder(assetsFolder, path))
					.filter(path -> Arrays.stream(DEPENDENCIES_FILE_EXTENSIONS)
							.anyMatch(ext -> path.toString().toLowerCase().endsWith(ext)))
					.forEach(path -> {
						String fileName = path.getFileName().toString();
						try {
							String content = Files.readString(path);

							// the text is gone through once, so an id that was just put in is not
							// replaced again
							Set<String> replacedInThisFile = new HashSet<>();
							String updatedContent = inaccessibleEngineIds.matcher(content).replaceAll(match -> {
								replacedInThisFile.add(match.group());
								return Matcher.quoteReplacement(replacementMap.get(match.group()));
							});
							if (replacedInThisFile.isEmpty()) {
								return;
							}

							Files.writeString(path, updatedContent);
							for (String uuid : replacedInThisFile) {
								uuidSuccessStatus.put(uuid, true);
								Set<String> files = (Set<String>) uuidSuccessFiles.get(uuid).get("files");
								files.add(fileName);
							}
						} catch (CharacterCodingException e) {
							classLogger.warn("Left out {} because it is not UTF-8 text",
									Utility.cleanLogString(path.toString()), e);
							skippedFiles.add(fileName);
						} catch (Exception e) {
							classLogger.error("Error processing file: {}", Utility.cleanLogString(path.toString()), e);
							throw new IllegalArgumentException("Error processing file: " + fileName, e);
						}
					});
		} catch (IllegalArgumentException e) {
			// names the file that could not be processed
			throw e;
		} catch (Exception e) {
			classLogger.error("Error walking through project folder: {}", Utility.cleanLogString(projectF.toString()),
					e);
			throw new IllegalArgumentException("Error walking through project folder: " + projectF.getName(), e);
		}

		// only a replacement changes files
		if (uuidSuccessStatus.containsValue(true)) {
			ClusterUtil.pushProjectFolder(project, assetsFileLocation);
		}

		// final success and failure results
		Map<String, Map<String, Object>> successList = new HashMap<>();
		Map<String, Set<String>> failedList = new HashMap<>();

		for (Map.Entry<String, Boolean> entry : uuidSuccessStatus.entrySet()) {
			String uuid = entry.getKey();
			if (entry.getValue()) {
				successList.put(uuid, uuidSuccessFiles.get(uuid));
			} else {
				// the id is in none of the files, so there is no file to name
				failedList.put(uuid, new HashSet<>());
			}
		}

		Map<String, Object> retMap = new HashMap<>();
		retMap.put("success", successList);
		retMap.put("failed", failedList);
		retMap.put("skipped", skippedFiles);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * Returns the map input, from each engine id to replace to the id that takes
	 * its place.
	 * 
	 * @return the first map given, or null when there is none
	 */
	private Map<String, String> getReplacementMap() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(ReactorKeysEnum.MAP.getKey());
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<String, String>) mapInputs.get(0).getValue();
			}
		}
		return null;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Replaces UUID engine ids with new UUID values")
				.key(ReactorKeysEnum.FILE_PATH,
						"This is an optional relative file path within the project assets folder to search")
				.key(ReactorKeysEnum.MAP,
						"This is a required field which contains the key-value map of inaccessible engine ids to their accessible replacements.");
	}

}
