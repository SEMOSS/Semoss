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
package prerna.reactor.project.fs;

import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EngineUtility;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;

/**
 * Finds the files and folders in a project's assets folder, at any depth, whose
 * name matches a search term. The options make the search case sensitive, match
 * whole words only, or read the term as a regular expression. A user who can
 * only view the project can search the public folder alone.
 */
public class SearchAppAssetsReactor extends AbstractReactor {

	public SearchAppAssetsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.SEARCH.getKey(), ReactorKeysEnum.OPTIONS.getKey() };
		this.keyRequired = new int[] { 1, 1, 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = insight.getUser();

		String projectId = this.keyValue.get(this.keysToGet[0]);
		// editors/owners can search everything; view-only users are confined to the
		// public folder
		boolean canEdit = SecurityProjectUtils.userCanEditProject(user, projectId);
		if (!canEdit && !SecurityProjectUtils.userCanViewProject(user, projectId)) {
			throw new IllegalArgumentException(
					"Project " + projectId + " does not exist or user does not have access to view assets.");
		}
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Could not find or load project = " + projectId);
		}

		String relativeFilePath = keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());
		// confine view-only users to the public folder (throws if outside it)
		relativeFilePath = FileSystemUtil.resolveReadableAssetPath(canEdit, relativeFilePath);

		String assetFolder = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
				project.getEngineId(), project.getEngineName());

		String rawTerm = keyValue.get(ReactorKeysEnum.SEARCH.getKey());
		List<String> optionsList = getNounAsStringList(ReactorKeysEnum.OPTIONS.getKey());

		List<Map<String, Object>> results = FileSystemUtil.search(user, assetFolder, relativeFilePath, rawTerm,
				optionsList);

		return new NounMetadata(results, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Recursively search files and directories within the project's assets folder, filtered by search term and optional searching flags.")
				.key(ReactorKeysEnum.PROJECT, "The unique id for the project/app")
				.key(ReactorKeysEnum.FILE_PATH,
						"The relative file path to search files from. This relative path should assume the prefix of '/version/assets/' and not include the prefix in the string value.")
				.key(ReactorKeysEnum.SEARCH, "The search term used to filter file and directory names")
				.key(ReactorKeysEnum.OPTIONS, """
						A list of zero or more search flags to modify matching behavior.
						       Valid values are:
						          "case"  - perform a case-sensitive match
						          "word"  - match only whole words
						          "regex" - treat the search term as a regular expression (RE2 syntax)
						       If omitted, defaults to a case-insensitive file search.
						""");
	}
}
