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
package prerna.reactor.collaboration;

import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.collaboration.WorkTwinFiles;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkMeasureTwinFiles(project=["<the twin's id>"]);
public class WorkMeasureTwinFilesReactor extends AbstractCollaborationReactor {

	public WorkMeasureTwinFilesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		String projectId = getString(ReactorKeysEnum.PROJECT.getKey());
		if (projectId == null || projectId.isBlank()) {
			throw new IllegalArgumentException("Pass the persona's id as project");
		}
		projectId = projectId.trim();
		// one answer whether it is missing, not the caller's to change, or not a twin, as WorkIndexTwinFiles
		// gives: only someone who can change a twin is told that it is one, and how much it holds
		if (!SecurityProjectUtils.userCanEditProject(user, projectId)
				|| !SecurityProjectUtils.isDigitalTwin(projectId)) {
			throw new IllegalArgumentException(
					"Persona " + projectId + " does not exist or is not yours to change");
		}
		return mapResult(WorkTwinFiles.measure(projectId));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Says how full a Digital Twin is: how many bytes the files in its files folder hold, the most "
						+ "they may hold before the twin takes no more, and how many bytes each file holds. It "
						+ "changes nothing. Only someone who can edit the twin can run it")
				.key(ReactorKeysEnum.PROJECT, "The Digital Twin's id")
				.output(Map.class, "used is the total file size in bytes. max is the byte limit or -1 for unlimited. "
						+ "files maps each path inside the files folder to its size in bytes.");
	}
}
