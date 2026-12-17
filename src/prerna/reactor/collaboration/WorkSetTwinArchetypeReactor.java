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

import java.util.HashMap;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.collaboration.PersonaArchetype;
import prerna.collaboration.WorkTwinArchetype;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkSetTwinArchetype(project=["<the persona's id>"], archetype=["chief_of_staff"]);
public class WorkSetTwinArchetypeReactor extends AbstractCollaborationReactor {

	private static final String ARCHETYPE = "archetype";

	public WorkSetTwinArchetypeReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ARCHETYPE };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		String projectId = getString(ReactorKeysEnum.PROJECT.getKey());
		if (projectId == null || projectId.isBlank()) {
			throw new IllegalArgumentException("Pass the persona's id as project");
		}
		projectId = projectId.trim();
		// one answer whether it is missing, not a persona, or one the user cannot change
		if (!SecurityProjectUtils.isDigitalTwin(projectId) || !SecurityProjectUtils.userCanEditProject(user, projectId)) {
			throw new IllegalArgumentException("Persona " + projectId + " does not exist or is not yours to change");
		}
		WorkTwinArchetype.set(user, projectId, getString(ARCHETYPE));
		Map<String, Object> result = new HashMap<>();
		result.put("project", projectId);
		result.put("archetype", WorkTwinArchetype.get(projectId));
		return mapResult(result);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Sets or clears the archetype of a persona the signed-in user can edit. The archetype is a tag for "
						+ "now: one role such as a chief of staff")
				.key(ReactorKeysEnum.PROJECT, "The persona's id")
				.key(ARCHETYPE, "One of " + String.join(", ", PersonaArchetype.ids()) + ". Empty or left out clears it")
				.output(Map.class, "project, the persona's id, and archetype as it now is, or null");
	}
}
