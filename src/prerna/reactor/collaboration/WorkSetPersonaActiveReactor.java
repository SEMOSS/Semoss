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
import prerna.auth.utils.PersonaWorkspaces;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Activate or deactivate a shareable persona without changing its owner's writing style. */
public class WorkSetPersonaActiveReactor extends AbstractCollaborationReactor {

	private static final String ACTIVE = "active";

	public WorkSetPersonaActiveReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ACTIVE };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		String projectId = getString(ReactorKeysEnum.PROJECT.getKey());
		String value = getString(ACTIVE);
		if (projectId == null || projectId.isBlank()
				|| (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value))) {
			throw new IllegalArgumentException("Pass the persona's id as project and active as true or false.");
		}
		projectId = projectId.trim();
		boolean active = Boolean.parseBoolean(value);
		PersonaWorkspaces.setActive(user, projectId, active);
		return mapResult(Map.of("project", projectId, ACTIVE, active));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Activate or deactivate a persona you created and own. "
						+ "BrainGetSettings returns the active persona limit in personaMaxActive.")
				.key(ReactorKeysEnum.PROJECT, "The persona's project id")
				.key(ACTIVE, key -> key.type(Boolean.class).description("True to activate, false to deactivate"))
				.output(Map.class, "The project id and its active state");
	}
}
