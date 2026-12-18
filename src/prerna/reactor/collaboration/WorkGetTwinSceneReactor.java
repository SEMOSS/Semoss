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

import prerna.collaboration.WorkTwinStudio;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Read one of the signed-in user's saved Digital Twin scenes for Home. */
public class WorkGetTwinSceneReactor extends AbstractCollaborationReactor {

	private static final String START = "start";

	public WorkGetTwinSceneReactor() {
		this.keysToGet = new String[] { START };
		this.keyRequired = new int[] { 0 };
	}

	@Override
	public NounMetadata execute() {
		Integer start = getIntFromKeyOrCurRow(START);
		return mapResult(WorkTwinStudio.scene(getUser(), start == null ? 0 : start));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Read one saved Digital Twin scene for the signed-in user")
				.key(START, key -> key.type(Integer.class).description(
						"First scene to try (0 to 2, default 0). Wraps around to the next available scene"))
				.output(Map.class, "Scene index and image as a base64 JPEG, pending true if still waiting for "
						+ "a first scene, or an empty map if none is available");
	}
}
