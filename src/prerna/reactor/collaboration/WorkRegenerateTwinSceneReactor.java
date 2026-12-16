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

/** Redraw one of the signed-in user's finished Digital Twin scenes. */
public class WorkRegenerateTwinSceneReactor extends AbstractCollaborationReactor {

	private static final String REVISION = "revision";
	private static final String INDEX = "index";

	public WorkRegenerateTwinSceneReactor() {
		this.keysToGet = new String[] { REVISION, INDEX };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		String revision = getString(REVISION);
		if (revision == null || revision.isBlank()) {
			throw new IllegalArgumentException("A character revision is required.");
		}
		String index = getString(INDEX);
		if (index == null || !index.matches("[0-2]")) {
			throw new IllegalArgumentException("Choose a scene from 0 to 2.");
		}
		return mapResult(WorkTwinStudio.regenerate(getUser(), revision, Integer.parseInt(index)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Redraw one finished scene for the signed-in user's Digital Twin. The saved image "
						+ "stays in place until its replacement succeeds")
				.key(REVISION, "The current character revision from WorkGetTwinStudio")
				.key(INDEX, key -> key.type(Integer.class).description("The ready scene to redraw, from 0 to 2"))
				.output(Map.class, "The gallery from WorkGetTwinStudio. A pending redraw includes the existing "
						+ "image. A failed redraw keeps that image ready and sets redrawFailed to true");
	}
}
