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

/** Saves the owner's headshot and full character before starting work on the scenes. */
public class WorkSaveTwinStudioReactor extends AbstractCollaborationReactor {

	private static final String HEADSHOT = "headshot";
	private static final String BODY = "body";
	private static final String MOOD = "mood";

	public WorkSaveTwinStudioReactor() {
		this.keysToGet = new String[] { HEADSHOT, BODY, MOOD };
		this.keyRequired = new int[] { 1, 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		return mapResult(WorkTwinStudio.save(getUser(), getString(HEADSHOT), getString(BODY), getString(MOOD)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Replace the signed-in user's own Digital Twin character and generate three 16:9 scenes "
						+ "in the background. The characters on personas they share are unaffected")
				.key(HEADSHOT, "Portrait as bare base64, up to 1,400,000 characters. Kept as a PNG up to 512 pixels")
				.key(BODY, "Full body as bare base64, up to 3,200,000 characters. Kept as a PNG up to 768 pixels")
				.key(MOOD, "The expression and posture to use for the scenes: warm, calm, bold or playful")
				.output(Map.class, "The twin's name, image (a base64 PNG thumbnail) and hasStudio true. Read the "
						+ "character and scene progress with WorkGetTwinStudio");
	}
}
