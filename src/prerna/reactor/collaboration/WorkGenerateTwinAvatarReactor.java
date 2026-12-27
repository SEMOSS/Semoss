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

import prerna.collaboration.WorkTwinAvatar;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkGenerateTwinAvatar(description=["..."], variant=[4]);
// takes no model on purpose: the image model is the one an admin set in RDF_Map
public class WorkGenerateTwinAvatarReactor extends AbstractCollaborationReactor {

	private static final String DESCRIPTION = "description";
	private static final String VARIANT = "variant";
	private static final String STAGE = "stage";
	private static final String REFERENCE = "reference";
	private static final String MOOD = "mood";

	public WorkGenerateTwinAvatarReactor() {
		this.keysToGet = new String[] { DESCRIPTION, VARIANT, STAGE, REFERENCE, MOOD };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		return mapResult(WorkTwinAvatar.generate(getUser(), getString(DESCRIPTION), getIntFromKeyOrCurRow(VARIANT),
				getString(STAGE), getString(REFERENCE), getString(MOOD)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Makes one cartoon headshot or full-body option for the "
				+ "signed-in user's Digital Twin using the configured avatar model. Nothing is saved.")
				.key(DESCRIPTION, "Up to 500 characters describing a headshot without a reference. "
						+ "Leave both out to use your Microsoft profile photo.")
				.key(VARIANT, key -> key.type(Integer.class).description(
						"A whole number cycling through fifteen headshot looks (0 Studio 3D, 1 Vector, 2 Anime, "
								+ "3 Cinema 3D, 4 Ink, 5 Painted, 6 Clay, 7 Pixel Art, 8 Watercolor, 9 Cut Paper, "
								+ "10 Neon, 11 Colored Pencil, 12 Pixar, 13 Comic, 14 Royalty). For a body, each "
								+ "of six groups has Casual, Tailored and Creative in order. Add 3 to change clothes "
								+ "within a category or reuse the same number to retry. Leave out for a random choice."))
				.key(STAGE, "headshot (default) or body")
				.key(REFERENCE, "A picture as raw base64, up to 1,400,000 characters. Optional photo for a headshot, "
						+ "required selected headshot for a body.")
				.key(MOOD, "Choice of expression and posture. One of warm, calm, bold or playful.")
				.output(Map.class, "image as a base64 PNG, or needsDescription true if no headshot source is available.");
	}
}
