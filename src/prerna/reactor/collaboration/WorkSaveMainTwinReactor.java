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

import java.util.List;
import java.util.Map;

import prerna.collaboration.WorkMainTwin;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkSaveMainTwin(name=["Robin's Digital Twin"], image=["<base64 picture>"], skills=["<skill id>"]);
public class WorkSaveMainTwinReactor extends AbstractCollaborationReactor {

	private static final String NAME = "name";
	private static final String IMAGE = "image";
	private static final String SKILLS = "skills";

	public WorkSaveMainTwinReactor() {
		this.keysToGet = new String[] { NAME, IMAGE, SKILLS };
		this.keyRequired = new int[] { 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		// An explicit skills=[] clears the selection. Leaving the key out preserves it.
		List<String> skills = getGenRowStruct(SKILLS) == null ? null : getNounAsStringList(SKILLS);
		return mapResult(WorkMainTwin.save(getUser(), getString(NAME), getString(IMAGE), skills));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Changes the signed-in user's own Digital Twin in their private chats. Pass at least one key. "
						+ "Omitted fields and shared personas remain unchanged.")
				.key(NAME, "What to call it, as one line of up to 80 characters. Empty goes back to the default, "
						+ "which is made from the user's first name")
				.key(IMAGE, "The picture as base64 with no data: prefix, in any common image format, up to 1,400,000 "
						+ "characters (about 1 MB of picture; an option from WorkGenerateTwinAvatar fits). It is kept "
						+ "as a PNG of at most 192 pixels. Empty removes the picture. Passing image also removes "
						+ "any full-body character and scenes")
				.key(SKILLS, key -> key.list(String.class).description("Replace the catalog skills for this twin "
						+ "with up to 10 skill ids the user can view. Pass an empty list to clear the selection."))
				.output(Map.class, "name, skills (saved catalog skill ids), image (a base64 PNG) when set, and hasStudio "
						+ "when a full-body character is saved");
	}
}
