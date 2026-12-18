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
package prerna.collaboration;

import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;

// A persona's archetype: one optional tag kept as project metadata. Nothing else writes the key, since it is
// not one of the keys SetProjectMetadata accepts.
public final class WorkTwinArchetype {

	public static final String METAKEY = "persona_archetype";

	private WorkTwinArchetype() {
	}

	/**
	 * Sets, or clears, the archetype of a persona. The user needs to be able to edit it.
	 *
	 * @param archetypeId a {@link PersonaArchetype} id; null or blank clears it
	 * @throws IllegalArgumentException when the id is unknown or the user cannot edit the project
	 */
	public static void set(User user, String projectId, String archetypeId) {
		String id = archetypeId == null ? "" : archetypeId.trim();
		List<String> value = id.isEmpty() ? List.of() : List.of(PersonaArchetype.fromId(id).id());
		// an empty list deletes the row and inserts none
		SecurityProjectUtils.updateProjectMetadata(user, projectId, Map.<String, Object>of(METAKEY, value));
	}

	/** The archetype id of a persona, or null when it has none. */
	public static String get(String projectId) {
		Object value = SecurityProjectUtils.getAggregateProjectMetadata(projectId, List.of(METAKEY), true).get(METAKEY);
		return value instanceof String ? (String) value : null;
	}
}
