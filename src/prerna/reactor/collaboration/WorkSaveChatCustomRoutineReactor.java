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

import prerna.collaboration.WorkCustomRoutine;
import prerna.reactor.ReactorDefinition;

public class WorkSaveChatCustomRoutineReactor extends WorkSaveCustomRoutineReactor {

	@Override
	protected Map<String, Object> saveRoutine(String routineId, Map<String, Object> changes) {
		return WorkCustomRoutine.saveAddingSkills(getUser(), routineId, changes);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().key("skills", key -> key.list(String.class).description(
				"Optional array of skill ID strings to add, for example [\"skill-id-1\", \"skill-id-2\"]. Use the id "
						+ "from ListMySkills or another skill the owner can use; do not pass skill objects, names, "
						+ "or {id, name, type} entries. Existing skills are kept; omit this to leave them unchanged."));
	}
}
