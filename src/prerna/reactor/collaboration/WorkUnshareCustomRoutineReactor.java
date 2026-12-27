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

import prerna.auth.User;
import prerna.collaboration.WorkRoutineShare;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkUnshareCustomRoutine(routineId=["..."], users=[{"userId":"jdoe","userType":"MICROSOFT"}]);
public class WorkUnshareCustomRoutineReactor extends AbstractCollaborationReactor {

	private static final String ROUTINE_ID = "routineId";
	private static final String USERS = "users";

	public WorkUnshareCustomRoutineReactor() {
		this.keysToGet = new String[] { ROUTINE_ID, USERS };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		// each person is a {userId, userType} map, so they are read whole
		GenRowStruct users = this.store.getNoun(USERS);
		return mapResult(WorkRoutineShare.unshare(user, getString(ROUTINE_ID),
				users == null ? List.of() : users.getAllValues()));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Stops sharing one of the owner's own routines with the people named. It leaves their "
						+ "Shared with me list; a routine they already made from it stays theirs.")
				.key(ROUTINE_ID, "Id of the owner's routine.")
				.key(USERS, key -> key.type(List.class).description(
						"The people to stop sharing it with, each as {userId, userType} from "
								+ "WorkListCustomRoutineShares."))
				.output(Map.class, "The routine's shares as WorkListCustomRoutineShares returns them");
	}
}
