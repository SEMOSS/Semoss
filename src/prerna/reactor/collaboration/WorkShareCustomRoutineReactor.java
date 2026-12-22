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

// WorkShareCustomRoutine(routineId=["..."], users=[{"userId":"jdoe","userType":"MICROSOFT"}], documents=[true]);
public class WorkShareCustomRoutineReactor extends AbstractCollaborationReactor {

	private static final String ROUTINE_ID = "routineId";
	private static final String USERS = "users";
	private static final String DOCUMENTS = "documents";

	public WorkShareCustomRoutineReactor() {
		this.keysToGet = new String[] { ROUTINE_ID, USERS, DOCUMENTS };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		// each person is a {userId, userType} map, so they are read whole
		GenRowStruct users = this.store.getNoun(USERS);
		return mapResult(WorkRoutineShare.share(user, getString(ROUTINE_ID),
				users == null ? List.of() : users.getAllValues(), getBoolean(DOCUMENTS)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Shares one of the owner's own routines with people they name. Each person finds it "
						+ "under Shared with me in Routines and can add it as a routine of their own: turned off, "
						+ "run as them on their own mail and calendar, and delivered only to them. Nothing of the "
						+ "owner's results, mailbox or sign-in is shared, and changes made after a person added it "
						+ "do not reach their copy.")
				.key(ROUTINE_ID, "Id of the owner's routine.")
				.key(USERS, key -> key.type(List.class).description(
						"The people to share it with, each as {userId, userType}: the id of an existing account "
								+ "and its login type, such as MICROSOFT. Leave out to change only documents."))
				.key(DOCUMENTS, key -> key.type(Boolean.class).description(
						"Whether the routine's reference documents are copied with it, for everyone it is shared "
								+ "with. Leave out to keep what is set; a routine starts with false."))
				.output(Map.class, "The routine's shares as WorkListCustomRoutineShares returns them");
	}
}
