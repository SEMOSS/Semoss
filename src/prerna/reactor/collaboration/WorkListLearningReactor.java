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

import prerna.collaboration.CollaborationLearning;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkListLearning(roomId=["..."], limit=[50], offset=[0]);
public class WorkListLearningReactor extends AbstractCollaborationReactor {

	private static final String ROOM_ID = "roomId";
	private static final String LIMIT = "limit";
	private static final String OFFSET = "offset";
	private static final int DEFAULT_LIMIT = 50;

	public WorkListLearningReactor() {
		this.keysToGet = new String[] { ROOM_ID, LIMIT, OFFSET };
		this.keyRequired = new int[] { 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		Integer limit = getIntFromKeyOrCurRow(LIMIT);
		Integer offset = getIntFromKeyOrCurRow(OFFSET);
		return mapResult(CollaborationLearning.list(getUser(), getString(ROOM_ID), limit == null ? DEFAULT_LIMIT : limit,
				offset == null ? 0 : offset));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Lists what the assistant learned from the signed-in user's chats, newest first, as { enabled, items, "
						+ "total }: memories, and changes to their skills and notes, each with the user's words behind it")
				.key(ROOM_ID, "Only what this chat taught").key(LIMIT, "Page size, default 50")
				.key(OFFSET, "Rows to skip, default 0");
	}
}
