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

import prerna.collaboration.WorkRoutineShare;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkAddSharedRoutine(shareId=["..."], timezone=["America/New_York"]);
public class WorkAddSharedRoutineReactor extends AbstractCollaborationReactor {

	private static final String SHARE_ID = "shareId";
	private static final String TIMEZONE = "timezone";

	public WorkAddSharedRoutineReactor() {
		this.keysToGet = new String[] { SHARE_ID, TIMEZONE };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		return mapResult(WorkRoutineShare.add(getUser(), getString(SHARE_ID), getString(TIMEZONE)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Saves a routine shared with the signed-in user as a routine of their own. It is saved "
						+ "turned off, with the same task, days and time in their own time zone, and only the skills, "
						+ "tools and agent they can already use. It runs as them and delivers only to them once they "
						+ "turn it on, and later changes to the original do not reach it.")
				.key(SHARE_ID, "Id of the shared routine, from WorkListSharedRoutines.")
				.key(TIMEZONE, "IANA time zone its time is in from now on, such as America/New_York: this person's own.")
				.output(Map.class, "routine (the new routine as WorkListCustomRoutines returns one), leftOut (how many "
						+ "skills, tools and agent were left out), documents (the names of the reference documents "
						+ "copied) and documentsError (true when the routine was saved but its documents were not)");
	}
}
