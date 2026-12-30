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

import prerna.collaboration.WorkWhatNeedsMe;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkWhatNeedsMe(days=[2], limit=[15]);
public class WorkWhatNeedsMeReactor extends AbstractCollaborationReactor {

	private static final String DAYS = "days";
	private static final String LIMIT = "limit";

	public WorkWhatNeedsMeReactor() {
		this.keysToGet = new String[] { DAYS, LIMIT };
		this.keyRequired = new int[] { 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		return mapResult(WorkWhatNeedsMe.scan(getUser(), getInt(DAYS), getInt(LIMIT)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Scans the owner's recent Focused Inbox live (with keep-out rules applied and skipping threads the owner "
						+ "already answered) to surface emails that need a reply, decision, or action. Writes nothing to "
						+ "the database; use SaveWork or WorkTrackSuggestion only if the owner asks to track an item")
				.key(DAYS, key -> key.type(Integer.class).description("Days back to scan (1 to 7, default 2)"))
				.key(LIMIT, key -> key.type(Integer.class).description("Maximum asks to return (1 to 30, default 15)"))
				.output(Map.class, "asks (list of {who, what, due, urgency, conversationId, messageId, subject, from, "
						+ "fromAddress, receivedAt, webLink, quote}), scannedCount, and days");
	}
}
