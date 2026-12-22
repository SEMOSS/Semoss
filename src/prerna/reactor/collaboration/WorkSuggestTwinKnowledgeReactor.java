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

import prerna.collaboration.WorkTwinSuggest;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkSuggestTwinKnowledge(prompt=["The Apollo migration and the Contoso contract"]);
// WorkSuggestTwinKnowledge(prompt=["The Apollo migration"], kinds=["email", "file"], sinceDays=[30]);
// takes no model on purpose: the text model is the one an admin set in RDF_Map
public class WorkSuggestTwinKnowledgeReactor extends AbstractCollaborationReactor {

	private static final String PROMPT = "prompt";
	private static final String KINDS = "kinds";
	private static final String SINCE_DAYS = "sinceDays";
	private static final String TWIN_ID = "twinId";
	private static final String EXCLUDE_EXISTING = "excludeExisting";

	public WorkSuggestTwinKnowledgeReactor() {
		this.keysToGet = new String[] { PROMPT, KINDS, SINCE_DAYS, TWIN_ID, EXCLUDE_EXISTING };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		return mapResult(WorkTwinSuggest.suggest(getUser(), getString(PROMPT), getNounAsStringList(KINDS),
				getInt(SINCE_DAYS), getString(TWIN_ID), getBoolean(EXCLUDE_EXISTING)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Suggests emails, Teams chats and files for the signed-in user's Digital Twin: searches their own "
						+ "Outlook mailbox, Teams chats, OneDrive and Teams files for what the prompt or twin describes, and returns "
						+ "the ones that fit with the reason for each. Nothing is copied or saved; the caller "
						+ "copies in the ones the user picks")
				.key(PROMPT, "Optional when twinId is provided; what the Digital Twin should know, up to 1000 characters")
				.key(KINDS, key -> key.type(List.class).description("Optional sources to search: email (Outlook), "
						+ "chat (Teams chats), file (OneDrive) and teams-files (files from joined Microsoft Teams). "
						+ "All four when left out"))
				.key(SINCE_DAYS, key -> key.type(Integer.class)
						.description("Optional number of days back to look. Defaults to days since last twin copy when twinId is given"))
				.key(TWIN_ID, "Optional Digital Twin projectId to seed search from its description/sources and filter already-copied items")
				.key(EXCLUDE_EXISTING, key -> key.type(Boolean.class)
						.description("Optional; excludes items already in twin-sources.json (defaults to true when twinId is passed)"))
				.output(Map.class, "suggestions, the best first, each with kind (email, chat or file), id (an "
						+ "email's conversationId, a chatId, or a drive item id with its driveId), title, from, "
						+ "date, preview, reason, source (teams-files for a Teams file), optional sensitivityLabel/"
						+ "sensitivityWarning, and where it is known person; "
						+ "and notes, one for each place that could not be searched or was searched only in part");
	}
}
