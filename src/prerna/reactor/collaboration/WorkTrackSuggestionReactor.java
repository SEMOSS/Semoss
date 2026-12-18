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

import java.util.LinkedHashMap;
import java.util.Map;

import prerna.collaboration.WorkTodo;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkTrackSuggestion(conversationId=["..."], what=["..."], who=["..."], due=["..."], urgency=["high"], quote=["..."], subject=["..."], webLink=["..."]);
public class WorkTrackSuggestionReactor extends AbstractCollaborationReactor {
	private static final String CONVERSATION_ID = "conversationId";
	private static final String TITLE = "title";
	private static final String WHAT = "what";
	private static final String WHO = "who";
	private static final String DUE = "due";
	private static final String URGENCY = "urgency";
	private static final String QUOTE = "quote";
	private static final String SUBJECT = "subject";
	private static final String TASK_ID = "taskId";
	private static final String WEB_LINK = "webLink";
	private static final String SOURCE = "source";

	public WorkTrackSuggestionReactor() {
		this.keysToGet = new String[] { CONVERSATION_ID, TITLE, WHAT, WHO, DUE, URGENCY, QUOTE, SUBJECT, TASK_ID, WEB_LINK, SOURCE };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		Map<String, Object> input = new LinkedHashMap<>();
		for (String key : this.keysToGet) {
			String value = getString(key);
			if (value != null) {
				input.put(key, value);
			}
		}
		return mapResult(WorkTodo.track(getUser(), input));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Saves an ask from mail or a Teams chat as a Microsoft To Do task (or a step under taskId), linked to where it came from")
				.key(CONVERSATION_ID, "Mail conversation id or Teams chat id; linked on the task so a later scan knows it is tracked")
				.key(TITLE, "Optional task title; defaults to what or subject")
				.key(WHAT, "Action phrase for the task")
				.key(WHO, "Who asked; written into the task notes")
				.key(DUE, "Optional due date (YYYY-MM-DD) or deadline phrase")
				.key(URGENCY, "Optional priority: high, medium, or low")
				.key(QUOTE, "Optional quote from the message; written into the task notes")
				.key(SUBJECT, "Optional email subject")
				.key(TASK_ID, "Optional existing work item id to add a step under")
				.key(WEB_LINK, "Optional link that opens the mail or chat")
				.key(SOURCE, "Optional: email (default) or teams")
				.output(Map.class, "task, and step when taskId was given");
	}
}
