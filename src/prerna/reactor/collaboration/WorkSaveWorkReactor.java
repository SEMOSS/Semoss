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

// SaveTask / WorkSaveWork(taskId=["..."], title=["..."], description=["..."], status=["done"], due=["2026-12-20"], priority=["high"], note=["..."]);
public class WorkSaveWorkReactor extends AbstractCollaborationReactor {
	private static final String TASK_ID = "taskId";
	private static final String TITLE = "title";
	private static final String DESCRIPTION = "description";
	private static final String STATUS = "status";
	private static final String DUE = "due";
	private static final String PRIORITY = "priority";
	private static final String NOTE = "note";
	private static final String CATEGORIES = "categories";
	private static final String SOURCE = "source";
	private static final String CONVERSATION_ID = "conversationId";
	private static final String WEB_LINK = "webLink";

	public WorkSaveWorkReactor() {
		this.keysToGet = new String[] { TASK_ID, TITLE, DESCRIPTION, STATUS, DUE, PRIORITY, NOTE, SOURCE, CONVERSATION_ID, WEB_LINK, CATEGORIES };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("id", getString(TASK_ID));
		// only the keys passed, so a blank due clears it and a missing one leaves it
		for (String key : new String[] { TITLE, DESCRIPTION, STATUS, DUE, PRIORITY, NOTE, SOURCE, CONVERSATION_ID, WEB_LINK, CATEGORIES }) {
			if (this.store.getNoun(key) != null) {
				args.put(key, getString(key));
			}
		}
		return mapResult(WorkTodo.saveWork(getUser(), args));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Creates or changes one of the owner's work items, kept as a task in their Microsoft To Do Tasks "
						+ "list. Leave out taskId to create one with a title. Pass taskId to rename it, change its notes, "
						+ "set its status (active, waiting, done, or dropped, which deletes it), due date or priority, or "
						+ "add a dated note. When creating a task from an email or Teams chat, also pass source and "
						+ "conversationId so the task links back to it. Use it when the owner asks")
				.key(TASK_ID, "The work item to change; leave out to create one")
				.key(TITLE, "Short outcome, e.g. Remediate the container scan findings")
				.key(DESCRIPTION, "Notes; replaces the current notes")
				.key(STATUS, "active, waiting, done, or dropped (deletes the task)")
				.key(DUE, "YYYY-MM-DD; blank clears it").key(PRIORITY, "high, medium, or low")
				.key(NOTE, "A line to add to the notes, dated today")
				.key(CATEGORIES, "Comma separated Outlook category names; replaces the task's categories, blank clears them")
				.key(SOURCE, "On create: email (default) or teams, where the task came from")
				.key(CONVERSATION_ID, "On create: the email conversationId or Teams chatId it came from")
				.key(WEB_LINK, "On create: optional https link that opens that email or chat");
	}
}
