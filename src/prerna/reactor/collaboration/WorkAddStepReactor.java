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

// WorkAddStep(text=["..."], taskId=["..."], due=["2026-11-07"]);
public class WorkAddStepReactor extends AbstractCollaborationReactor {
	private static final String TEXT = "text";
	private static final String TASK_ID = "taskId";
	private static final String DUE = "due";

	public WorkAddStepReactor() {
		this.keysToGet = new String[] { TEXT, TASK_ID, DUE };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("text", getString(TEXT));
		args.put("taskId", getString(TASK_ID));
		if (this.store.getNoun(DUE) != null) {
			args.put("due", getString(DUE));
		}
		return mapResult(WorkTodo.addStep(getUser(), args));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Adds a to-do to the owner's Microsoft To Do list when they ask (\"add X to my list\", \"remind me "
						+ "to Y by Friday\"). With taskId it is a step (checklist item) under that work item; without "
						+ "one it becomes a task of its own")
				.key(TEXT, "One short imperative line, e.g. Send the revised budget")
				.key(TASK_ID, "The work item it serves, from ListTasks")
				.key(DUE, "YYYY-MM-DD; only used when it becomes a task of its own");
	}
}
