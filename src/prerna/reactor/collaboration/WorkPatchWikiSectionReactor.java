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

import prerna.auth.User;
import prerna.collaboration.CollaborationWikiUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// WorkPatchWikiSection(path=["concepts/project.md"], heading=["Status"], content=["..."], mode=["append"], reason=["Newer decision in mail"]);
public class WorkPatchWikiSectionReactor extends AbstractCollaborationReactor {
	private static final String PATH = "path";
	private static final String HEADING = "heading";
	private static final String CONTENT = "content";
	private static final String MODE = "mode";
	private static final String REASON = "reason";

	public WorkPatchWikiSectionReactor() {
		this.keysToGet = new String[] { PATH, HEADING, CONTENT, MODE, REASON };
		this.keyRequired = new int[] { 1, 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		// what an earlier step wrote is saved first, so this edit is its own entry in the notes history
		CollaborationWikiUtils.snapshot(user, "wiki: before weekly maintenance edit");
		Map<String, Object> patched = CollaborationWikiUtils.patchExistingSection(user, getString(PATH),
				getString(HEADING), getString(CONTENT), getString(MODE), getString(REASON));
		CollaborationWikiUtils.snapshot(user, "wiki: weekly maintenance edit " + patched.get("path"));
		return mapResult(patched);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Appends to (or replaces) one existing section of an active note page for unattended runs, and saves the change to the notes history")
				.key(PATH, "Relative path to the note page")
				.key(HEADING, "Existing section heading (without the ##)")
				.key(CONTENT, "Section text, up to 1200 characters")
				.key(MODE, "append (default) or replace")
				.key(REASON, "Why the section changed, kept in the notes log");
	}
}
