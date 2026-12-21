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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;

// WorkGetWikiScripts(); the wiki helper scripts, for a sandboxed Python step that cannot read the skill folder
public class WorkGetWikiScriptsReactor extends AbstractCollaborationReactor {
	private static final String[] SCRIPTS = { "wiki_fs.py", "lint_wiki.py" };

	public WorkGetWikiScriptsReactor() {
		this.keysToGet = new String[] {};
	}

	@Override
	public NounMetadata execute() {
		getUser();
		Path skillDir = SkillProjects.resolveSkillDir(Constants.SKILL_COLLABORATION);
		Map<String, String> files = new LinkedHashMap<>();
		if (skillDir != null) {
			Path dir = skillDir.resolve("references/wiki/scripts");
			for (String name : SCRIPTS) {
				try {
					files.put(name, Files.readString(dir.resolve(name), StandardCharsets.UTF_8));
				} catch (IOException e) {
					// a missing script leaves the caller without lint, not failing
				}
			}
		}
		return mapResult(Map.of("files", files));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Returns the text of the packaged wiki helper scripts (wiki_fs.py, lint_wiki.py)")
				.noKeys()
				.output(Map.class, "files: script name to source text");
	}
}
