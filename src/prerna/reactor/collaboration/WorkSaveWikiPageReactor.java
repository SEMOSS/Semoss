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

// WorkSaveWikiPage(path=["concepts/example.md"], content=["..."]);
public class WorkSaveWikiPageReactor extends AbstractCollaborationReactor {
	private static final String PATH = "path";
	private static final String CONTENT = "content";

	public WorkSaveWikiPageReactor() {
		this.keysToGet = new String[] { PATH, CONTENT };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		String rawPath = getString(PATH);
		String content = getString(CONTENT);
		String cleanPath = rawPath == null ? "" : rawPath.trim().replace('\\', '/').replaceFirst("^/+", "");
		Map<String, Object> saved = CollaborationWikiUtils.writePage(user, rawPath, content,
				"Edited in Settings: /" + cleanPath);
		String normalizedPath = saved.get("path") instanceof String p ? p : null;
		String title = saved.get("title") instanceof String t ? t : null;
		CollaborationWikiUtils.ensureIndexEntry(user, normalizedPath, title, null);
		CollaborationWikiUtils.snapshot(user, "wiki: save " + normalizedPath);
		return mapResult(saved);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Saves one Markdown page in the signed-in user's personal knowledge wiki, logs the edit, and links new pages in index.md")
				.key(PATH, "Bundle-relative .md path, such as concepts/example.md")
				.key(CONTENT, "Full UTF-8 Markdown contents for the page")
				.output(Map.class, "Saved metadata: saved, path, title, status, updated");
	}
}
