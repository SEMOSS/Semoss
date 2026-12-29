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
package prerna.io.connector.github;

import prerna.reactor.ReactorDefinition;

/**
 * Lists the branches of a GitHub repository.
 */
public class GitHubListBranchesReactor extends AbstractGitHubReadReactor {

	public GitHubListBranchesReactor() {
		this.keysToGet = new String[] { OWNER, REPO, PAGE, PER_PAGE };
		this.keyRequired = new int[] { 1, 1, 0, 0 };
	}

	@Override
	protected Object read(String accessToken, int page, int perPage) {
		return GitHubHelper.listBranches(accessToken, requireOwner(), requireRepo(), page, perPage);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Lists the branches of a GitHub repository without changing anything.")
				.key(OWNER, "Repository owner, either a user or an organization.").key(REPO, "Repository name.");
	}
}
