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

import java.util.List;

import prerna.reactor.ReactorDefinition;

/**
 * Lists, reads and searches GitHub issues, and lists the labels and
 * collaborators of their repository.
 */
public class GitHubReadIssuesReactor extends AbstractGitHubReadReactor {

	private static final String ISSUE_NUMBER = "issueNumber";

	/** Every action the reactor takes. */
	private static final List<String> ACTIONS = List.of("list", "get", "get_comments", "search", "list_labels",
			"list_collaborators");

	public GitHubReadIssuesReactor() {
		this.keysToGet = new String[] { ACTION, OWNER, REPO, ISSUE_NUMBER, STATE, QUERY, PAGE, PER_PAGE };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected Object read(String accessToken, int page, int perPage) {
		String action = requireAction(ACTIONS);
		String state = readChoice(STATE, STATES);
		return switch (action) {
		case "list" -> GitHubHelper.listIssues(accessToken, requireOwner(), requireRepo(), state, page, perPage);
		case "get" -> GitHubHelper.getIssue(accessToken, requireOwner(), requireRepo(), requireNumber(ISSUE_NUMBER));
		case "get_comments" -> GitHubHelper.getIssueComments(accessToken, requireOwner(), requireRepo(),
				requireNumber(ISSUE_NUMBER), page, perPage);
		case "search" ->
			GitHubHelper.searchIssues(accessToken, requireString(QUERY, QUERY + " is required."), page, perPage);
		case "list_labels" -> GitHubHelper.listLabels(accessToken, requireOwner(), requireRepo(), page, perPage);
		case "list_collaborators" ->
			GitHubHelper.listCollaborators(accessToken, requireOwner(), requireRepo(), page, perPage);
		default -> throw new IllegalStateException("No read for the action " + action);
		};
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Reads GitHub issues without changing anything: lists, gets and searches issues, reads their comments, and lists the labels and collaborators of a repository.")
				.key(ACTION, key -> key.allowedValues(ACTIONS).description(
						"What to read. list - issues of a repository. GitHub counts pull requests on the same pages, so a page can hold fewer issues than perPage, or none, while a later page holds more; search with repo:owner/name counts only issues. get - one issue. get_comments - comments of one issue. search - issues that match a query. list_labels - labels of a repository. list_collaborators - collaborators of a repository."))
				.key(OWNER, "Repository owner. Required for all actions except search.")
				.key(REPO, "Repository name. Required for all actions except search.")
				.key(ISSUE_NUMBER,
						key -> key.type(Integer.class).minimum(1)
								.description("Issue number. Required for get and get_comments."))
				.key(STATE,
						key -> key.allowedValues(STATES)
								.description("State of the issues to list. Used by list. Defaults to open."))
				.key(QUERY, "GitHub issue search query. Required for search.");
	}
}
