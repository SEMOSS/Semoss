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
 * Lists, reads and searches GitHub pull requests, and lists the labels and
 * collaborators of their repository.
 */
public class GitHubReadPullRequestsReactor extends AbstractGitHubReadReactor {

	private static final String PULL_NUMBER = "pullNumber";

	/** Every action the reactor takes. */
	private static final List<String> ACTIONS = List.of("list", "get", "get_files", "get_comments", "search",
			"list_labels", "list_collaborators");

	public GitHubReadPullRequestsReactor() {
		this.keysToGet = new String[] { ACTION, OWNER, REPO, PULL_NUMBER, STATE, QUERY, PAGE, PER_PAGE };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected Object read(String accessToken, int page, int perPage) {
		String action = requireAction(ACTIONS);
		String state = readChoice(STATE, STATES);
		return switch (action) {
		case "list" -> GitHubHelper.listPullRequests(accessToken, requireOwner(), requireRepo(), state, page, perPage);
		case "get" ->
			GitHubHelper.getPullRequest(accessToken, requireOwner(), requireRepo(), requireNumber(PULL_NUMBER));
		case "get_files" -> GitHubHelper.getPullRequestFiles(accessToken, requireOwner(), requireRepo(),
				requireNumber(PULL_NUMBER), page, perPage);
		case "get_comments" -> GitHubHelper.getPullRequestComments(accessToken, requireOwner(), requireRepo(),
				requireNumber(PULL_NUMBER), page, perPage);
		case "search" ->
			GitHubHelper.searchPullRequests(accessToken, requireString(QUERY, QUERY + " is required."), page, perPage);
		case "list_labels" -> GitHubHelper.listLabels(accessToken, requireOwner(), requireRepo(), page, perPage);
		case "list_collaborators" ->
			GitHubHelper.listCollaborators(accessToken, requireOwner(), requireRepo(), page, perPage);
		default -> throw new IllegalStateException("No read for the action " + action);
		};
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Reads GitHub pull requests without changing anything: lists, gets and searches pull requests, reads their changed files and comments, and lists the labels and collaborators of a repository.")
				.key(ACTION, key -> key.allowedValues(ACTIONS).description(
						"What to read. list - pull requests of a repository. get - one pull request. get_files - changed files of one pull request. get_comments - comments in the conversation of one pull request, without the ones on lines of its code. search - pull requests that match a query. list_labels - labels of a repository. list_collaborators - collaborators of a repository."))
				.key(OWNER, "Repository owner. Required for all actions except search.")
				.key(REPO, "Repository name. Required for all actions except search.")
				.key(PULL_NUMBER,
						key -> key.type(Integer.class).minimum(1)
								.description("Pull request number. Required for get, get_files and get_comments."))
				.key(STATE,
						key -> key.allowedValues(STATES)
								.description("State of the pull requests to list. Used by list. Defaults to open."))
				.key(QUERY, "GitHub pull request search query. Required for search.");
	}
}
