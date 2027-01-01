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
package prerna.io.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mockStatic;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import prerna.io.connector.github.GitHubBranchReactor;
import prerna.io.connector.github.GitHubIssueReactor;
import prerna.io.connector.github.GitHubListBranchesReactor;
import prerna.io.connector.github.GitHubPullRequestReactor;
import prerna.io.connector.github.GitHubReadIssuesReactor;
import prerna.io.connector.github.GitHubReadPullRequestsReactor;
import prerna.io.connector.jira.JiraAttachmentReactor;
import prerna.io.connector.jira.JiraCommentReactor;
import prerna.io.connector.jira.JiraGetAttachmentsReactor;
import prerna.io.connector.jira.JiraGetCommentsReactor;
import prerna.io.connector.jira.JiraGetWorklogsReactor;
import prerna.io.connector.jira.JiraWorklogReactor;
import prerna.reactor.AbstractReactor;
import prerna.security.HttpHelperUtility;

/**
 * Checks the tools that only read next to the tools that also write and so ask
 * the user first: each reads the same as the other one does, and never sends a
 * request that could change something.
 */
class ConnectorReactorReadOnlyTest {

	private static final Map<String, Object> ISSUE = Map.of("jiraid", "APP-1");

	/** Every input the GitHub tools read with. Each action leaves some unused. */
	private static final Map<String, Object> GITHUB = Map.of("owner", "acme", "repo", "app", "issueNumber", 7,
			"pullNumber", 7, "query", "crash label:bug", "state", "closed", "page", 2, "perPage", 500);

	/**
	 * What a run did.
	 *
	 * @param requests the kind and url of every request to the provider
	 * @param result   what the reactor returned
	 */
	private record Run(List<String> requests, Object result) {
	}

	/** Runs a reactor against a provider that answers every read with nothing. */
	private static Run run(Class<?> type, Map<String, Object> inputs) throws ReflectiveOperationException {
		AbstractReactor reactor = ConnectorReactorRunner.signedIn(type, inputs, null);
		List<String> requests = new ArrayList<>();
		try (MockedStatic<HttpHelperUtility> http = mockStatic(HttpHelperUtility.class, call -> {
			requests.add(call.getMethod().getName() + " " + call.getArgument(0));
			return "{}";
		})) {
			return new Run(requests, reactor.execute().getValue());
		}
	}

	private static Map<String, Object> with(Map<String, Object> inputs, String key, Object value) {
		Map<String, Object> changed = new HashMap<>(inputs);
		changed.put(key, value);
		return changed;
	}

	private static Map<String, Object> without(Map<String, Object> inputs, String... keys) {
		Map<String, Object> changed = new HashMap<>(inputs);
		changed.keySet().removeAll(List.of(keys));
		return changed;
	}

	/** Every read, as the two reactors and the inputs each does it with. */
	static List<Arguments> reads() throws ReflectiveOperationException {
		List<Arguments> reads = new ArrayList<>();
		Map<String, Object> getOnIssue = with(ISSUE, "action", "get");
		reads.add(arguments(JiraGetCommentsReactor.class, ISSUE, JiraCommentReactor.class, getOnIssue));
		reads.add(arguments(JiraGetWorklogsReactor.class, ISSUE, JiraWorklogReactor.class, getOnIssue));
		reads.add(arguments(JiraGetAttachmentsReactor.class, ISSUE, JiraAttachmentReactor.class, getOnIssue));

		// with every input, and with the ones that have a default left out
		for (Map<String, Object> inputs : List.of(GITHUB, without(GITHUB, "state", "page", "perPage"))) {
			reads.add(arguments(GitHubListBranchesReactor.class, inputs, GitHubBranchReactor.class,
					with(inputs, "action", "list")));
			addEveryAction(reads, GitHubReadIssuesReactor.class, GitHubIssueReactor.class, inputs);
			addEveryAction(reads, GitHubReadPullRequestsReactor.class, GitHubPullRequestReactor.class, inputs);
		}
		return reads;
	}

	private static void addEveryAction(List<Arguments> reads, Class<?> readsOnly, Class<?> asks,
			Map<String, Object> inputs) throws ReflectiveOperationException {
		for (Object action : ConnectorReactorRunner.advertisedKeys(readsOnly).getJSONObject("action")
				.getJSONArray("enum")) {
			Map<String, Object> call = with(inputs, "action", action);
			reads.add(arguments(readsOnly, call, asks, call));
		}
	}

	@ParameterizedTest(name = "{0} {1}")
	@MethodSource("reads")
	void aToolThatOnlyReadsReadsTheSame(Class<?> readsOnly, Map<String, Object> inputs, Class<?> asks,
			Map<String, Object> askingInputs) throws Exception {
		Run read = run(readsOnly, inputs);

		assertEquals(run(asks, askingInputs), read);
		assertFalse(read.requests().isEmpty());
		assertTrue(read.requests().stream().allMatch(request -> request.startsWith("getRequest ")),
				read.requests()::toString);
	}

	@Test
	void everyCommentOnAnIssueIsRead() throws Exception {
		AbstractReactor reactor = ConnectorReactorRunner.signedIn(JiraGetCommentsReactor.class, ISSUE, null);
		List<Object> ids = new ArrayList<>();
		try (MockedStatic<HttpHelperUtility> http = mockStatic(HttpHelperUtility.class,
				call -> commentPage(call.getArgument(0)))) {
			for (Object comment : (List<?>) reactor.execute().getValue()) {
				ids.add(((Map<?, ?>) comment).get("commentId"));
			}
		}

		assertEquals(IntStream.range(0, 240).mapToObj(String::valueOf).toList(), ids);
	}

	/** Answers as Jira does for an issue with 240 comments: at most 100 a page. */
	private static String commentPage(String url) {
		Matcher asked = Pattern.compile("startAt=(\\d+)").matcher(url);
		int start = asked.find() ? Integer.parseInt(asked.group(1)) : 0;
		JSONArray comments = new JSONArray();
		IntStream.range(start, Math.min(start + 100, 240))
				.forEach(id -> comments.put(new JSONObject().put("id", String.valueOf(id))));
		return new JSONObject().put("startAt", start).put("maxResults", 100).put("total", 240).put("comments", comments)
				.toString();
	}

	@ParameterizedTest(name = "{0} without {1}")
	@CsvSource({ "list, owner", "list, repo", "get, owner", "get, repo", "get, number", "get_comments, owner",
			"get_comments, repo", "get_comments, number", "search, query", "list_labels, owner", "list_labels, repo",
			"list_collaborators, owner", "list_collaborators, repo" })
	void aMissingInputIsNamed(String action, String missing) throws Exception {
		assertMissing(GitHubReadIssuesReactor.class, action, "number".equals(missing) ? "issueNumber" : missing);
		assertMissing(GitHubReadPullRequestsReactor.class, action, "number".equals(missing) ? "pullNumber" : missing);
	}

	@ParameterizedTest
	@CsvSource({ "owner", "repo", "pullNumber" })
	void aMissingInputIsNamedToReadTheFilesOfAPullRequest(String missing) throws Exception {
		assertMissing(GitHubReadPullRequestsReactor.class, "get_files", missing);
	}

	private static void assertMissing(Class<?> type, String action, String missing) throws Exception {
		assertEquals(missing + " is required.",
				ConnectorReactorRunner.failure(type, with(without(GITHUB, missing), "action", action), null));
	}

	@ParameterizedTest(name = "{0}")
	@CsvSource({ "add_comment", "create", "update", "edit_comment", "delete_comment" })
	void anActionThatWritesIsRefused(String action) throws Exception {
		for (Class<?> type : List.of(GitHubReadIssuesReactor.class, GitHubReadPullRequestsReactor.class)) {
			String message = ConnectorReactorRunner.failure(type,
					with(with(GITHUB, "action", action), "body", "Looks good"), null);

			assertTrue(message.startsWith("Invalid action '" + action + "'. Valid values are: list, get, "), message);
		}
	}
}
