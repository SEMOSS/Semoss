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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.io.connector.github.GitHubWebhookDeliveriesReactor;
import prerna.io.connector.google.gmail.GoogleGmailSaveDraftReactor;
import prerna.io.connector.google.gmail.GoogleGmailSendMailReactor;
import prerna.io.connector.jira.JiraCreateIssueReactor;
import prerna.io.connector.jira.JiraUpdateIssueReactor;
import prerna.io.connector.ms.outlook.MicrosoftOutlookSaveDraftReactor;
import prerna.io.connector.ms.outlook.MicrosoftOutlookSendMailReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsCreateChatReactor;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Checks that the tool a connector reactor advertises says what the reactor
 * accepts.
 *
 * <p>
 * A model only sees the schema, so a limit it leaves out is one the model finds
 * by failing, and a limit it states wrongly turns away a call that works. The
 * reactors are found by scanning, and each limit is read from the schema and
 * then tried on the reactor: a value inside it goes on to the provider and a
 * value outside it is refused before that.
 * </p>
 */
class ConnectorReactorSchemaTest {

	/** The file a reactor that uploads one is pointed at. */
	private static final String FILE = "report.txt";

	private static final Map<String, Object> EVENT_TIMES = Map.of("start", "2026-12-28T09:00:00Z", "end",
			"2026-12-28T10:00:00Z");

	/**
	 * Inputs that get each reactor as far as its provider, by reactor. The key a
	 * test is trying takes the place of the one here. A reactor that needs none is
	 * left out.
	 */
	private static final Map<String, Map<String, Object>> INPUTS = Map.ofEntries(
			Map.entry("GitHubBranchReactor", Map.of("action", "list", "owner", "acme", "repo", "app")),
			Map.entry("GitHubIssueReactor", Map.of("action", "get", "owner", "acme", "repo", "app", "issueNumber", 1)),
			Map.entry("GitHubListBranchesReactor", Map.of("owner", "acme", "repo", "app")),
			Map.entry("GitHubPullRequestReactor",
					Map.of("action", "get", "owner", "acme", "repo", "app", "pullNumber", 1)),
			Map.entry("GitHubReadIssuesReactor",
					Map.of("action", "get", "owner", "acme", "repo", "app", "issueNumber", 1)),
			Map.entry("GitHubReadPullRequestsReactor",
					Map.of("action", "get", "owner", "acme", "repo", "app", "pullNumber", 1)),
			Map.entry("GitHubRepoReactor", Map.of("action", "list_orgs")),
			Map.entry("GoogleCalendarCreateEventReactor", EVENT_TIMES),
			Map.entry("GoogleCalendarRespondToEventReactor", Map.of("id", "event")),
			Map.entry("GoogleCalendarUpdateEventReactor", with(EVENT_TIMES, "id", "event")),
			Map.entry("GoogleGmailForwardMailReactor", Map.of("id", "message")),
			Map.entry("JiraAttachmentReactor", Map.of("action", "get", "jiraid", "APP-1")),
			Map.entry("JiraCommentReactor", Map.of("action", "get", "jiraid", "APP-1")),
			Map.entry("JiraIssueLinkReactor", Map.of("action", "unlink", "linkId", "1")),
			Map.entry("JiraSearchReactor", Map.of("jql", "project = APP")),
			Map.entry("JiraWorklogReactor", Map.of("action", "get", "jiraid", "APP-1")),
			Map.entry("MicrosoftCalendarCreateEventReactor", EVENT_TIMES),
			Map.entry("MicrosoftCalendarRespondToEventReactor", Map.of("id", "event")),
			Map.entry("MicrosoftCalendarUpdateEventReactor", with(EVENT_TIMES, "id", "event")),
			Map.entry("MicrosoftOneDriveCreateFolderReactor", Map.of("name", "Reports")),
			Map.entry("MicrosoftOneDriveSearchFilesReactor", Map.of("search", "report")),
			Map.entry("MicrosoftOneDriveShareFileReactor", Map.of("itemId", "item")),
			Map.entry("MicrosoftOneDriveUploadFileReactor", Map.of("filePath", FILE)),
			Map.entry("MicrosoftOutlookForwardMailReactor", Map.of("id", "message")),
			Map.entry("MicrosoftTeamsCreateChatReactor", Map.of("members", "ada@example.com")),
			Map.entry("MicrosoftTeamsGetChannelMessageReactor",
					Map.of("teamId", "team", "channelId", "channel", "messageId", "message")),
			Map.entry("MicrosoftTeamsGetChatMessageReactor", Map.of("chatId", "chat", "messageId", "message")),
			Map.entry("MicrosoftTeamsListChannelMessagesReactor", Map.of("teamId", "team", "channelId", "channel")),
			Map.entry("MicrosoftTeamsListChannelsReactor", Map.of("teamId", "team")),
			Map.entry("MicrosoftTeamsListChatMessagesReactor", Map.of("chatId", "chat")),
			Map.entry("MicrosoftTeamsListFilesReactor", Map.of("teamId", "team", "channelId", "channel")),
			Map.entry("MicrosoftTeamsSearchMessagesReactor", Map.of("search", "report")),
			Map.entry("MicrosoftTeamsSendChatMessageReactor", Map.of("chatId", "chat", "message", "Hello")),
			Map.entry("MicrosoftTeamsUploadFileReactor",
					Map.of("teamId", "team", "channelId", "channel", "filePath", FILE)));

	/**
	 * Numbers that have no lowest value, by reactor. The reactor corrects one that
	 * is too low, or ServiceNow is left to answer for it, so the call works and the
	 * schema has nothing to turn away.
	 */
	private static final Map<String, Set<String>> UNLIMITED_NUMBERS = Map.of("GitHubBranchReactor",
			Set.of("page", "perPage"), "GitHubIssueReactor", Set.of("page", "perPage"), "GitHubPullRequestReactor",
			Set.of("page", "perPage"), "GitHubRepoReactor", Set.of("page", "perPage"), "GitHubWebhookDeliveriesReactor",
			Set.of("limit"), "JiraSearchReactor", Set.of("maxResults"), "ServiceNowRetrieveRecordsReactor",
			Set.of("limit"));

	/**
	 * Keys that take text, in the connectors other than mail and calendar, whose
	 * own are in {@link ConnectorReactorParityTest}.
	 *
	 * <p>
	 * An id made of digits is text too: a comment id is longer than the largest
	 * number a tool call can carry into a pixel, which has no way to write 2.5E9.
	 * {@code assignees} and {@code labels} are one comma separated value.
	 * </p>
	 */
	private static final Set<String> TEXT_KEYS = Set.of("action", "alias", "assignee", "assignees", "attachmentId",
			"base", "before", "body", "branch", "channelId", "chatId", "chatType", "clientId", "clientSecret",
			"comment", "commentId", "conflictBehavior", "content", "driveId", "expirationDateTime", "fileName",
			"filePath", "folderPath", "fromBranch", "head", "id", "instanceURL", "instanceUrl", "inwardIssue",
			"issuetypeid", "itemId", "jiraid", "jql", "labels", "linkId", "linkType", "message", "messageId", "name",
			"nextPageToken", "outwardIssue", "owner", "password", "path", "person", "project", "promptTitle", "query",
			"recordId", "replyId", "replyToId", "repo", "sObjectName", "scope", "search", "shareUrl", "soqlQuery",
			"soslQuery", "started", "state", "subject", "sysId", "table", "teamId", "timeSpent", "title", "topic",
			"userProfileUrl", "username", "worklogId");

	@TempDir
	private Path insightFolder;

	@ParameterizedTest(name = "{0} {1}")
	@MethodSource("fixedValueKeys")
	void everyFixedValueIsAcceptedAndAnyOtherIsRefused(String reactor, String key, Class<?> type) throws Exception {
		List<String> accepted = ConnectorReactorRunner.advertisedKeys(type).getJSONObject(key).getJSONArray("enum")
				.toList().stream().map(String::valueOf).toList();
		// a reactor that refuses a value lists the ones it takes, so the list is what
		// tells that refusal from any other
		String listed = String.join(", ", accepted);

		for (String value : accepted) {
			String message = failure(type, key, value);
			assertFalse(message.contains(listed), reactor + " refuses the " + key + " " + value + ": " + message);
		}
		String message = failure(type, key, "somethingElse");
		assertTrue(message.contains(listed), reactor + " does not refuse an unknown " + key + ": " + message);
	}

	@ParameterizedTest(name = "{0} {1}")
	@MethodSource("limitedNumberKeys")
	void theAdvertisedMinimumIsTheLowestValueAccepted(String reactor, String key, Class<?> type) throws Exception {
		int minimum = ConnectorReactorRunner.advertisedKeys(type).getJSONObject(key).getInt("minimum");

		// one below it is refused by name before the provider is called
		String belowMinimum = failure(type, key, minimum - 1);
		assertFalse(belowMinimum.contains(ConnectorReactorRunner.PROVIDER_CALLED), belowMinimum);
		assertTrue(belowMinimum.toLowerCase(Locale.ROOT).contains(key.toLowerCase(Locale.ROOT)), belowMinimum);
		// a whole number read from JSON can arrive as 1.0, which is the same number
		assertAccepted(failure(type, key, minimum));
		assertAccepted(failure(type, key, Double.valueOf(minimum)));
	}

	@ParameterizedTest(name = "{0} {1}")
	@MethodSource("correctedNumberKeys")
	void aNumberThatIsCorrectedIsNeverRefused(String reactor, String key, Class<?> type) throws Exception {
		assertAccepted(failure(type, key, -1));
		assertAccepted(failure(type, key, 5));
		assertAccepted(failure(type, key, 5.0));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("otherReactors")
	void everyNumberSaysItsLowestValueUnlessItHasNone(Class<?> type) throws Exception {
		JSONObject keys = ConnectorReactorRunner.advertisedKeys(type);
		Set<String> unlimited = UNLIMITED_NUMBERS.getOrDefault(type.getSimpleName(), Set.of());
		for (String key : keys.keySet()) {
			if ("integer".equals(keys.getJSONObject(key).getString("type"))) {
				assertEquals(!unlimited.contains(key), keys.getJSONObject(key).has("minimum"),
						type.getSimpleName() + " " + key + " needs a minimum when the reactor refuses a low value, "
								+ "or a place in UNLIMITED_NUMBERS here when it does not");
			}
		}
	}

	@ParameterizedTest(name = "{0} {1}")
	@MethodSource("limitedListKeys")
	void theAdvertisedListSizeIsWhatIsAccepted(String reactor, String key, Class<?> type) throws Exception {
		JSONObject schema = ConnectorReactorRunner.advertisedKeys(type).getJSONObject(key);
		if (schema.has("minItems")) {
			int fewest = schema.getInt("minItems");
			assertRefused(failure(type, key, entries(key, fewest - 1)));
			assertAccepted(failure(type, key, entries(key, fewest)));
		}
		if (schema.has("maxItems")) {
			int most = schema.getInt("maxItems");
			assertAccepted(failure(type, key, entries(key, most)));
			assertRefused(failure(type, key, entries(key, most + 1)));
		}
	}

	@Test
	void aListIsReadHoweverItArrives() throws Exception {
		List<String> people = List.of("ada@example.com", "grace@example.com");
		// a pixel list is several values, a value computed by another reactor is one
		// list, and a pixel written by hand can hold one comma separated value
		for (Object members : List.of(people, new NounMetadata(people, PixelDataType.VECTOR),
				String.join(", ", people))) {
			String message = ConnectorReactorRunner.failure(MicrosoftTeamsCreateChatReactor.class,
					Map.of("members", members, "chatType", "oneOnOne"), null);
			// a one on one chat takes one other person, so the refusal counts them
			assertTrue(message.contains("2 others"), message);
		}
	}

	@ParameterizedTest
	@ValueSource(classes = { JiraCreateIssueReactor.class, JiraUpdateIssueReactor.class })
	void jiraFieldsAreAdvertisedAsTheMapTheyAreReadFrom(Class<?> type) throws Exception {
		JSONObject schema = ConnectorReactorRunner.advertisedKeys(type).getJSONObject("paramMap");
		assertEquals("object", schema.getString("type"));
		assertEquals(1, schema.getInt("minProperties"));

		Map<String, Object> issue = Map.of("jiraid", "APP-1");
		assertAccepted(
				ConnectorReactorRunner.failure(type, with(issue, "paramMap", Map.of("summary", "Broken link")), null));
		assertRefused(ConnectorReactorRunner.failure(type, with(issue, "paramMap", Map.of()), null));
		// the same fields as text are not a map, which is why the type matters
		assertRefused(
				ConnectorReactorRunner.failure(type, with(issue, "paramMap", "{\"summary\": \"Broken link\"}"), null));
	}

	@ParameterizedTest
	@ValueSource(classes = { MicrosoftOutlookSendMailReactor.class, GoogleGmailSendMailReactor.class })
	void aBodyIsRequiredToSendAnEmail(Class<?> type) throws Exception {
		assertEquals(List.of("body"), required(type));
		String message = ConnectorReactorRunner.failure(type, Map.of("to", "ada@example.com", "subject", "Hello"),
				null);
		assertEquals("Required input(s) missing: body", message);
	}

	@ParameterizedTest
	@ValueSource(classes = { MicrosoftOutlookSaveDraftReactor.class, GoogleGmailSaveDraftReactor.class })
	void nothingIsRequiredToSaveADraft(Class<?> type) throws Exception {
		assertEquals(List.of(), required(type));
	}

	@Test
	void aProjectIsRequiredToReadWebhookDeliveries() throws Exception {
		assertEquals(List.of("project"), required(GitHubWebhookDeliveriesReactor.class));
		assertEquals("Required input(s) missing: project",
				ConnectorReactorRunner.failure(GitHubWebhookDeliveriesReactor.class, Map.of("limit", 5), null));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("otherReactors")
	void everyKeyThatIsNotTextDeclaresItsType(Class<?> type) throws Exception {
		JSONObject keys = ConnectorReactorRunner.advertisedKeys(type);
		for (String key : keys.keySet()) {
			assertTrue(!"string".equals(keys.getJSONObject(key).getString("type")) || TEXT_KEYS.contains(key),
					type.getSimpleName() + " publishes " + key + " as text. Give it a type in its reactor definition, "
							+ "or add it to TEXT_KEYS here when it does take text.");
		}
	}

	/** Every key that takes one of a fixed set of words. */
	private static List<Arguments> fixedValueKeys() throws ReflectiveOperationException {
		return keys(ConnectorReactorRunner.reactors(AbstractReactor.class), schema -> schema.has("enum"));
	}

	/** Every key whose list has a smallest or largest size. */
	private static List<Arguments> limitedListKeys() throws ReflectiveOperationException {
		return keys(ConnectorReactorRunner.reactors(AbstractReactor.class),
				schema -> schema.has("minItems") || schema.has("maxItems"));
	}

	/** Every number with a lowest value, outside mail and calendar. */
	private static List<Arguments> limitedNumberKeys() throws ReflectiveOperationException {
		return keys(otherReactors(), schema -> schema.has("minimum"));
	}

	/**
	 * Every number without a lowest value whose reactor has {@link #INPUTS}. The
	 * others need a database to get as far as their service.
	 */
	private static List<Arguments> correctedNumberKeys() throws ReflectiveOperationException {
		return keys(otherReactors().stream().filter(type -> INPUTS.containsKey(type.getSimpleName())).toList(),
				schema -> "integer".equals(schema.getString("type")) && !schema.has("minimum"));
	}

	/**
	 * Every connector reactor that is not a mail or calendar one. The numbers and
	 * types of those are shared by every operation, and
	 * {@link ConnectorReactorParityTest} checks them.
	 */
	private static List<Class<?>> otherReactors() {
		return ConnectorReactorRunner.reactors(AbstractReactor.class).stream()
				.filter(type -> !AbstractConnectorAppReactor.class.isAssignableFrom(type)).toList();
	}

	/**
	 * Picks keys out of the tools reactors advertise.
	 *
	 * @param reactors the reactors
	 * @param wanted   whether the schema of a key is one to pick
	 * @return the reactor's name, the key and the reactor, for each key picked
	 */
	private static List<Arguments> keys(List<Class<?>> reactors, Predicate<JSONObject> wanted)
			throws ReflectiveOperationException {
		List<Arguments> picked = new ArrayList<>();
		for (Class<?> type : reactors) {
			JSONObject keys = ConnectorReactorRunner.advertisedKeys(type);
			for (String key : keys.keySet()) {
				if (wanted.test(keys.getJSONObject(key))) {
					picked.add(Arguments.of(type.getSimpleName(), key, type));
				}
			}
		}
		return picked;
	}

	/**
	 * Runs a reactor with one value for the key being tried and {@link #INPUTS} for
	 * the rest.
	 *
	 * @param type  the reactor to run
	 * @param key   the key being tried
	 * @param value the value to pass for it
	 * @return the message the reactor failed with
	 */
	private String failure(Class<?> type, String key, Object value) throws IOException, ReflectiveOperationException {
		Files.writeString(this.insightFolder.resolve(FILE), "text");
		Map<String, Object> inputs = with(INPUTS.getOrDefault(type.getSimpleName(), Map.of()), key, value);
		return ConnectorReactorRunner.failure(type, inputs, this.insightFolder);
	}

	/**
	 * Makes a list the reactor takes when its size is right.
	 *
	 * @param key  the key the list is for
	 * @param size how many entries it has
	 * @return the list
	 */
	private List<String> entries(String key, int size) throws IOException {
		List<String> entries = new ArrayList<>();
		for (int i = 1; i <= size; i++) {
			switch (key) {
			// a Google Calendar event color
			case "categories" -> entries.add(String.valueOf(i));
			case "imagePaths" -> {
				String name = "picture" + i + ".png";
				Files.writeString(this.insightFolder.resolve(name), "picture");
				entries.add(name);
			}
			default -> entries.add("person" + i + "@example.com");
			}
		}
		return entries;
	}

	private static Map<String, Object> with(Map<String, Object> inputs, String key, Object value) {
		Map<String, Object> all = new HashMap<>(inputs);
		all.put(key, value);
		return all;
	}

	private static List<String> required(Class<?> type) throws ReflectiveOperationException {
		return ConnectorReactorRunner.create(type).asMcpTool().getJSONObject("inputSchema").getJSONArray("required")
				.toList().stream().map(String::valueOf).toList();
	}

	private static void assertAccepted(String message) {
		assertTrue(message.contains(ConnectorReactorRunner.PROVIDER_CALLED), message);
	}

	private static void assertRefused(String message) {
		assertFalse(message.contains(ConnectorReactorRunner.PROVIDER_CALLED), message);
	}
}
