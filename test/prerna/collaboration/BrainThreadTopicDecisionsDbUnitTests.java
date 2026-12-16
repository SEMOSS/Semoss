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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.SystemEngineRegistry;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Filing and ignoring a thread's topics against an in-memory H2 Collaboration
 * schema: primary selection, duplicate candidates, validation before any write,
 * and the topic-choice review path.
 */
class BrainThreadTopicDecisionsDbUnitTests {

	private static final String THREAD = "thread-1";
	private static final String A = "topic-a";
	private static final String B = "topic-b";

	private Connection connection;
	private MockedStatic<SystemEngineRegistry> registry;
	private String ownerId;
	private String ownerType;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:collab_thread_decisions_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(engine.getPreparedStatement(anyString()))
				.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		registry = mockStatic(SystemEngineRegistry.class);
		registry.when(SystemEngineRegistry::getCollaborationDb).thenReturn(engine);
		try (Statement statement = connection.createStatement()) {
			for (Pair<String, List<Pair<String, String>>> table : new CollaborationOwlCreator(queryUtil)
					.getDBSchema()) {
				List<String> columns = new ArrayList<>();
				for (Pair<String, String> column : table.getValue1()) {
					String name = column.getValue0();
					columns.add((queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name) + " "
							+ column.getValue1());
				}
				statement.execute("CREATE TABLE " + table.getValue0() + " (" + String.join(", ", columns) + ")");
			}
		}
		AccessToken token = new AccessToken();
		token.setId("owner-" + UUID.randomUUID());
		token.setName("Owner");
		token.setProvider(AuthProvider.NATIVE);
		User user = new User();
		user.setAccessToken(token);
		Pair<String, String> owner = User.getPrimaryUserIdAndTypePair(user);
		ownerId = owner.getValue0();
		ownerType = owner.getValue1();
		for (String topic : List.of(A, B)) {
			sql("INSERT INTO BRAIN_TOPIC (OWNER_ID, OWNER_TYPE, TOPIC_ID, NAME, STATUS) VALUES (?, ?, ?, ?, 'active')",
					ownerId, ownerType, topic, topic);
		}
		sql("INSERT INTO BRAIN_THREAD (OWNER_ID, OWNER_TYPE, THREAD_ID, SOURCE, SUBJECT, MUTED, AUTOMATED, "
				+ "LAST_MESSAGE_AT) VALUES (?, ?, ?, 'email', ?, false, false, ?)", ownerId, ownerType, THREAD,
				"Subject", Timestamp.valueOf("2026-10-20 10:00:00"));
	}

	@AfterEach
	void tearDown() throws Exception {
		registry.close();
		connection.close();
	}

	@Test
	void confirmFilesEveryCandidateAndMakesTheFirstPrimaryWhenNonePrimary() throws Exception {
		BrainThreadTopicDecisions.fileToMultipleTopics(ownerId, ownerType, THREAD, List.of(A, B), null);

		assertEquals(List.of(A, B), topics());
		assertEquals(List.of(A), primaries());
	}

	@Test
	void confirmKeepsTheCurrentPrimary() throws Exception {
		link(B, true);

		BrainThreadTopicDecisions.fileToMultipleTopics(ownerId, ownerType, THREAD, List.of(A, B), null);

		assertEquals(List.of(B), primaries());
	}

	@Test
	void aSingleSelectionBecomesThePrimaryAndDemotesTheOthers() throws Exception {
		link(B, true);

		BrainThreadTopicDecisions.fileToMultipleTopics(ownerId, ownerType, THREAD, List.of(A), A);

		assertEquals(List.of(A), primaries());
	}

	@Test
	void duplicateCandidatesAreFiledOnce() throws Exception {
		BrainThreadTopicDecisions.fileToMultipleTopics(ownerId, ownerType, THREAD, List.of(A, A, B), null);

		assertEquals(List.of(A, B), topics());
	}

	@Test
	void anUnknownTopicFilesNothing() throws Exception {
		assertThrows(IllegalArgumentException.class, () -> BrainThreadTopicDecisions.fileToMultipleTopics(ownerId,
				ownerType, THREAD, List.of(A, "missing"), null));

		assertEquals(List.of(), topics());
	}

	@Test
	void aPrimaryOutsideTheFiledTopicsFilesNothing() throws Exception {
		assertThrows(IllegalArgumentException.class,
				() -> BrainThreadTopicDecisions.fileToMultipleTopics(ownerId, ownerType, THREAD, List.of(A), B));

		assertEquals(List.of(), topics());
	}

	@Test
	void anUnknownThreadFilesNothing() {
		assertThrows(IllegalArgumentException.class, () -> BrainThreadTopicDecisions.fileToMultipleTopics(ownerId,
				ownerType, "missing-thread", List.of(A), null));
	}

	@Test
	void ignoreRecordsEveryCandidate() {
		BrainThreadTopicDecisions.ignoreThreadForTopics(ownerId, ownerType, THREAD, List.of(A, B));

		assertEquals(Set.of(A, B), BrainThreadTopicDecisions.rejected(ownerId, ownerType, THREAD));
	}

	@Test
	void anUnknownTopicIgnoresNothing() {
		assertThrows(IllegalArgumentException.class, () -> BrainThreadTopicDecisions.ignoreThreadForTopics(ownerId,
				ownerType, THREAD, List.of(A, "missing")));

		assertEquals(Set.of(), BrainThreadTopicDecisions.rejected(ownerId, ownerType, THREAD));
	}

	@Test
	void aSingleTopicChoiceFilesTheTopicChosenByItsName() throws Exception {
		sql("UPDATE BRAIN_TOPIC SET NAME = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND TOPIC_ID = ?", "Alpha", ownerId,
				ownerType, A);
		Map<String, Object> added = BrainReviewUtils.addReview(ownerId, ownerType, BrainReviewUtils.TOPIC_CHOICE,
				"thread", THREAD, "choice", Map.of("candidates", List.of(A, B)));
		String reviewId = (String) ((Map<?, ?>) added.get("review")).get("id");

		BrainReviewUtils.resolveReview(ownerId, ownerType, reviewId, "Alpha", null, "user");

		assertEquals(List.of(A), topics());
		assertEquals(List.of(A), primaries());
	}

	// [topic ids] of the thread's links
	private List<String> topics() throws Exception {
		return strings("SELECT TOPIC_ID FROM BRAIN_THREAD_TOPIC WHERE THREAD_ID = ? ORDER BY TOPIC_ID");
	}

	private List<String> primaries() throws Exception {
		return strings("SELECT TOPIC_ID FROM BRAIN_THREAD_TOPIC WHERE THREAD_ID = ? AND IS_PRIMARY = TRUE "
				+ "ORDER BY TOPIC_ID");
	}

	private void link(String topicId, boolean primary) throws Exception {
		sql("INSERT INTO BRAIN_THREAD_TOPIC (OWNER_ID, OWNER_TYPE, THREAD_ID, TOPIC_ID, SOURCE, CONFIDENCE, "
				+ "IS_PRIMARY, CHANGED_BY) VALUES (?, ?, ?, ?, 'you', 90, ?, 'you')", ownerId, ownerType, THREAD,
				topicId, primary);
	}

	private List<String> strings(String sql) throws Exception {
		List<String> values = new ArrayList<>();
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			statement.setString(1, THREAD);
			try (ResultSet rs = statement.executeQuery()) {
				while (rs.next()) {
					values.add(rs.getString(1));
				}
			}
		}
		return values;
	}

	private void sql(String sql, Object... params) throws Exception {
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			for (int i = 0; i < params.length; i++) {
				statement.setObject(i + 1, params[i]);
			}
			statement.executeUpdate();
		}
	}
}
