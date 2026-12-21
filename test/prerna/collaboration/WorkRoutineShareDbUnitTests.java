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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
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
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.ds.py.PyUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.io.connector.ms.MicrosoftGraphCredentialStore;
import prerna.io.connector.ms.MicrosoftGraphSubscriptionRegistry;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.reactor.automation.run.AutomationRunStore;
import prerna.reactor.automation.run.RunAutomationDefinitionReactor;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class WorkRoutineShareDbUnitTests {
	private static final String NATIVE = AuthProvider.NATIVE.getLabel();
	private static final String MICROSOFT = AuthProvider.MICROSOFT.getLabel();
	private static final Map<String, Object> SALES_DB = Map.of("id", "sales-db", "name", "Sales DB", "type", "DATABASE");
	private static final Map<String, Object> HR_DB = Map.of("id", "hr-db", "name", "HR", "type", "DATABASE");

	private Connection connection;
	private final List<MockedStatic<?>> statics = new ArrayList<>();
	// the accounts the server holds that are not locked, by id and login type
	private final Map<String, Map<String, Object>> accounts = new HashMap<>();
	private MockedStatic<WorkRoutineDocuments> documents;
	private MockedStatic<SecurityEngineUtils> engines;
	private MockedStatic<SecurityProjectUtils> projects;
	private User sharer;
	private User recipient;
	private User other;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:routine_share_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(engine.getPreparedStatement(anyString()))
				.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		open(SystemEngineRegistry.class).when(SystemEngineRegistry::getCollaborationDb).thenReturn(engine);
		try (Statement statement = connection.createStatement()) {
			for (Pair<String, List<Pair<String, String>>> table : new CollaborationOwlCreator(queryUtil)
					.getDBSchema()) {
				List<String> columns = new ArrayList<>();
				for (Pair<String, String> column : table.getValue1()) {
					// quoted as the server quotes them: H2 2.x reserves words such as VALUE
					String name = column.getValue0();
					columns.add((queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name) + " "
							+ column.getValue1());
				}
				statement.execute("CREATE TABLE " + table.getValue0() + " (" + String.join(", ", columns) + ")");
			}
		}
		// what saving and loading a routine reads, as WorkInboxRoutineUnitTests sets it up
		open(Utility.class).when(Utility::getCurrentSqlTimestampUTC)
				.thenAnswer(call -> java.sql.Timestamp.valueOf(java.time.LocalDateTime.now(java.time.ZoneOffset.UTC)));
		open(BrainTopicModel.class);
		open(MicrosoftGraphSubscriptionRegistry.class);
		open(MicrosoftGraphCredentialStore.class);
		MockedStatic<PyUtils> python = open(PyUtils.class);
		python.when(PyUtils::pyEnabled).thenReturn(true);
		python.when(() -> PyUtils.isValidPythonVariableName(anyString())).thenCallRealMethod();
		BrainMailHeaderSource headerSource = mock(BrainMailHeaderSource.class);
		open(BrainMailHeaderSource.class).when(BrainMailHeaderSource::current).thenReturn(headerSource);
		open(RunAutomationDefinitionReactor.class);
		open(AutomationRunStore.class);
		// a routine's runs and its documents live outside the Teamwork database
		open(WorkRoutineRoom.class);
		open(BrainMailWebhook.class);
		documents = open(WorkRoutineDocuments.class);
		open(SecurityQueryUtils.class).when(() -> SecurityQueryUtils.getUnlockedUser(anyString(), anyString()))
				.thenAnswer(call -> accounts.get(call.getArgument(0) + "|" + call.getArgument(1)));
		// nobody can use any skill, tool or agent until a test says so
		open(SkillProjects.class).when(() -> SkillProjects.isSkillProject(anyString())).thenReturn(true);
		open(ModelInferenceLogsUtils.class).when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(anyString()))
				.thenReturn(Map.of());
		engines = open(SecurityEngineUtils.class);
		projects = open(SecurityProjectUtils.class);
		sharer = person("sharer-one");
		recipient = person("recipient-one");
		other = person("other-one");
	}

	@AfterEach
	void tearDown() throws Exception {
		for (MockedStatic<?> mock : statics.reversed()) {
			mock.close();
		}
		connection.close();
	}

	@Test
	void onlyTheOwnerSharesAndOnlyWithOtherPeoplesAccounts() {
		String routineId = routine(sharer, Map.of());

		// someone else's routine is not theirs to share, list or take back
		assertThrows(IllegalArgumentException.class,
				() -> WorkRoutineShare.share(other, routineId, List.of(named("recipient-one", NATIVE)), null));
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.shares(other, routineId));
		assertThrows(IllegalArgumentException.class,
				() -> WorkRoutineShare.unshare(other, routineId, List.of(named("recipient-one", NATIVE))));
		// no account that is not locked, an id with no login type, the same id under another type, and a bare id
		for (Object person : List.of(named("nobody", NATIVE), Map.of("userId", "recipient-one"),
				named("recipient-one", MICROSOFT), "recipient-one")) {
			assertThrows(IllegalArgumentException.class,
					() -> WorkRoutineShare.share(sharer, routineId, List.of(person), null), String.valueOf(person));
		}
		// the sharer themself, under any login they are signed in with
		account("ms-sharer", MICROSOFT);
		sharer.setAccessToken(token("ms-sharer", AuthProvider.MICROSOFT));
		for (Map<String, Object> own : List.of(named("sharer-one", NATIVE), named("ms-sharer", MICROSOFT))) {
			assertEquals("This routine is already yours", assertThrows(IllegalArgumentException.class,
					() -> WorkRoutineShare.share(sharer, routineId, List.of(own), null)).getMessage());
		}
		// one refused person refuses the whole call
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.share(sharer, routineId,
				List.of(named("recipient-one", NATIVE), named("nobody", NATIVE)), null));
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE"));

		// sharing twice with a person is one offer
		WorkRoutineShare.share(sharer, routineId, List.of(named("recipient-one", NATIVE)), null);
		Map<String, Object> shares = WorkRoutineShare.share(sharer, routineId,
				List.of(named("recipient-one", NATIVE), named("other-one", NATIVE)), null);
		assertEquals(2, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE"));
		List<?> people = (List<?>) shares.get("people");
		assertEquals(Set.of("recipient-one", "other-one"),
				Set.of(((Map<?, ?>) people.get(0)).get("userId"), ((Map<?, ?>) people.get(1)).get("userId")));
		Map<?, ?> first = (Map<?, ?>) people.get(0);
		assertEquals(Set.of("userId", "userType", "name", "email", "sharedAt"), first.keySet());
		assertEquals(NATIVE, first.get("userType"));
		assertEquals(false, shares.get("documents"));

		// more people than a routine can be shared with, counting the ones it already is
		List<Map<String, Object>> many = new ArrayList<>();
		for (int i = 0; i < WorkRoutineShare.MAX_PEOPLE - 1; i++) {
			account("person-" + i, NATIVE);
			many.add(named("person-" + i, NATIVE));
		}
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.share(sharer, routineId, many, null));
		assertEquals(2, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE"));
		WorkRoutineShare.share(sharer, routineId, many.subList(0, WorkRoutineShare.MAX_PEOPLE - 2), null);
		assertEquals(WorkRoutineShare.MAX_PEOPLE, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE"));

		// someone locked after they were named is still listed, so the owner can take them off
		accounts.remove("other-one|" + NATIVE);
		assertEquals(WorkRoutineShare.MAX_PEOPLE, ((List<?>) WorkRoutineShare.shares(sharer, routineId).get("people")).size());
		assertEquals(WorkRoutineShare.MAX_PEOPLE - 1, ((List<?>) WorkRoutineShare
				.unshare(sharer, routineId, List.of(named("other-one", NATIVE))).get("people")).size());
	}

	@Test
	void thePersonNamedSeesOnlyWhatTheyNeedAndNobodyElseSeesOrTakesIt() {
		projects.when(() -> SecurityProjectUtils.userCanViewProject(sharer, "private-skill")).thenReturn(true);
		String routineId = routine(sharer, Map.of("skills", List.of("private-skill")));
		// named under their Microsoft login while they are signed in with their native one first
		account("ms-recipient", MICROSOFT);
		recipient.setAccessToken(token("ms-recipient", AuthProvider.MICROSOFT));
		WorkRoutineShare.share(sharer, routineId, List.of(named("ms-recipient", MICROSOFT)), null);

		List<Map<String, Object>> shared = WorkRoutineShare.sharedWith(recipient);
		assertEquals(1, shared.size());
		Map<String, Object> entry = shared.get(0);
		// nothing of the sharer's account, results or files, and no skill, tool or agent by name
		assertEquals(Set.of("shareId", "sharedBy", "name", "prompt", "days", "time", "delivery", "documents", "leftOut",
				"sharedAt", "addedAt"), entry.keySet());
		assertEquals("Name of sharer-one", entry.get("sharedBy"));
		assertEquals("Pipeline", entry.get("name"));
		assertEquals("Summarize the pipeline", entry.get("prompt"));
		assertEquals(1, entry.get("leftOut"));
		assertNull(entry.get("addedAt"));
		assertFalse(String.valueOf(entry).contains("private-skill"));
		assertFalse(String.valueOf(entry).contains(routineId));

		// the offer is read as the routine is now
		WorkCustomRoutine.save(sharer, routineId, Map.of("prompt", "Summarize the pipeline by region"));
		assertEquals("Summarize the pipeline by region", WorkRoutineShare.sharedWith(recipient).get(0).get("prompt"));

		// nobody else sees it, adds it or takes it off the person's list
		String shareId = (String) entry.get("shareId");
		assertEquals(List.of(), WorkRoutineShare.sharedWith(other));
		assertEquals(List.of(), WorkRoutineShare.sharedWith(sharer));
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.add(other, shareId, "UTC"));
		WorkRoutineShare.remove(other, shareId);
		assertEquals(1, WorkRoutineShare.sharedWith(recipient).size());
		assertEquals(1, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_CUSTOM_ROUTINE"));

		// an offer from someone whose account is locked is not one to take
		accounts.remove("sharer-one|" + NATIVE);
		assertEquals(List.of(), WorkRoutineShare.sharedWith(recipient));
		account("sharer-one", NATIVE);

		// the person's own Remove
		WorkRoutineShare.remove(recipient, shareId);
		assertEquals(List.of(), WorkRoutineShare.sharedWith(recipient));
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.add(recipient, shareId, "UTC"));
	}

	@Test
	void addingMakesTheirOwnRoutineTurnedOffInTheirTimeZoneWithoutWhatTheyCannotUse() {
		for (String projectId : List.of("shared-skill", "private-skill", "sharer-agent")) {
			projects.when(() -> SecurityProjectUtils.userCanViewProject(sharer, projectId)).thenReturn(true);
		}
		engines.when(() -> SecurityEngineUtils.userCanViewEngine(eq(sharer), anyString())).thenReturn(true);
		projects.when(() -> SecurityProjectUtils.userCanViewProject(recipient, "shared-skill")).thenReturn(true);
		engines.when(() -> SecurityEngineUtils.userCanViewEngine(recipient, "sales-db")).thenReturn(true);
		String routineId = routine(sharer, Map.of("skills", List.of("shared-skill", "private-skill"), "tools",
				List.of(SALES_DB, HR_DB), "agentId", "sharer-agent", "days", List.of("MON", "THU")));
		WorkRoutineShare.share(sharer, routineId, List.of(named("recipient-one", NATIVE)), null);
		Map<String, Object> entry = WorkRoutineShare.sharedWith(recipient).get(0);
		assertEquals(3, entry.get("leftOut"));

		Map<String, Object> added = WorkRoutineShare.add(recipient, (String) entry.get("shareId"), "Europe/Berlin");
		Map<?, ?> copy = (Map<?, ?>) added.get("routine");
		assertNotEquals(routineId, copy.get("id"));
		assertEquals(false, copy.get("enabled"));
		assertEquals("Europe/Berlin", copy.get("timezone"));
		assertEquals("Pipeline", copy.get("name"));
		assertEquals("Summarize the pipeline", copy.get("prompt"));
		assertEquals("07:30", copy.get("time"));
		assertEquals(List.of("MON", "THU"), copy.get("days"));
		assertEquals("teams", copy.get("delivery"));
		assertEquals(List.of("shared-skill"), copy.get("skills"));
		assertEquals(List.of(SALES_DB), copy.get("tools"));
		assertEquals("", copy.get("agentId"));
		assertEquals(3, added.get("leftOut"));
		// documents the sharer did not include are never read
		assertEquals(List.of(), added.get("documents"));
		assertEquals(false, added.get("documentsError"));
		documents.verify(() -> WorkRoutineDocuments.copyShared(any(), anyString(), any(), anyString()), never());
		assertEquals(1, CollaborationDbUtils.count(
				"SELECT COUNT(*) FROM WORK_CUSTOM_ROUTINE WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ROUTINE_ID = ?",
				"recipient-one", NATIVE, copy.get("id")));
		assertNotNull(WorkRoutineShare.sharedWith(recipient).get(0).get("addedAt"));

		// nothing links the two afterwards
		WorkCustomRoutine.save(sharer, routineId, Map.of("prompt", "Something else"));
		WorkRoutineShare.unshare(sharer, routineId, List.of(named("recipient-one", NATIVE)));
		assertEquals("Summarize the pipeline",
				WorkRoutine.get(WorkCustomRoutine.KIND, recipient, (String) copy.get("id")).get("prompt"));
	}

	@Test
	void theDocumentsGoAlongOnlyWhenTheSharerIncludedThemAndAFailedCopyKeepsTheRoutine() throws Exception {
		String routineId = routine(sharer, Map.of());
		// a routine with no documents has none to include, whatever was asked
		assertEquals(false, WorkRoutineShare
				.share(sharer, routineId, List.of(named("recipient-one", NATIVE)), true).get("documents"));

		documents.when(() -> WorkRoutineDocuments.fileNames(sharer, routineId)).thenReturn(List.of("a.pdf", "b.csv"));
		// the tick alone, for everyone the routine is shared with, and for the people named after it
		Map<String, Object> shares = WorkRoutineShare.share(sharer, routineId, List.of(), true);
		assertEquals(true, shares.get("documents"));
		assertEquals(List.of("a.pdf", "b.csv"), shares.get("documentNames"));
		WorkRoutineShare.share(sharer, routineId, List.of(named("other-one", NATIVE)), null);
		assertEquals(2, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE WHERE DOCUMENTS = ?", true));
		Map<String, Object> entry = WorkRoutineShare.sharedWith(recipient).get(0);
		assertEquals(true, entry.get("documents"));

		// copied from the sharer's routine into the person's new one
		documents.when(() -> WorkRoutineDocuments.copyShared(any(), anyString(), any(), anyString()))
				.thenReturn(List.of("a.pdf", "b.csv"));
		Map<String, Object> added = WorkRoutineShare.add(recipient, (String) entry.get("shareId"), "UTC");
		String copyId = (String) ((Map<?, ?>) added.get("routine")).get("id");
		assertEquals(List.of("a.pdf", "b.csv"), added.get("documents"));
		assertEquals(false, added.get("documentsError"));
		documents.verify(() -> WorkRoutineDocuments.copyShared(Pair.with("sharer-one", NATIVE), routineId, recipient,
				copyId));

		// a copy that fails says so and still leaves the routine, marked as added
		documents.when(() -> WorkRoutineDocuments.copyShared(any(), anyString(), any(), anyString()))
				.thenThrow(new IOException("storage is down"));
		String otherShareId = (String) WorkRoutineShare.sharedWith(other).get(0).get("shareId");
		Map<String, Object> failed = WorkRoutineShare.add(other, otherShareId, "UTC");
		assertEquals(true, failed.get("documentsError"));
		assertEquals(List.of(), failed.get("documents"));
		assertEquals(1, WorkRoutine.routineIds(WorkCustomRoutine.KIND, Pair.with("other-one", NATIVE)).size());
		assertNotNull(WorkRoutineShare.sharedWith(other).get(0).get("addedAt"));

		// the tick off again, for everyone
		assertEquals(false, WorkRoutineShare.share(sharer, routineId, null, false).get("documents"));
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE WHERE DOCUMENTS = ?", true));
	}

	@Test
	void aPersonAtTheirLimitOfRoutinesCannotAddOneMore() {
		String routineId = routine(sharer, Map.of());
		WorkRoutineShare.share(sharer, routineId, List.of(named("recipient-one", NATIVE)), null);
		for (int i = 0; i < WorkCustomRoutine.MAX_ROUTINES; i++) {
			routine(recipient, Map.of());
		}
		String shareId = (String) WorkRoutineShare.sharedWith(recipient).get(0).get("shareId");
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.add(recipient, shareId, "UTC"));
		assertEquals(WorkCustomRoutine.MAX_ROUTINES,
				WorkRoutine.routineIds(WorkCustomRoutine.KIND, Pair.with("recipient-one", NATIVE)).size());
		assertNull(WorkRoutineShare.sharedWith(recipient).get(0).get("addedAt"));
	}

	@Test
	void takingItBackDeletingTheRoutineOrTheSharersResetEndsTheOfferAndTheCopiesStay() {
		String routineId = routine(sharer, Map.of());
		WorkRoutineShare.share(sharer, routineId, List.of(named("recipient-one", NATIVE), named("other-one", NATIVE)),
				null);
		String shareId = (String) WorkRoutineShare.sharedWith(recipient).get(0).get("shareId");
		String copyId = (String) ((Map<?, ?>) WorkRoutineShare.add(recipient, shareId, "UTC").get("routine")).get("id");

		// the other person's own data reset takes their routines and leaves what was offered to them
		BrainResetUtils.resetMyData(other);
		assertEquals(1, WorkRoutineShare.sharedWith(other).size());

		// taken back from one person
		WorkRoutineShare.unshare(sharer, routineId, List.of(named("recipient-one", NATIVE)));
		assertEquals(List.of(), WorkRoutineShare.sharedWith(recipient));
		assertThrows(IllegalArgumentException.class, () -> WorkRoutineShare.add(recipient, shareId, "UTC"));
		assertEquals(1, WorkRoutineShare.sharedWith(other).size());

		// the routine deleted
		WorkCustomRoutine.delete(sharer, routineId);
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE"));
		assertEquals(List.of(), WorkRoutineShare.sharedWith(other));

		// the sharer's data reset
		String second = routine(sharer, Map.of());
		WorkRoutineShare.share(sharer, second, List.of(named("other-one", NATIVE)), null);
		BrainResetUtils.resetMyData(sharer);
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ROUTINE_SHARE"));

		// the routine a person made from it is theirs through all of it
		assertEquals("Pipeline", WorkRoutine.get(WorkCustomRoutine.KIND, recipient, copyId).get("name"));
	}

	private <T> MockedStatic<T> open(Class<T> type) {
		MockedStatic<T> mock = mockStatic(type);
		statics.add(mock);
		return mock;
	}

	// a signed-in person with an account that is not locked
	private User person(String id) {
		account(id, NATIVE);
		User user = new User();
		user.setAccessToken(token(id, AuthProvider.NATIVE));
		return user;
	}

	private void account(String id, String type) {
		accounts.put(id + "|" + type,
				Map.of("id", id, "type", type, "name", "Name of " + id, "email", id + "@example.com"));
	}

	private static AccessToken token(String id, AuthProvider provider) {
		AccessToken token = new AccessToken();
		token.setId(id);
		token.setProvider(provider);
		return token;
	}

	// a person as a call names them
	private static Map<String, Object> named(String id, String type) {
		return Map.of("userId", id, "userType", type);
	}

	// a routine of this person's, turned off, and its id
	private static String routine(User owner, Map<String, Object> more) {
		Map<String, Object> settings = new HashMap<>(Map.of("enabled", false, "name", "Pipeline", "prompt",
				"Summarize the pipeline", "time", "07:30", "timezone", "America/New_York", "delivery", "teams"));
		settings.putAll(more);
		return (String) WorkCustomRoutine.save(owner, null, settings).get("id");
	}
}
