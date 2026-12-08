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
package prerna.engine.impl.model.inferencetracking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;

import prerna.util.JdbcTestDatabase;
import prerna.util.SystemEngineRegistry;

class ModelInferenceLogsJdbcUnitTests {

	private static final Pair<String, String> U = Pair.with("u", "NATIVE");
	// the same id under another login type is another person
	private static final Pair<String, String> U_MICROSOFT = Pair.with("u", "MICROSOFT");
	private static final Pair<String, String> OTHER = Pair.with("other", "NATIVE");

	private void schema(JdbcTestDatabase db) throws Exception {
		db.execute(
				"CREATE TABLE WORKSPACE (WORKSPACE_ID VARCHAR, NAME VARCHAR, DESCRIPTION CLOB, SYSTEM_PROMPT CLOB, OWNER VARCHAR, OWNER_TYPE VARCHAR, IS_ACTIVE BOOLEAN, DATE_CREATED TIMESTAMP, DATE_UPDATED TIMESTAMP, CONFIG_JSON CLOB)",
				"CREATE TABLE WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID VARCHAR, WORKSPACE_ID VARCHAR, RESOURCE_ID VARCHAR CHECK (RESOURCE_ID <> 'reject'), RESOURCE_TYPE VARCHAR, RESOURCE_SUBTYPE VARCHAR)",
				"CREATE TABLE ROOM (ROOM_ID VARCHAR, WORKSPACE_ID VARCHAR)");
	}

	private Map<String, String> resource(String resource) {
		return Map.of("workspace_resource_id", "wr", "workspace_id", "w", "resource_id", resource, "resource_type",
				"ENGINE", "resource_subtype", "MODEL");
	}

	@Test
	void workspaceAndResourcesCommitTogetherAndReplacementFailureRestoresBoth() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.manual();
			ModelInferenceLogsUtils.createNewWorkspaceEntry("w", Pair.with("owner", "NATIVE"), "original",
					"  description  ", null, List.of(resource("ok")));
			db.connection.rollback();
			assertEquals(1, db.count("WORKSPACE"));
			assertEquals(1, db.count("WORKSPACE_RESOURCE"));
			assertEquals("  description  ", db.value("SELECT DESCRIPTION FROM WORKSPACE"));
			assertEquals("NATIVE", db.value("SELECT OWNER_TYPE FROM WORKSPACE"));
			assertThrows(IllegalArgumentException.class, () -> ModelInferenceLogsUtils.updateWorkspaceEntry("w",
					"changed", null, "prompt", true, List.of(resource("reject"))));
			assertEquals("original", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals("ok", db.value("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE"));
			assertNotNull(ModelInferenceLogsUtils.findWorkspaceResource("w", "ok", "ENGINE"));
			assertNull(ModelInferenceLogsUtils.findWorkspaceResource("w", "missing", "ENGINE"));
			assertEquals(1, ModelInferenceLogsUtils.getWorkspaceResources("w", "ENGINE", null).size());
			ModelInferenceLogsUtils.deleteWorkspaceEntry("w");
			assertEquals(0, db.count("WORKSPACE"));
			assertEquals(0, db.count("WORKSPACE_RESOURCE"));
		}
	}

	@Test
	void importRejectsExistingWithoutReplacementAndPreservesOriginal() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			ModelInferenceLogsUtils.importWorkspaceEntry("w", Pair.with("owner", "NATIVE"), "original", null,
					" system ", true, "{}", List.of(), false);
			assertThrows(java.sql.SQLException.class, () -> ModelInferenceLogsUtils.importWorkspaceEntry("w", OTHER,
					"changed", "d", "p", false, null, List.of(), false));
			assertEquals("original", db.value("SELECT NAME FROM WORKSPACE"));
			ModelInferenceLogsUtils.importWorkspaceEntry("w", OTHER, "changed", "", null, false, "  {}  ", List.of(),
					true);
			assertEquals("owner", db.value("SELECT OWNER FROM WORKSPACE"));
			assertEquals("NATIVE", db.value("SELECT OWNER_TYPE FROM WORKSPACE"));
			assertEquals("  {}  ", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			ModelInferenceLogsUtils.updateWorkspaceConfigJson("w", new org.json.JSONObject("{\"key\":1}"));
			assertEquals("{\"key\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			ModelInferenceLogsUtils.updateWorkspaceCoreFields("w", "final", " description ", " prompt ");
			assertEquals("final", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals(" description ", db.value("SELECT DESCRIPTION FROM WORKSPACE"));
		}
	}

	@Test
	void skillMirrorChangesReadAndWriteTheConfigInOneWrite() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute(
					"INSERT INTO WORKSPACE (WORKSPACE_ID, CONFIG_JSON) VALUES ('w', '{\"skills\":[{\"skill_id\":\"old\"}],\"keep\":1}')");
			db.manual();
			ModelInferenceLogsUtils.addSkillToWorkspaceConfigJson("w", "new", "2");
			db.connection.rollback();
			var config = new org.json.JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals(1, config.getInt("keep"));
			assertEquals(2, config.getJSONArray("skills").length());
			assertEquals("2", config.getJSONArray("skills").getJSONObject(1).getString("pinned_version"));
			ModelInferenceLogsUtils.addSkillToWorkspaceConfigJson("w", "new", null);
			ModelInferenceLogsUtils.removeSkillFromWorkspaceConfigJson("w", "old");
			db.connection.rollback();
			config = new org.json.JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals(1, config.getJSONArray("skills").length());
			assertEquals("new", config.getJSONArray("skills").getJSONObject(0).getString("skill_id"));
			verify(db.connection, times(3)).commit();
		}
	}

	@Test
	void skillMirrorReadFailureLeavesTheConfigUntouched() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute("INSERT INTO WORKSPACE (WORKSPACE_ID, CONFIG_JSON) VALUES ('w', '{\"keep\":1}')");
			doThrow(new java.sql.SQLException("read failed")).when(db.connection)
					.prepareStatement("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID = ?");
			db.manual();
			assertThrows(java.sql.SQLException.class,
					() -> ModelInferenceLogsUtils.addSkillToWorkspaceConfigJson("w", "new", null));
			assertEquals("{\"keep\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void skillDetachDeletesRowsInOneWriteThenScrubsEachMirror() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			db.execute(
					"INSERT INTO WORKSPACE (WORKSPACE_ID, CONFIG_JSON) VALUES ('w1', '{\"skills\":[{\"skill_id\":\"skill\"},{\"skill_id\":\"other\"}]}'), ('w2', 'not json')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('r1','w1','skill','SKILL',NULL),('r2','w2','skill','SKILL',NULL),('r3','w1','other','SKILL',NULL)");
			doThrow(new java.sql.SQLException("delete failed")).when(db.connection)
					.prepareStatement("DELETE FROM WORKSPACE_RESOURCE WHERE RESOURCE_TYPE = ? AND RESOURCE_ID = ?");
			assertThrows(IllegalArgumentException.class,
					() -> ModelInferenceLogsUtils.detachSkillFromAllWorkspaces("skill"));
			assertEquals(3, db.count("WORKSPACE_RESOURCE"));
			assertEquals(2,
					new org.json.JSONObject(
							(String) db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID='w1'"))
							.getJSONArray("skills").length());
			doCallRealMethod().when(db.connection)
					.prepareStatement("DELETE FROM WORKSPACE_RESOURCE WHERE RESOURCE_TYPE = ? AND RESOURCE_ID = ?");
			ModelInferenceLogsUtils.detachSkillFromAllWorkspaces("skill");
			assertEquals("other", db.value("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE"));
			var skills = new org.json.JSONObject(
					(String) db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID='w1'"))
					.getJSONArray("skills");
			assertEquals(1, skills.length());
			assertEquals("other", skills.getJSONObject(0).getString("skill_id"));
			assertEquals("not json", db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID='w2'"));
		}
	}

	@Test
	void batchReadsMaterializeBinaryTextAndRespectOwnership() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE MESSAGE (TRANSACTION_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, AGENT_ID VARCHAR, DATE_CREATED TIMESTAMP, MESSAGE_DATA BLOB, MESSAGE_METHOD VARCHAR, ROOM_ID VARCHAR, MESSAGE_TYPE VARCHAR, MESSAGE_TOKENS INT, INPUT_TOKENS INT)");
			try (var ps = db.connection.prepareStatement(
					"INSERT INTO MESSAGE (TRANSACTION_ID,USER_ID,USER_TYPE,AGENT_ID,MESSAGE_DATA,MESSAGE_METHOD,ROOM_ID,MESSAGE_TYPE) VALUES (?,?,?,?,?,?,?,?)")) {
				ps.setString(1, "batch");
				ps.setString(2, "u");
				ps.setString(3, "NATIVE");
				ps.setString(4, "model");
				ps.setBytes(5, "2".getBytes(java.nio.charset.StandardCharsets.UTF_8));
				ps.setString(6, "batch_submit");
				ps.setString(7, "mb_batch");
				ps.setString(8, "INPUT");
				ps.executeUpdate();
				ps.setString(1, "batch.custom");
				ps.setBytes(5, "  prompt  ".getBytes(java.nio.charset.StandardCharsets.UTF_8));
				ps.setString(6, "batch");
				ps.executeUpdate();
			}
			db.manual();
			assertTrue(ModelInferenceLogsUtils.userOwnsBatch(U, "batch"));
			assertFalse(ModelInferenceLogsUtils.userOwnsBatch(OTHER, "batch"));
			assertFalse(ModelInferenceLogsUtils.userOwnsBatch(U_MICROSOFT, "batch"));
			assertEquals(2, ModelInferenceLogsUtils.getUserBatches(U, "model", 10).get(0).get("requestCount"));
			assertTrue(ModelInferenceLogsUtils.getUserBatches(U_MICROSOFT, "model", 10).isEmpty());
			assertEquals(Map.of("batch.custom", "  prompt  "), ModelInferenceLogsUtils.getBatchInputs(U, "batch"));
			ModelInferenceLogsUtils.updateBatchInputTokens("batch.custom", 7);
			db.connection.rollback();
			assertEquals(7, db.value("SELECT MESSAGE_TOKENS FROM MESSAGE WHERE TRANSACTION_ID='batch.custom'"));
			verify(db.connection, atLeast(4)).rollback();
		}
	}

	@Test
	void recordedBatchResultsAreOnlyTheBatchResponseRows() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE MESSAGE (TRANSACTION_ID VARCHAR, MESSAGE_METHOD VARCHAR, ROOM_ID VARCHAR, MESSAGE_TYPE VARCHAR)",
					// the batch's recorded result
					"INSERT INTO MESSAGE VALUES ('b.r1', 'batch', 'mb_b', 'RESPONSE')",
					// its submit-time input, with no result yet
					"INSERT INTO MESSAGE VALUES ('b.r2', 'batch', 'mb_b', 'INPUT')",
					// another batch's result
					"INSERT INTO MESSAGE VALUES ('c.r1', 'batch', 'mb_c', 'RESPONSE')");

			assertEquals(Set.of("b.r1"), ModelInferenceLogsUtils.getRecordedBatchResults("b"));
			assertEquals(Set.of(), ModelInferenceLogsUtils.getRecordedBatchResults("missing"));
		}
	}

	@Test
	void conversationUpdatesKeepOwnerFiltersAndJsonCategories() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE ROOM (INSIGHT_ID VARCHAR, ROOM_ID VARCHAR, ROOM_NAME VARCHAR, ROOM_CONTEXT CLOB, USER_ID VARCHAR, USER_TYPE VARCHAR, USER_NAME VARCHAR, USER_EMAIL_ID VARCHAR, AGENT_TYPE VARCHAR, AGENT_ID VARCHAR, IS_ACTIVE BOOLEAN, DATE_CREATED TIMESTAMP, PROJECT_ID VARCHAR, PROJECT_NAME VARCHAR, WORKSPACE_ID VARCHAR, OPTIONS CLOB, PARENT_ROOM_ID VARCHAR, MODEL_ID VARCHAR, PINNED BOOLEAN, SHARE_ID VARCHAR, UPDATED_AT TIMESTAMP, MESSAGES CLOB)");
			ModelInferenceLogsUtils.doCreateNewConversation("i", "r", "name", "  context  ", U, null, null, null, null,
					true, "p", "project", null, Map.of("key", "value"), null);
			assertTrue(ModelInferenceLogsUtils.doCheckRoomExists("r"));
			assertEquals("NATIVE", db.value("SELECT USER_TYPE FROM ROOM"));
			assertTrue(ModelInferenceLogsUtils.doCheckRoomExistsForUser("r", U));
			assertFalse(ModelInferenceLogsUtils.doCheckRoomExistsForUser("r", OTHER));
			assertFalse(ModelInferenceLogsUtils.doCheckRoomExistsForUser("r", U_MICROSOFT));
			assertEquals("name", ModelInferenceLogsUtils.doGetRoomName(U, "r"));
			assertEquals("NATIVE", ModelInferenceLogsUtils.getRoomById("r", U).getUserType());
			assertNull(ModelInferenceLogsUtils.getRoomById("r", U_MICROSOFT));
			ModelInferenceLogsUtils.setRoomContext("r", OTHER, "wrong user");
			ModelInferenceLogsUtils.setRoomContext("r", U_MICROSOFT, "wrong login");
			assertEquals("  context  ", db.value("SELECT ROOM_CONTEXT FROM ROOM"));
			ModelInferenceLogsUtils.setRoomContext("r", U, null);
			assertNull(db.value("SELECT ROOM_CONTEXT FROM ROOM"));
			ModelInferenceLogsUtils.setRoomOptions("r", U, Map.of("key", "next"));
			assertEquals("{\"key\":\"next\"}", db.value("SELECT OPTIONS FROM ROOM"));
			ModelInferenceLogsUtils.setRoomOptions("r", U, null);
			assertNull(db.value("SELECT OPTIONS FROM ROOM"));
			assertTrue(ModelInferenceLogsUtils.doSetRoomToPinned(U, "r", true));
			assertTrue(ModelInferenceLogsUtils.doSetNameForRoomIfDefault(U, "r", "renamed", "name"));
			assertFalse(ModelInferenceLogsUtils.doSetNameForRoomIfDefault(U, "r", "wrong", "name"));
			ModelInferenceLogsUtils.doSetRoomToInactive(U_MICROSOFT, "r");
			assertEquals(true, db.value("SELECT IS_ACTIVE FROM ROOM"));
			assertTrue(ModelInferenceLogsUtils.doSetRoomToInactive(U, "r"));
			assertEquals(false, db.value("SELECT IS_ACTIVE FROM ROOM"));
		}
	}

	@Test
	void aRoomsMessagesAreSavedOnlyUnderItsOwnersLogin() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE ROOM (ROOM_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, ROOM_NAME VARCHAR, "
							+ "MODEL_ID VARCHAR, MESSAGES CLOB, UPDATED_AT TIMESTAMP)",
					"INSERT INTO ROOM (ROOM_ID, USER_ID, USER_TYPE, MESSAGES) VALUES ('r', 'u', 'NATIVE', '[]')");

			assertFalse(ModelInferenceLogsUtils.llm2_updateRoomMessages("r", U_MICROSOFT, "[\"other login\"]"));
			assertFalse(ModelInferenceLogsUtils.llm2_updateRoomMessages("r", U_MICROSOFT, "[\"other login\"]",
					"renamed", "model"));
			assertEquals("[]", db.value("SELECT MESSAGES FROM ROOM"));
			assertNull(db.value("SELECT ROOM_NAME FROM ROOM"));

			assertTrue(ModelInferenceLogsUtils.llm2_updateRoomMessages("r", U, "[\"owner\"]", "renamed", "model"));
			assertEquals("[\"owner\"]", db.value("SELECT MESSAGES FROM ROOM"));
			assertEquals("renamed", db.value("SELECT ROOM_NAME FROM ROOM"));
		}
	}

	@Test
	void aRoomIsInactiveOnlyOnceItsUsersRowIsMarkedSo() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			// the query struct names the table and columns as created below, with no OWL
			when(db.engine.isBasic()).thenReturn(true);
			db.execute("CREATE TABLE ROOM (ROOM_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, IS_ACTIVE BOOLEAN)",
					"INSERT INTO ROOM VALUES ('open', 'u', 'NATIVE', TRUE), ('unset', 'u', 'NATIVE', NULL), "
							+ "('closed', 'u', 'NATIVE', FALSE), ('untyped', 'u', NULL, FALSE)");

			assertTrue(ModelInferenceLogsUtils.isRoomInActive(U, "closed"));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(U, "open"));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(U, "unset"));
			// a subagent's room before its first message has no row yet
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(U, "missing"));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(OTHER, "closed"));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(U_MICROSOFT, "closed"));
			// a row is matched on its login type too
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(U_MICROSOFT, "untyped"));
			// a caller with no type matches the id under any type
			assertTrue(ModelInferenceLogsUtils.isRoomInActive(Pair.with("u", null), "closed"));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(U, null));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(Pair.with(" ", "NATIVE"), "closed"));
			assertFalse(ModelInferenceLogsUtils.isRoomInActive(null, "closed"));
		}
	}
}
