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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import org.javatuples.Pair;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils.SkillAttachment;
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
	void workspaceConfigAndResourcesCommitTogetherAndReplacementFailureRestoresAll() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.manual();
			assertThrows(IllegalArgumentException.class,
					() -> ModelInferenceLogsUtils.createNewWorkspaceEntry("w", Pair.with("owner", "NATIVE"), "original",
							null, null, List.of(resource("reject")), stored -> new JSONObject()));
			assertEquals(0, db.count("WORKSPACE"));

			ModelInferenceLogsUtils.createNewWorkspaceEntry("w", Pair.with("owner", "NATIVE"), "original",
					"  description  ", null, List.of(resource("ok")),
					stored -> new JSONObject().put("startedEmpty", stored == null));
			db.connection.rollback();
			assertEquals(1, db.count("WORKSPACE"));
			assertEquals(1, db.count("WORKSPACE_RESOURCE"));
			assertEquals("  description  ", db.value("SELECT DESCRIPTION FROM WORKSPACE"));
			assertEquals("NATIVE", db.value("SELECT OWNER_TYPE FROM WORKSPACE"));
			assertEquals("{\"startedEmpty\":true}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));

			assertThrows(IllegalArgumentException.class, () -> ModelInferenceLogsUtils.updateWorkspaceEntry("w",
					"changed", null, "prompt", true, List.of(resource("reject")), stored -> stored.put("edited", 1)));
			assertEquals("original", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals("{\"startedEmpty\":true}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals("ok", db.value("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE"));
			assertEquals(1, ModelInferenceLogsUtils.getWorkspaceResources("w", "ENGINE", null).size());

			ModelInferenceLogsUtils.updateWorkspaceEntry("w", "changed", null, "prompt", false, List.of(),
					stored -> stored.put("edited", 1));
			db.connection.rollback();
			assertEquals("changed", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals(false, db.value("SELECT IS_ACTIVE FROM WORKSPACE"));
			var config = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertTrue(config.getBoolean("startedEmpty"));
			assertEquals(1, config.getInt("edited"));
			assertEquals(0, db.count("WORKSPACE_RESOURCE"));

			ModelInferenceLogsUtils.updateWorkspaceEntry("w", "renamed", null, null, false, List.of(), null);
			assertEquals("renamed", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals(config.toString(), db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			ModelInferenceLogsUtils.deleteWorkspaceEntry("w");
			assertEquals(0, db.count("WORKSPACE"));
			assertEquals(0, db.count("WORKSPACE_RESOURCE"));
		}
	}

	@Test
	void aProfileEditPreservesTheLatestActivationState() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			ModelInferenceLogsUtils.createNewWorkspaceEntry("w", U, "original", null, null, List.of(), null);
			ModelInferenceLogsUtils.updateWorkspaceEntry("w", "first", null, null, null, List.of(), null);
			assertEquals(true, db.value("SELECT IS_ACTIVE FROM WORKSPACE"));

			db.execute("UPDATE WORKSPACE SET IS_ACTIVE = FALSE WHERE WORKSPACE_ID = 'w'");
			ModelInferenceLogsUtils.updateWorkspaceEntry("w", "second", null, null, null, List.of(), null);
			assertEquals("second", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals(false, db.value("SELECT IS_ACTIVE FROM WORKSPACE"));
		}
	}

	@Test
	void importRejectsExistingWithoutReplacementAndPreservesOriginal() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			ModelInferenceLogsUtils.importWorkspaceEntry("w", Pair.with("owner", "NATIVE"), "original", null,
					" system ", true, "{}", List.of(), false);
			assertThrows(SQLException.class, () -> ModelInferenceLogsUtils.importWorkspaceEntry("w", OTHER, "changed",
					"d", "p", false, null, List.of(), false));
			assertEquals("original", db.value("SELECT NAME FROM WORKSPACE"));
			ModelInferenceLogsUtils.importWorkspaceEntry("w", OTHER, "changed", "", null, false, "  {}  ", List.of(),
					true);
			assertEquals("owner", db.value("SELECT OWNER FROM WORKSPACE"));
			assertEquals("NATIVE", db.value("SELECT OWNER_TYPE FROM WORKSPACE"));
			assertEquals("  {}  ", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
		}
	}

	@Test
	void skillAttachAndDetachSaveTheRowAndTheConfigMirrorTogether() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute(
					"INSERT INTO WORKSPACE (WORKSPACE_ID, CONFIG_JSON) VALUES ('w', '{\"skills\":[{\"skill_id\":\"old\"}],\"keep\":1}')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('r-old','w','old','SKILL',NULL)");
			db.manual();
			SkillAttachment attached = ModelInferenceLogsUtils.attachSkillToWorkspace("w", "new", "2");
			db.connection.rollback();
			assertTrue(attached.created());
			assertEquals(attached.workspaceResourceId(),
					db.value("SELECT WORKSPACE_RESOURCE_ID FROM WORKSPACE_RESOURCE WHERE RESOURCE_ID='new'"));
			assertEquals("2", db.value("SELECT RESOURCE_SUBTYPE FROM WORKSPACE_RESOURCE WHERE RESOURCE_ID='new'"));
			var config = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals(1, config.getInt("keep"));
			assertEquals(2, config.getJSONArray("skills").length());
			assertEquals("2", config.getJSONArray("skills").getJSONObject(1).getString("pinned_version"));

			// attaching it again keeps its row and its mirror entry
			SkillAttachment again = ModelInferenceLogsUtils.attachSkillToWorkspace("w", "new", null);
			assertFalse(again.created());
			assertEquals(attached.workspaceResourceId(), again.workspaceResourceId());
			assertEquals(2, db.count("WORKSPACE_RESOURCE"));

			assertEquals(1, ModelInferenceLogsUtils.detachSkillFromWorkspace("w", "old"));
			db.connection.rollback();
			assertEquals("new", db.value("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE"));
			config = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals(1, config.getJSONArray("skills").length());
			assertEquals("new", config.getJSONArray("skills").getJSONObject(0).getString("skill_id"));
			verify(db.connection, times(3)).commit();
		}
	}

	@Test
	void skillAttachAndDetachSaveNothingWhenTheConfigMirrorFails() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute("INSERT INTO WORKSPACE (WORKSPACE_ID, CONFIG_JSON) VALUES ('w', '{\"keep\":1}')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('r-old','w','old','SKILL',NULL)");
			doThrow(new SQLException("read failed")).when(db.connection)
					.prepareStatement("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID = ?");
			db.manual();
			assertThrows(SQLException.class, () -> ModelInferenceLogsUtils.attachSkillToWorkspace("w", "new", null));
			assertEquals(1, db.count("WORKSPACE_RESOURCE"));
			assertThrows(SQLException.class, () -> ModelInferenceLogsUtils.detachSkillFromWorkspace("w", "old"));
			assertEquals("old", db.value("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE"));
			assertEquals("{\"keep\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			verify(db.connection, times(2)).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void skillDetachFromAllWorkspacesDeletesTheRowsAndScrubsEachMirrorInOneWrite() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.registry.when(SystemEngineRegistry::isModelInferenceLogsDbLoaded).thenReturn(true);
			db.execute(
					"INSERT INTO WORKSPACE (WORKSPACE_ID, CONFIG_JSON) VALUES ('w1', '{\"skills\":[{\"skill_id\":\"skill\"},{\"skill_id\":\"other\"}]}'), ('w2', 'not json')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('r1','w1','skill','SKILL',NULL),('r2','w2','skill','SKILL',NULL),('r3','w1','other','SKILL',NULL)");
			String scrub = "UPDATE WORKSPACE SET CONFIG_JSON = ?, DATE_UPDATED = ? WHERE WORKSPACE_ID = ?";
			// a scrub that fails rolls back the deleted rows with it
			doThrow(new SQLException("scrub failed")).when(db.connection).prepareStatement(scrub);
			db.manual();
			assertThrows(IllegalArgumentException.class,
					() -> ModelInferenceLogsUtils.detachSkillFromAllWorkspaces("skill"));
			assertEquals(3, db.count("WORKSPACE_RESOURCE"));
			assertEquals(2,
					new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID='w1'"))
							.getJSONArray("skills").length());
			doCallRealMethod().when(db.connection).prepareStatement(scrub);

			ModelInferenceLogsUtils.detachSkillFromAllWorkspaces("skill");
			assertEquals("other", db.value("SELECT RESOURCE_ID FROM WORKSPACE_RESOURCE"));
			var skills = new JSONObject((String) db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID='w1'"))
					.getJSONArray("skills");
			assertEquals(1, skills.length());
			assertEquals("other", skills.getJSONObject(0).getString("skill_id"));
			assertEquals("not json", db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID='w2'"));
		}
	}

	@Test
	void savingAWorkspaceCreatesItThenUpdatesItAndKeepsOnlyTheListedManagedResources() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			Set<String> managed = Set.of("PROJECT", "SKILL");
			assertTrue(ModelInferenceLogsUtils.saveWorkspace("w", Pair.with(null, null), "Agent", " d ", " p ",
					new JSONObject("{\"schema_version\":1}"),
					List.of(listed("tool", "PROJECT"), listed("skill", "SKILL"), listed("skill", "SKILL")), managed));
			assertEquals(1, db.count("WORKSPACE"));
			assertEquals("skill,tool", resourceIds(db));
			assertEquals(true, db.value("SELECT IS_ACTIVE FROM WORKSPACE"));
			assertNull(db.value("SELECT OWNER FROM WORKSPACE"));
			assertEquals(" p ", db.value("SELECT SYSTEM_PROMPT FROM WORKSPACE"));
			assertEquals("{\"schema_version\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));

			db.execute("UPDATE WORKSPACE SET IS_ACTIVE = FALSE",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('stale','w','old-tool','PROJECT','CODE'),('prompt','w','a-prompt','PROMPT',NULL)");
			Object toolRow = db.value("SELECT WORKSPACE_RESOURCE_ID FROM WORKSPACE_RESOURCE WHERE RESOURCE_ID='tool'");
			assertFalse(ModelInferenceLogsUtils.saveWorkspace("w", OTHER, "Renamed", "d", "p",
					new JSONObject("{\"keep\":1}"), List.of(listed("tool", "PROJECT"), listed("new-skill", "SKILL")),
					managed));
			assertEquals(1, db.count("WORKSPACE"));
			assertEquals("Renamed", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals(false, db.value("SELECT IS_ACTIVE FROM WORKSPACE"));
			assertNull(db.value("SELECT OWNER FROM WORKSPACE"));
			assertEquals("{\"keep\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			// the listed tool keeps its row, the unlisted ones of a managed type go, and
			// the prompt, of a type the definition does not manage, stays
			assertEquals(toolRow,
					db.value("SELECT WORKSPACE_RESOURCE_ID FROM WORKSPACE_RESOURCE WHERE RESOURCE_ID='tool'"));
			assertEquals("a-prompt,new-skill,tool", resourceIds(db));
		}
	}

	@Test
	void aWorkspaceSaveThatFailsSavesNothing() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute("INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, CONFIG_JSON) VALUES ('w', 'original', '{}')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('r','w','old','SKILL',NULL)");
			db.manual();
			assertThrows(SQLException.class, () -> ModelInferenceLogsUtils.saveWorkspace("w", U, "changed", null, null,
					null, List.of(listed("reject", "SKILL")), Set.of("SKILL")));
			assertEquals("original", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals("{}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals("old", resourceIds(db));
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void startingDeletesTheKeylessRowsKeepsTheLastUpdatedWorkspaceAndTheFirstResourceThenCreatesTheUniqueKeys()
			throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			// the rows with a null key column, which SQL Server's unique index would refuse
			// as repeats, go first
			db.execute("CREATE INDEX WORKSPACE_WORKSPACE_ID_INDEX ON WORKSPACE (WORKSPACE_ID)",
					"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME) VALUES (NULL, 'no id'), (NULL, 'no id either')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('k1',NULL,'tool','PROJECT',NULL), ('k2','w',NULL,'PROJECT',NULL), ('k3','w','tool',NULL,NULL), ('k4','w','tool',NULL,NULL)",
					"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, IS_ACTIVE, DATE_UPDATED) VALUES ('w', 'older', TRUE, TIMESTAMP '2026-01-01 00:00:00'), ('w', 'never updated', TRUE, NULL), ('single', 'only', TRUE, NULL)",
					"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, DESCRIPTION, SYSTEM_PROMPT, CONFIG_JSON, OWNER, OWNER_TYPE, IS_ACTIVE, DATE_CREATED, DATE_UPDATED) VALUES ('w', 'newest', 'd', 'p', '{\"kept\":1}', 'u', 'NATIVE', NULL, TIMESTAMP '2025-06-01 00:00:00', TIMESTAMP '2026-03-01 00:00:00')",
					// a seeded system agent has no owner, so its OWNER_TYPE is null
					"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, OWNER, OWNER_TYPE, IS_ACTIVE, DATE_UPDATED) VALUES ('system', 'seeded', NULL, NULL, TRUE, TIMESTAMP '2026-01-01 00:00:00'), ('system', 'seeded again', NULL, NULL, TRUE, TIMESTAMP '2026-02-01 00:00:00')",
					"INSERT INTO WORKSPACE_RESOURCE VALUES ('r2','w','tool','PROJECT',NULL), ('r1','w','tool','PROJECT','CODE'), ('r3','w','tool','SKILL',NULL), ('r4','other','tool','PROJECT',NULL)");
			ModelInferenceLogsOwlCreator owlCreator = new ModelInferenceLogsOwlCreator(db.engine.getQueryUtil());
			ModelInferenceLogsUtils.syncOwlIndexes(db.engine, owlCreator);

			assertEquals(3, db.count("WORKSPACE"));
			assertEquals("newest", db.value("SELECT NAME FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertEquals("d", db.value("SELECT DESCRIPTION FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertEquals("p", db.value("SELECT SYSTEM_PROMPT FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertEquals("{\"kept\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertEquals("u", db.value("SELECT OWNER FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertEquals("NATIVE", db.value("SELECT OWNER_TYPE FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertNull(db.value("SELECT IS_ACTIVE FROM WORKSPACE WHERE WORKSPACE_ID = 'w'"));
			assertEquals(1, ((Number) db.value(
					"SELECT COUNT(*) FROM WORKSPACE WHERE WORKSPACE_ID = 'w' AND DATE_CREATED = TIMESTAMP '2025-06-01 00:00:00' AND DATE_UPDATED = TIMESTAMP '2026-03-01 00:00:00'"))
					.intValue());
			assertEquals("only", db.value("SELECT NAME FROM WORKSPACE WHERE WORKSPACE_ID = 'single'"));
			// the null owner type of the system agent leaves its kept row active
			assertEquals("seeded again", db.value("SELECT NAME FROM WORKSPACE WHERE WORKSPACE_ID = 'system'"));
			assertEquals(true, db.value("SELECT IS_ACTIVE FROM WORKSPACE WHERE WORKSPACE_ID = 'system'"));
			// the keyless rows are gone; of the two PROJECT rows of one tool, the lowest id
			// stays; the SKILL row and the other workspace's row are other resources
			assertEquals("r1,r3,r4", db.value(
					"SELECT LISTAGG(WORKSPACE_RESOURCE_ID, ',') WITHIN GROUP (ORDER BY WORKSPACE_RESOURCE_ID) FROM WORKSPACE_RESOURCE"));
			assertEquals("CODE",
					db.value("SELECT RESOURCE_SUBTYPE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_RESOURCE_ID = 'r1'"));

			assertThrows(SQLException.class, () -> db.execute("INSERT INTO WORKSPACE (WORKSPACE_ID) VALUES ('w')"));
			assertThrows(SQLException.class,
					() -> db.execute("INSERT INTO WORKSPACE_RESOURCE VALUES ('r5','w','tool','PROJECT',NULL)"));
			assertEquals(0, ((Number) db.value(
					"SELECT COUNT(*) FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_NAME = 'WORKSPACE_WORKSPACE_ID_INDEX'"))
					.intValue());

			// a later start finds nothing to remove and the indexes in place
			ModelInferenceLogsUtils.syncOwlIndexes(db.engine, owlCreator);
			assertEquals(3, db.count("WORKSPACE"));
			assertEquals(3, db.count("WORKSPACE_RESOURCE"));
		}
	}

	@Test
	void aStartWhoseIndexesFailGoesOn() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			// no tables to index
			assertDoesNotThrow(() -> ModelInferenceLogsUtils.syncOwlIndexes(db.engine,
					new ModelInferenceLogsOwlCreator(db.engine.getQueryUtil())));
		}
	}

	@Test
	void aResourceListedTwiceIsSavedOnce() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			ModelInferenceLogsUtils.syncOwlIndexes(db.engine,
					new ModelInferenceLogsOwlCreator(db.engine.getQueryUtil()));
			ModelInferenceLogsUtils.createNewWorkspaceEntry("w", U, "agent", null, null,
					List.of(resource("tool"), resource("tool")), stored -> new JSONObject());
			assertEquals("tool", resourceIds(db));
			ModelInferenceLogsUtils.updateWorkspaceEntry("w", "agent", null, null, true,
					List.of(resource("tool"), resource("other"), resource("other")), null);
			assertEquals("other,tool", resourceIds(db));
			ModelInferenceLogsUtils.importWorkspaceEntry("w", U, "agent", null, null, true, "{}",
					List.of(resource("imported"), resource("imported")), true);
			assertEquals("imported", resourceIds(db));
		}
	}

	@Test
	void aSeedThatAnotherServerSavesFirstUpdatesTheSavedWorkspace() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			ModelInferenceLogsUtils.syncOwlIndexes(db.engine,
					new ModelInferenceLogsOwlCreator(db.engine.getQueryUtil()));
			String url = db.connection.getMetaData().getURL();
			AtomicBoolean raced = new AtomicBoolean();
			// the other server saves the workspace between this save's read and its insert
			doAnswer(invocation -> {
				if (raced.compareAndSet(false, true)) {
					try (Connection other = DriverManager.getConnection(url); var statement = other.createStatement()) {
						statement.execute(
								"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, IS_ACTIVE, CONFIG_JSON) VALUES ('w', 'other server', TRUE, '{}')");
					}
				}
				return invocation.callRealMethod();
			}).when(db.connection).prepareStatement(startsWith("INSERT INTO WORKSPACE ("));

			assertFalse(ModelInferenceLogsUtils.saveWorkspace("w", Pair.with(null, null), "Agent", "d", "p",
					new JSONObject("{\"schema_version\":1}"), List.of(listed("tool", "PROJECT")), Set.of("PROJECT")));
			assertTrue(raced.get());
			assertEquals(1, db.count("WORKSPACE"));
			assertEquals("Agent", db.value("SELECT NAME FROM WORKSPACE"));
			assertEquals("{\"schema_version\":1}", db.value("SELECT CONFIG_JSON FROM WORKSPACE"));
			assertEquals("tool", resourceIds(db));
		}
	}

	private static Map<String, String> listed(String resourceId, String resourceType) {
		Map<String, String> resource = new HashMap<>();
		resource.put("workspace_resource_id", resourceType + "-" + resourceId);
		resource.put("resource_id", resourceId);
		resource.put("resource_type", resourceType);
		resource.put("resource_subtype", null);
		return resource;
	}

	private static Object resourceIds(JdbcTestDatabase db) throws Exception {
		return db.value("SELECT LISTAGG(RESOURCE_ID, ',') WITHIN GROUP (ORDER BY RESOURCE_ID) FROM WORKSPACE_RESOURCE");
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
