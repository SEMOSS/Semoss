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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;
import org.json.JSONArray;
import org.json.JSONObject;

import com.github.f4b6a3.uuid.alt.GUID;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.utils.LoginFilters;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.model.MessageFeedback;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.message.MessageType;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.engine.impl.owl.AbstractOwlCreator.OwlIndex;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.sql.SqlInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.GenRowFilters;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.IQuerySort;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;
import prerna.query.querystruct.selectors.QueryOpaqueSelector;
import prerna.query.querystruct.selectors.QueryTypedColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.agent.a2a.A2AAgentHarness;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.SessionIds;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * Reads and writes the model inference logs database: rooms and their messages,
 * feedback, usage, batches, and workspaces with their resources.
 */
public class ModelInferenceLogsUtils {

	private static Logger classLogger = LogManager.getLogger(ModelInferenceLogsUtils.class);

	/**
	 * Writes a room's options as JSON for the OPTIONS column, without HTML
	 * escaping.
	 */
	private static final Gson GSON = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.disableHtmlEscaping().create();

	/**
	 * The tag in a project's metadata that marks it as the project of a workspace.
	 */
	public static final String WORKSPACE_PROJECT_TAG = "Workspace_Project";

	/** Most room ids one lookup by {@code roomIds} accepts. */
	public static final int MAX_PLAYGROUND_ROOM_IDS = 200;

	/**
	 * Start of a MESSAGE column's name in a query struct, as in MESSAGE__ROOM_ID.
	 */
	private static final String MESSAGE_TABLE_NAME = "MESSAGE__";

	/** Start of an AGENT column's name in a query struct. */
	private static final String AGENT_TABLE_NAME = "AGENT__";

	/** Start of a ROOM column's name in a query struct. */
	private static final String ROOM_TABLE_NAME = "ROOM__";

	/** Start of a FEEDBACK column's name in a query struct. */
	private static final String FEEDBACK_TABLE_NAME = "FEEDBACK__";

	/** WORKSPACE_RESOURCE.RESOURCE_TYPE of a skill attached to a workspace. */
	private static final String SKILL_RESOURCE_TYPE = "SKILL";

	/** The ROOM columns a {@link StoredRoom} is read from, on the table alias r. */
	private static final String STORED_ROOM_COLUMNS = "r.ROOM_ID, r.ROOM_NAME, r.PROJECT_ID, r.PARENT_ROOM_ID, r.OPTIONS, "
			+ "COALESCE(r.UPDATED_AT, r.DATE_CREATED) AS DATE_UPDATED";

	/**
	 * A workspace resource by the resource id and type a workspace lists it under.
	 *
	 * @param resourceId   the resource identifier
	 * @param resourceType the resource type, such as PROJECT or SKILL
	 */
	private record ResourceKey(String resourceId, String resourceType) {
	}

	/**
	 * A skill's attachment to a workspace, as
	 * {@link ModelInferenceLogsUtils#attachSkillToWorkspace(String, String, String)}
	 * saved or found it.
	 *
	 * @param workspaceResourceId the skill's WORKSPACE_RESOURCE row
	 * @param created             true when the row was inserted, false when the
	 *                            skill was already attached
	 */
	public record SkillAttachment(String workspaceResourceId, boolean created) {
	}

	/** Column a playground room list is sorted by. */
	public enum PlaygroundRoomSort {
		DATE_CREATED("dateCreated"), DATE_UPDATED("dateUpdated"), NAME("name");

		/** The reactor key that selects this sort. */
		private final String key;

		PlaygroundRoomSort(String key) {
			this.key = key;
		}

		/** The sort for a reactor key; an unknown or blank key is a caller error. */
		public static PlaygroundRoomSort fromKey(String key) {
			for (PlaygroundRoomSort sort : values()) {
				if (sort.key.equalsIgnoreCase(key)) {
					return sort;
				}
			}
			throw new IllegalArgumentException("sortBy must be one of dateCreated, dateUpdated, name");
		}
	}

	/**
	 * How a playground room list is grouped; the group comes first in the order.
	 */
	public enum PlaygroundRoomGroup {
		NONE("none"), AGENT("agent");

		/** The reactor key that selects this grouping. */
		private final String key;

		PlaygroundRoomGroup(String key) {
			this.key = key;
		}

		/**
		 * The grouping for a reactor key; an unknown or blank key is a caller error.
		 */
		public static PlaygroundRoomGroup fromKey(String key) {
			for (PlaygroundRoomGroup group : values()) {
				if (group.key.equalsIgnoreCase(key)) {
					return group;
				}
			}
			throw new IllegalArgumentException("groupBy must be one of none, agent");
		}
	}

	/**
	 * Which playground rooms to list.
	 *
	 * @param search              text to find, case-insensitively; null or blank
	 *                            lists every room
	 * @param searchMessages      whether {@code search} also matches message text,
	 *                            not only the room name
	 * @param pinned              true or false to list only pinned or unpinned
	 *                            rooms; null for both
	 * @param roomIds             only these rooms (at most
	 *                            {@link #MAX_PLAYGROUND_ROOM_IDS}); null for all
	 * @param workspaceId         only rooms started with this agent; null for all
	 * @param includeUnnamedRooms whether rooms without a name are listed
	 * @param includeChildRooms   whether subagent rooms are listed
	 */
	public record PlaygroundRoomFilter(String search, boolean searchMessages, Boolean pinned,
			Collection<String> roomIds, String workspaceId, boolean includeUnnamedRooms, boolean includeChildRooms) {

		/** Every room the user started that has a message. */
		public static PlaygroundRoomFilter all() {
			return new PlaygroundRoomFilter(null, false, null, null, null, false, false);
		}

		/** Whether the list is narrowed to the rooms that match the search text. */
		boolean hasSearch() {
			return !ValueUtils.isBlank(search);
		}
	}

	/**
	 * A room's stored conversation and the columns read beside it, without loading
	 * the room.
	 */
	public record StoredRoom(String roomId, String name, String projectId, String parentRoomId, String options,
			String messages, Timestamp updated) {
	}

	/**
	 * Initializes and migrates the model-inference logging database schema.
	 *
	 * <p>
	 * The stages run in order on one connection through
	 * {@link QueryExecutionUtility#writeInStages}, each logged as it starts and
	 * committed before the next runs: the tables and columns, then the indexes. The
	 * schema statements run one at a time, since several dialects commit DDL
	 * implicitly. The indexes the OWL creator declares follow, as
	 * {@link #syncOwlIndexes(IRDBMSEngine, ModelInferenceLogsOwlCreator)}
	 * describes. The tables stage fills the ROOM_ID and MODEL_ID columns it adds to
	 * an existing table in the same commit, and last, the rows stored without a
	 * login type are filled on a virtual thread, so startup does not wait for them,
	 * as {@link ModelInferenceLogsIdColumnsAndLoginTypeMigration} describes.
	 *
	 * @throws Exception if schema bootstrap or migration fails
	 */
	public static void initModelInferenceLogsDatabase() throws Exception {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		ModelInferenceLogsOwlCreator modelInfCreator = new ModelInferenceLogsOwlCreator(
				modelInferenceLogsDb.getQueryUtil());
		if (modelInfCreator.needsRemake(modelInferenceLogsDb)) {
			modelInfCreator.remakeOwl(modelInferenceLogsDb);
		}
		List<Pair<String, List<Pair<String, String>>>> dbSchema = modelInfCreator.getDBSchema();

		// read before the sync, which adds the id columns an existing table lacks
		ModelInferenceLogsIdColumnsAndLoginTypeMigration.MissingIdColumns missing = ModelInferenceLogsIdColumnsAndLoginTypeMigration
				.findMissingIdColumns(modelInferenceLogsDb);

		// the tables and columns the OWL creator schema declares. ROOM and MESSAGE
		// move to the ROOM_ID and MODEL_ID columns the sync adds in the same commit,
		// so the columns are kept only once they are filled
		JdbcStage.Work tables = conn -> {
			AbstractOwlCreator.syncSchema(modelInferenceLogsDb, conn, dbSchema);
			ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn, missing);
		};
		// the indexes the reads, and the login type fill, look rows up through
		JdbcStage.Work indexes = conn -> syncIndexes(modelInferenceLogsDb, conn);
		QueryExecutionUtility.writeInStages(modelInferenceLogsDb,
				new JdbcStage("tables", "Creating the model inference tables and columns", tables),
				new JdbcStage("indexes", "Creating the model inference indexes", indexes));
		syncOwlIndexes(modelInferenceLogsDb, modelInfCreator);
		// once every index exists, so no fill holds the rows an index waits on
		ModelInferenceLogsIdColumnsAndLoginTypeMigration.startInBackground(modelInferenceLogsDb);
	}

	/**
	 * Creates the indexes {@link ModelInferenceLogsOwlCreator} declares, the
	 * WORKSPACE and WORKSPACE_RESOURCE unique keys among them: one WORKSPACE row
	 * per WORKSPACE_ID, and one WORKSPACE_RESOURCE row per WORKSPACE_ID,
	 * RESOURCE_ID and RESOURCE_TYPE. Two servers seeding a system agent at once, or
	 * two saves of one resource, then save one row, and the other save runs again
	 * on it ({@link QueryExecutionUtility#writeRetryingOnDuplicateKey}). The stages
	 * run on one connection, each committed before the next: the plain indexes
	 * first, so nothing after them holds them back, then the rows the unique keys
	 * refuse are cleared, the unique keys are created, and the plain WORKSPACE_ID
	 * index is dropped, as {@link WorkspaceUniqueKeyMigration} describes. A failure
	 * stops the stages after it, is logged and startup continues; the next start
	 * runs the stages again.
	 *
	 * @param engine     the model inference logs database
	 * @param owlCreator the creator that declares the indexes
	 */
	static void syncOwlIndexes(IRDBMSEngine engine, ModelInferenceLogsOwlCreator owlCreator) {
		try {
			QueryExecutionUtility.writeInStages(engine,
					new JdbcStage("owl indexes", "Creating the plain indexes ModelInferenceLogsOwlCreator declares",
							conn -> owlCreator.syncPlainIndexes(engine, conn)),
					WorkspaceUniqueKeyMigration.removeKeylessRows(),
					WorkspaceUniqueKeyMigration.removeDuplicates(engine),
					new JdbcStage("unique keys", "Creating the unique keys ModelInferenceLogsOwlCreator declares",
							conn -> owlCreator.syncUniqueIndexes(engine, conn)),
					WorkspaceUniqueKeyMigration.dropWorkspaceIdIndex(engine));
		} catch (Exception e) {
			classLogger.warn(
					"Unable to create the indexes ModelInferenceLogsOwlCreator declares; the next start tries again",
					e);
		}
	}

	/**
	 * Creates each index of the model-inference logging tables that does not exist
	 * yet, on the caller's connection.
	 *
	 * @param engine model-inference logs engine
	 * @param conn   database connection
	 * @throws SQLException if an index cannot be created
	 */
	private static void syncIndexes(IRDBMSEngine engine, Connection conn) throws SQLException {
		AbstractOwlCreator.syncIndexes(engine, conn, List.of(
				OwlIndex.of("MESSAGE_INSIGHT_ID_INDEX", "MESSAGE", "INSIGHT_ID"),
				OwlIndex.of("MESSAGE_ROOM_ID_INDEX", "MESSAGE", "ROOM_ID"),
				OwlIndex.of("MESSAGE_USER_ID_INDEX", "MESSAGE", "USER_ID"),
				OwlIndex.of("MESSAGE_DATE_CREATED_INDEX", "MESSAGE", "DATE_CREATED"),
				// usage limit counters are filled from these
				OwlIndex.of("MESSAGE_USER_AGENT_DATE_INDEX", "MESSAGE", "USER_ID", "AGENT_ID", "DATE_CREATED"),
				OwlIndex.of("MESSAGE_BILLED_AGENT_DATE_INDEX", "MESSAGE", "BILLED_SOURCE_TYPE", "BILLED_SUBJECT_ID",
						"AGENT_ID", "DATE_CREATED"),
				OwlIndex.of("ROOM_INSIGHT_ID_INDEX", "ROOM", "INSIGHT_ID"),
				OwlIndex.of("ROOM_ROOM_ID_INDEX", "ROOM", "ROOM_ID"),
				OwlIndex.of("ROOM_USER_ID_INDEX", "ROOM", "USER_ID"),
				OwlIndex.of("ROOM_IS_ACTIVE_INDEX", "ROOM", "IS_ACTIVE"),
				OwlIndex.of("ROOM_WORKSPACE_ID_INDEX", "ROOM", "WORKSPACE_ID"),
				OwlIndex.of("WORKSPACE_OWNER_INDEX", "WORKSPACE", "OWNER"),
				OwlIndex.of("AGENT_RUN_RUN_ID_INDEX", "AGENT_RUN", "RUN_ID"),
				OwlIndex.of("AGENT_RUN_ROOM_ID_INDEX", "AGENT_RUN", "ROOM_ID"),
				OwlIndex.of("AGENT_RUN_PARENT_RUN_ID_INDEX", "AGENT_RUN", "PARENT_RUN_ID"),
				OwlIndex.of("AGENT_RUN_USER_WORKSPACE_DATE_INDEX", "AGENT_RUN", "USER_ID", "WORKSPACE_ID",
						"DATE_CREATED"),
				OwlIndex.of("AGENT_RUN_USER_ROOM_DATE_INDEX", "AGENT_RUN", "USER_ID", "ROOM_ID", "DATE_CREATED"),
				OwlIndex.of("AGENT_RUN_ACTION_RUN_ID_INDEX", "AGENT_RUN_ACTION", "RUN_ID"),
				// an action is read by its id, and a person's assigned actions by their login
				// and the tool, newest first
				OwlIndex.of("AGENT_RUN_ACTION_ACTION_ID_INDEX", "AGENT_RUN_ACTION", "ACTION_ID"),
				OwlIndex.of("AGENT_RUN_ACTION_USER_TOOL_DATE_INDEX", "AGENT_RUN_ACTION", "USER_ID", "USER_TYPE",
						"TOOL_NAME", "DATE_CREATED"),
				// the playground room list sorts by last activity
				OwlIndex.of("ROOM_USER_PROJECT_UPDATED_INDEX", "ROOM", "USER_ID", "PROJECT_ID", "UPDATED_AT"),
				// hit limits count a room's hits, a user's hits in a window, and check a
				// user's lock on every call to an engine that has limits
				OwlIndex.of("GUARDRAIL_HIT_ENGINE_ROOM_INDEX", "GUARDRAIL_HIT", "ENGINE_ID", "ROOM_ID"),
				OwlIndex.of("GUARDRAIL_HIT_ENGINE_USER_DATE_INDEX", "GUARDRAIL_HIT", "ENGINE_ID", "USER_ID",
						"DATE_CREATED"),
				OwlIndex.of("GUARDRAIL_LOCK_ENGINE_USER_INDEX", "GUARDRAIL_LOCK", "ENGINE_ID", "USER_ID",
						"LOCKED_UNTIL")));
	}

	/**
	 * Checks whether the given user authored the given message.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param messageId     message identifier
	 * @return {@code true} when the message belongs to the user
	 */
	public static boolean userIsMessageAuthor(Pair<String, String> userIdAndType, String messageId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT, "MESSAGE__MESSAGE_ID", "Counts"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__MESSAGE_ID", "==", messageId));
		qs.addExplicitFilter(LoginFilters.belongsToLogin("MESSAGE__USER_ID", "MESSAGE__USER_TYPE", userIdAndType));
		boolean isAuthor = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			while (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val == null) {
					break;
				}
				int intVal = ((Number) val).intValue();
				if (intVal > 0) {
					isAuthor = true;
					break;
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to verify message ownership for userId '{}' and messageId '{}'.",
					userIdAndType.getValue0(), messageId, e);
		}
		return isAuthor;
	}

	/**
	 * Returns true when the user submitted the given batch (batch_submit row
	 * exists).
	 *
	 * @param userIdAndType   the user's id and login type; a null type matches the
	 *                        id under any type
	 * @param providerBatchId the provider's batch id
	 * @return whether the user submitted the batch
	 */
	public static boolean userOwnsBatch(Pair<String, String> userIdAndType, String providerBatchId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		if (db == null) {
			return false;
		}
		String query = "SELECT COUNT(*) FROM MESSAGE WHERE TRANSACTION_ID = ? AND " + ownerCondition(userIdAndType)
				+ " AND MESSAGE_METHOD = 'batch_submit'";
		try {
			return Boolean.TRUE.equals(QueryExecutionUtility.queryOne(db, query, ps -> {
				ps.setString(1, providerBatchId);
				bindOwner(ps, 2, userIdAndType);
			}, rs -> rs.getInt(1) > 0));
		} catch (Exception e) {
			classLogger.error("Batch ownership check failed for batch '{}'", providerBatchId, e);
		}
		return false;
	}

	/**
	 * Returns the user's batch submissions for an engine, most recent first. Each
	 * map has: providerBatchId, submittedAt, engineId, requestCount.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param engineId      the engine
	 * @param limit         the most batches to return
	 * @return the user's batches
	 */
	public static List<Map<String, Object>> getUserBatches(Pair<String, String> userIdAndType, String engineId,
			int limit) {
		List<Map<String, Object>> out = new ArrayList<>();
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		if (db == null) {
			return out;
		}
		String query = "SELECT TRANSACTION_ID, DATE_CREATED, AGENT_ID, MESSAGE_DATA FROM MESSAGE WHERE "
				+ ownerCondition(userIdAndType) + " AND AGENT_ID = ? AND MESSAGE_METHOD = 'batch_submit'"
				+ " ORDER BY DATE_CREATED DESC LIMIT ?";
		try {
			QueryExecutionUtility.queryList(db, query, ps -> {
				int index = bindOwner(ps, 1, userIdAndType);
				ps.setString(index++, engineId);
				ps.setInt(index, limit);
			}, rs -> {
				Map<String, Object> row = new HashMap<>();
				row.put("batchId", rs.getString("TRANSACTION_ID"));
				row.put("submittedAt", rs.getString("DATE_CREATED"));
				row.put("engineId", rs.getString("AGENT_ID"));
				String msgData = db.getQueryUtil().handleBlobRetrieval(rs, "MESSAGE_DATA");
				if (msgData != null) {
					try {
						row.put("requestCount", Integer.parseInt(msgData.trim()));
					} catch (NumberFormatException ignore) {
						// non-numeric stored data
					}
				}
				return row;
			}, out);
		} catch (Exception e) {
			classLogger.warn("Failed to list batches for user '{}'", userIdAndType.getValue0(), e);
		}
		return out;
	}

	/**
	 * Returns the stored input prompts for a batch as transactionId -> command map.
	 * Queries INPUT rows in the batch room (ROOM_ID = "mb_<batchId>") written at
	 * submit time; ModelBatchManager.batchTransactionId gives a request's id.
	 *
	 * @param userIdAndType   the user's id and login type; a null type matches the
	 *                        id under any type
	 * @param providerBatchId the provider's batch id
	 * @return each request's transaction id with its stored input
	 */
	public static Map<String, String> getBatchInputs(Pair<String, String> userIdAndType, String providerBatchId) {
		Map<String, String> out = new HashMap<>();
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		if (db == null) {
			return out;
		}
		String roomId = "mb_" + providerBatchId;
		String query = "SELECT TRANSACTION_ID, MESSAGE_DATA FROM MESSAGE WHERE ROOM_ID = ? AND "
				+ ownerCondition(userIdAndType) + " AND MESSAGE_TYPE = 'INPUT' AND MESSAGE_METHOD = 'batch'";
		try {
			QueryExecutionUtility.read(db, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(query)) {
					ps.setString(1, roomId);
					bindOwner(ps, 2, userIdAndType);

					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							String txnId = rs.getString("TRANSACTION_ID");
							String command = db.getQueryUtil().handleBlobRetrieval(rs, "MESSAGE_DATA");
							if (txnId != null && command != null) {
								out.put(txnId, command);
							}
						}
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.warn("Failed to retrieve batch inputs for batch '{}'", providerBatchId, e);
		}
		return out;
	}

	/**
	 * Reads which results of a batch already have their RESPONSE row, so a read of
	 * the results neither bills nor records them again. The marks that dedupe reads
	 * are lost when the in-memory counter store, or a Redis with no persistence,
	 * restarts; these rows are not.
	 *
	 * @param providerBatchId the provider's batch id
	 * @return the transaction ids ({@code batchId.customId}) of the results already
	 *         recorded; empty when the inference logs are off or cannot be read
	 */
	public static Set<String> getRecordedBatchResults(String providerBatchId) {
		Set<String> recorded = new HashSet<>();
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		if (db == null) {
			return recorded;
		}
		String query = "SELECT TRANSACTION_ID FROM MESSAGE"
				+ " WHERE ROOM_ID = ? AND MESSAGE_TYPE = 'RESPONSE' AND MESSAGE_METHOD = 'batch'";
		try {
			QueryExecutionUtility.read(db, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(query)) {
					ps.setString(1, "mb_" + providerBatchId);
					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							String txnId = rs.getString("TRANSACTION_ID");
							if (txnId != null) {
								recorded.add(txnId);
							}
						}
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.warn("Failed to read the recorded results of batch '{}'", providerBatchId, e);
		}
		return recorded;
	}

	/**
	 * Sets MESSAGE_TOKENS + INPUT_TOKENS on the submit-time INPUT row for a batch
	 * item. The INPUT row is written at submit time before token counts are known;
	 * this back-fills them at results time so usage analytics (which derive the
	 * input/ response split from MESSAGE_TOKENS keyed on MESSAGE_TYPE) are correct.
	 * Matched by the per-item TRANSACTION_ID ("batchId.customId").
	 */
	public static void updateBatchInputTokens(String transactionId, Integer inputTokens) {
		if (inputTokens == null) {
			return;
		}
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		if (db == null) {
			return;
		}
		String query = "UPDATE MESSAGE SET MESSAGE_TOKENS = ?, INPUT_TOKENS = ?"
				+ " WHERE TRANSACTION_ID = ? AND MESSAGE_TYPE = 'INPUT' AND MESSAGE_METHOD = 'batch'";
		try {
			QueryExecutionUtility.executeUpdate(db, query, ps -> {
				ps.setInt(1, inputTokens);
				ps.setInt(2, inputTokens);
				ps.setString(3, transactionId);
			});
		} catch (Exception e) {
			classLogger.warn("Failed to update batch input tokens for transaction '{}'", transactionId, e);
		}
	}

	/**
	 * Upserts feedback for a response message.
	 *
	 * @param feedback feedback payload
	 */
	public static void recordFeedback(MessageFeedback feedback) {
		if (feedbackExists(feedback.getMessageId())) {
			updateFeedback(feedback);
		} else {
			insertFeedback(feedback);
		}
	}

	/**
	 * Checks whether a feedback record exists for a response message.
	 *
	 * @param messageId message identifier
	 * @return {@code true} if feedback already exists
	 */
	public static boolean feedbackExists(String messageId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				FEEDBACK_TABLE_NAME + "MESSAGE_ID", "Counts"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(FEEDBACK_TABLE_NAME + "MESSAGE_ID", "==", messageId));
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			while (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val == null) {
					return false;
				}
				int intVal = ((Number) val).intValue();
				if (intVal > 0) {
					return true;
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to check whether feedback exists for messageId '{}'.", messageId, e);
			throw new SemossPixelException("Error while checking feedbackExists or not ." + e.getMessage());
		}
		return false;
	}

	/**
	 * Inserts a new feedback row for a response message.
	 *
	 * @param feedback feedback payload
	 */
	public static void insertFeedback(MessageFeedback feedback) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "INSERT INTO FEEDBACK (MESSAGE_ID, FEEDBACK_TEXT, FEEDBACK_DATE, RATING) "
				+ "VALUES (?, ?, ?, ?)";
		try {
			QueryExecutionUtility.executeUpdate(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, feedback.getMessageId());
				ps.setString(index++, feedback.getFeedbackText());
				ps.setTimestamp(index++, Timestamp.valueOf(feedback.getFeedbackDate().getLocalDateTime()));
				ps.setBoolean(index++, feedback.getRating());
			});
		} catch (Exception e) {
			classLogger.error("Failed to insert feedback for messageId '{}'.", feedback.getMessageId(), e);
			throw new SemossPixelException("Unable to insert feedback: " + e.getMessage());
		}
	}

	/**
	 * Updates an existing feedback row for a response message.
	 *
	 * @param feedback feedback payload
	 */
	public static void updateFeedback(MessageFeedback feedback) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(
						"UPDATE FEEDBACK SET FEEDBACK_TEXT=?, FEEDBACK_DATE=?, RATING=? WHERE MESSAGE_ID=?")) {
					if (ps == null) {
						throw new IllegalArgumentException("Error generating prepared statement to update feedback");
					}
					try {
						int parameterIndex = 1;
						modelInferenceLogsDb.getQueryUtil().setNullableLargeText(ps, parameterIndex++,
								feedback.getFeedbackText());
						ps.setTimestamp(parameterIndex++,
								Timestamp.valueOf(feedback.getFeedbackDate().getLocalDateTime()));
						ps.setBoolean(parameterIndex++, feedback.getRating());
						ps.setString(parameterIndex++, feedback.getMessageId());
						ps.executeUpdate();
					} catch (Exception e) {
						classLogger.error("Failed to update feedback row for messageId '{}'.", feedback.getMessageId(),
								e);
						throw e;
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Feedback update flow failed for messageId '{}'.", feedback.getMessageId(), e);
		}
	}

	/* -------- USAGE HELPER FUNCTIONS ------- */

	/**
	 * Returns raw usage rows for a model/engine, including token and request
	 * metadata.
	 *
	 * @param engineId  engine identifier
	 * @param limit     max rows to return (nullable)
	 * @param offset    rows to skip (nullable)
	 * @param startDate inclusive start date filter (nullable)
	 * @param endDate   inclusive end date filter (nullable)
	 * @return usage rows for the requested engine
	 */
	public static List<Map<String, Object>> getOverAllEngineUsageFromModelInferenceLogs(String engineId, String limit,
			String offset, String startDate, String endDate) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_ID"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_TYPE"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_TOKENS"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_METHOD"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "DATE_CREATED"));
		qs.addSelector(new QueryColumnSelector(AGENT_TABLE_NAME + "AGENT_NAME"));
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_NAME"));

		qs.addRelation(MESSAGE_TABLE_NAME + "AGENT_ID", AGENT_TABLE_NAME + "AGENT_ID", "left.join");
		qs.addRelation(MESSAGE_TABLE_NAME + "AGENT_ID", ROOM_TABLE_NAME + "AGENT_ID", "left.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__AGENT_ID", "==", engineId));
		addStartDateEndDateFilter(qs, startDate, endDate);

		addLimitAndOffSet(qs, limit, offset);
		// order descending
		qs.addOrderBy(MESSAGE_TABLE_NAME + "DATE_CREATED", "DESC");
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Returns token and request totals by project for a given engine.
	 *
	 * @param engineId  engine identifier
	 * @param limit     max rows to return (nullable)
	 * @param offset    rows to skip (nullable)
	 * @param startDate inclusive start date filter (nullable)
	 * @param endDate   inclusive end date filter (nullable)
	 * @return aggregated per-project usage rows
	 */
	public static List<Map<String, Object>> getTokenUsagePerProjectForEngine(String engineId, String limit,
			String offset, String startDate, String endDate) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_NAME"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "TOTAL_NUMBER_OF_TOKENS"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				MESSAGE_TABLE_NAME + "MESSAGE_ID", "TOTAL_NUMBER_OF_REQUEST"));

		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_ID"));
		qs.addRelation(MESSAGE_TABLE_NAME + "AGENT_ID", ROOM_TABLE_NAME + "AGENT_ID", "left.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", engineId));
		addStartDateEndDateFilter(qs, startDate, endDate);

		addLimitAndOffSet(qs, limit, offset);
		qs.addGroupBy(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_NAME"));
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Applies pagination values to a query struct.
	 *
	 * @param qs     query struct to update
	 * @param limit  max rows to return (nullable)
	 * @param offset rows to skip (nullable)
	 */
	private static void addLimitAndOffSet(SelectQueryStruct qs, String limit, String offset) {
		Long long_limit = -1L;
		Long long_offset = -1L;
		if (!ValueUtils.isBlank(limit)) {
			long_limit = ((Number) Double.parseDouble(limit)).longValue();
		}
		if (!ValueUtils.isBlank(offset)) {
			long_offset = ((Number) Double.parseDouble(offset)).longValue();
		}
		qs.setLimit(long_limit);
		qs.setOffSet(long_offset);
	}

	/**
	 * Returns token usage totals grouped by user for a specific engine.
	 *
	 * @param engineId  engine identifier
	 * @param limit     max rows to return (nullable)
	 * @param offset    rows to skip (nullable)
	 * @param startDate inclusive start date filter (nullable)
	 * @param endDate   inclusive end date filter (nullable)
	 * @return per-user usage rows
	 */
	public static List<Map<String, Object>> getUserUsagePerEngine(String engineId, String limit, String offset,
			String startDate, String endDate) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_NAME"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_ID"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_TYPE"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "TOTAL_NUMBER_OF_TOKENS"));

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", engineId));
		addStartDateEndDateFilter(qs, startDate, endDate);

		addLimitAndOffSet(qs, limit, offset);
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_NAME"));
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_ID"));
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_TYPE"));

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Adds a DATE_CREATED range filter to a message query when both dates are
	 * provided.
	 *
	 * @param qs        query struct to update
	 * @param startDate inclusive start date (nullable)
	 * @param endDate   inclusive end date (nullable)
	 */
	private static void addStartDateEndDateFilter(SelectQueryStruct qs, String startDate, String endDate) {
		if (!ValueUtils.isBlank(startDate) && !ValueUtils.isBlank(endDate)) {
			AndQueryFilter andFilters = new AndQueryFilter();
			andFilters.addFilter(
					SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "DATE_CREATED", ">=", startDate));
			andFilters.addFilter(
					SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "DATE_CREATED", "<=", endDate));
			qs.addExplicitFilter(andFilters);
		}
	}

	/**
	 * Returns top-level message usage metrics for a project.
	 *
	 * @param projectId project identifier
	 * @return project usage summary
	 */
	public static Map<String, Object> getProjectUsageFromModelInferenceLogs(String projectId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		// First get a list of roomIds from Room
		List<String> roomIdList = getRoomIdListPerProject(projectId);
		// Second query against message to find number of unique calls? Not sure what we
		// are tracking from projects just yet
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT, "MESSAGE__MESSAGE_ID",
				"Unique_Calls"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__ROOM_ID", "==", roomIdList));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__MESSAGE_TYPE", "==", "INPUT"));
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs).get(0);
	}

	/**
	 * Returns room IDs associated with a project.
	 *
	 * @param projectId project identifier
	 * @return room ID list
	 */
	public static List<String> getRoomIdListPerProject(String projectId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__PROJECT_ID", "==", projectId));
		List<String> insightIdList = QueryExecutionUtility.flushToListString(modelInferenceLogsDb, qs);
		return insightIdList;
	}

	/**
	 * Creates a conversation row and returns the generated room/conversation ID.
	 *
	 * @param roomName      display name of the room
	 * @param roomContext   room context payload
	 * @param userIdAndType the owner's id and login type; a null type stores none
	 * @param userName      owner display name
	 * @param userEmail     owner email
	 * @param agentType     model/agent type
	 * @param agentId       model/agent id
	 * @param isActive      active state
	 * @param projectId     project id
	 * @param projectName   project name
	 * @return generated conversation/room id
	 */
	public static String doCreateNewConversation(String roomName, String roomContext,
			Pair<String, String> userIdAndType, String userName, String userEmail, String agentType, String agentId,
			Boolean isActive, String projectId, String projectName) {
		String convoId = GUID.v7().toUUID().toString();
		doCreateNewConversation(convoId, convoId, roomName, roomContext, userIdAndType, userName, userEmail, agentType,
				agentId, isActive, projectId, projectName, null, null, null);
		return convoId;
	}

	/**
	 * Creates a conversation row using the insight id as both INSIGHT_ID and
	 * ROOM_ID.
	 *
	 * @param insightId     insight id (also used as room id)
	 * @param roomName      display name of the room
	 * @param roomContext   room context payload
	 * @param userIdAndType the owner's id and login type; a null type stores none
	 * @param userName      owner display name
	 * @param userEmail     owner email
	 * @param agentType     model/agent type
	 * @param agentId       model/agent id
	 * @param isActive      active state
	 * @param projectId     project id
	 * @param projectName   project name
	 */
	public static void doCreateNewConversation(String insightId, String roomName, String roomContext,
			Pair<String, String> userIdAndType, String userName, String userEmail, String agentType, String agentId,
			Boolean isActive, String projectId, String projectName) {

		doCreateNewConversation(insightId, insightId, roomName, roomContext, userIdAndType, userName, userEmail,
				agentType, agentId, isActive, projectId, projectName, null, null, null);
	}

	/**
	 * Creates a conversation row with options support.
	 *
	 * @param insightId     insight identifier
	 * @param roomId        room identifier
	 * @param roomName      display name of the room
	 * @param roomContext   room context payload
	 * @param userIdAndType the owner's id and login type; a null type stores none
	 * @param userName      owner display name
	 * @param userEmail     owner email
	 * @param agentType     model/agent type
	 * @param agentId       model/agent id
	 * @param isActive      active state
	 * @param projectId     project id
	 * @param projectName   project name
	 * @param options       optional room options map
	 */
	public static void doCreateNewConversation(String insightId, String roomId, String roomName, String roomContext,
			Pair<String, String> userIdAndType, String userName, String userEmail, String agentType, String agentId,
			Boolean isActive, String projectId, String projectName, Map<String, Object> options) {

		doCreateNewConversation(insightId, roomId, roomName, roomContext, userIdAndType, userName, userEmail, agentType,
				agentId, isActive, projectId, projectName, null, options, null);
	}

	/**
	 * Creates a conversation row with optional workspace and options metadata.
	 *
	 * @param insightId     insight identifier
	 * @param roomId        room identifier
	 * @param roomName      display name of the room
	 * @param roomContext   room context payload
	 * @param userIdAndType the owner's id and login type; a null type stores none
	 * @param userName      owner display name
	 * @param userEmail     owner email
	 * @param agentType     model/agent type
	 * @param agentId       model/agent id
	 * @param isActive      active state
	 * @param projectId     project id
	 * @param projectName   project name
	 * @param workspaceId   workspace id (nullable)
	 * @param options       optional room options map
	 */
	public static void doCreateNewConversation(String insightId, String roomId, String roomName, String roomContext,
			Pair<String, String> userIdAndType, String userName, String userEmail, String agentType, String agentId,
			Boolean isActive, String projectId, String projectName, String workspaceId, Map<String, Object> options,
			String parentRoomId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "INSERT INTO ROOM (INSIGHT_ID, ROOM_ID, ROOM_NAME, "
				+ "ROOM_CONTEXT, USER_ID, USER_TYPE, USER_NAME, USER_EMAIL_ID, AGENT_TYPE, AGENT_ID, IS_ACTIVE, "
				+ "DATE_CREATED, PROJECT_ID, PROJECT_NAME, WORKSPACE_ID, OPTIONS, PARENT_ROOM_ID) "
				+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
		try {
			QueryExecutionUtility.executeUpdate(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, insightId);
				ps.setString(index++, roomId);
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, roomName);
				modelInferenceLogsDb.getQueryUtil().setNullableLargeText(ps, index++, roomContext);
				ps.setString(index++, userIdAndType.getValue0());
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, userIdAndType.getValue1());
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, userName);
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, userEmail);
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, agentType);
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, agentId);
				ps.setBoolean(index++, isActive);
				ps.setTimestamp(index++, Utility.getCurrentSqlTimestampUTC());
				ps.setString(index++, projectId);
				ps.setString(index++, projectName);
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, workspaceId);
				modelInferenceLogsDb.getQueryUtil().setNullableJson(ps, index++, options, GSON);
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, parentRoomId);
			});
		} catch (Exception e) {
			classLogger.error("Failed to create conversation room record for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
	}

	/**
	 * Checks whether a room exists.
	 *
	 * @param roomId room identifier
	 * @return {@code true} if at least one room row exists
	 */
	public static boolean doCheckRoomExists(String roomId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT COUNT(*) FROM ROOM WHERE ROOM_ID = ?";
		try {
			return Boolean.TRUE.equals(QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, roomId);
			}, rs -> {
				int count = rs.getInt(1);
				return count >= 1;
			}));
		} catch (Exception e) {
			classLogger.error("Failed to check whether room exists for roomId '{}'.", roomId, e);
		}
		return false;
	}

	/**
	 * Checks whether a room exists and belongs to the given user.
	 * <p>
	 * This is the cheapest way to validate room access - it only touches the ROOM
	 * table and never loads the room's messages, builds a {@link Room}, populates
	 * the user's room hash, or takes the room mutation lock. Use this instead of
	 * {@code RoomUtils.getOrLoadRoom} when the caller only needs an access check.
	 * Inactive (closed) rooms are still considered accessible here, matching the
	 * behavior of {@link #getRoomById(String, Pair)}.
	 * </p>
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return {@code true} if the room exists for this user
	 */
	public static boolean doCheckRoomExistsForUser(String roomId, Pair<String, String> userIdAndType) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT COUNT(*) FROM ROOM WHERE ROOM_ID = ? AND " + ownerCondition(userIdAndType);
		try {
			return Boolean.TRUE.equals(QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, ps -> {
				ps.setString(1, roomId);
				bindOwner(ps, 2, userIdAndType);
			}, rs -> {
				int count = rs.getInt(1);
				return count >= 1;
			}));
		} catch (Exception e) {
			classLogger.error("Failed to check whether room exists for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
		return false;
	}

	/**
	 * Aggregates token and latency stats from the MESSAGE table for one room. Token
	 * columns are split by row type (INPUT rows carry input/cache tokens, RESPONSE
	 * rows carry output/thinking tokens) and RESPONSE_TIME is duplicated on both
	 * rows of a call, so latency is read from RESPONSE rows only.
	 * <p>
	 * Callers must validate room ownership before calling - this aggregates by
	 * ROOM_ID alone.
	 * </p>
	 *
	 * @param roomId room identifier
	 * @return stats map; {@code available=false} when no rows were found
	 */
	public static Map<String, Object> getRoomTokenAndLatencyStats(String roomId) {
		Map<String, Object> stats = new HashMap<>();
		stats.put("available", false);
		if (roomId == null || roomId.isBlank()) {
			return stats;
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT MESSAGE_TYPE, COUNT(MESSAGE_ID), SUM(INPUT_TOKENS), SUM(OUTPUT_TOKENS), "
				+ "SUM(THINKING_TOKENS), SUM(CACHE_READ_TOKENS), SUM(CACHE_CREATION_TOKENS), "
				+ "SUM(RESPONSE_TIME), AVG(RESPONSE_TIME), MAX(RESPONSE_TIME) "
				+ "FROM MESSAGE WHERE ROOM_ID = ? GROUP BY MESSAGE_TYPE";
		try {
			QueryExecutionUtility.read(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(query)) {
					ps.setString(1, roomId);
					if (ps.execute()) {
						try (ResultSet rs = ps.getResultSet()) {
							while (rs.next()) {
								String messageType = rs.getString(1);
								if ("RESPONSE".equalsIgnoreCase(messageType)) {
									stats.put("available", true);
									stats.put("llmCalls", rs.getLong(2));
									stats.put("outputTokens", rs.getLong(4));
									stats.put("thinkingTokens", rs.getLong(5));
									stats.put("totalResponseTimeMs", rs.getDouble(8));
									stats.put("avgResponseTimeMs", Math.round(rs.getDouble(9) * 100.0) / 100.0);
									stats.put("maxResponseTimeMs", rs.getDouble(10));
								} else if ("INPUT".equalsIgnoreCase(messageType)) {
									stats.put("available", true);
									stats.put("inputTokens", rs.getLong(3));
									stats.put("cacheReadTokens", rs.getLong(6));
									stats.put("cacheCreationTokens", rs.getLong(7));
								}
							}
						}
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to aggregate inference stats for roomId '{}'.", roomId, e);
		}
		return stats;
	}

	/**
	 * Checks whether a message exists in a room (used by message-id migration
	 * validation).
	 *
	 * @param roomId    room identifier
	 * @param messageId message identifier
	 * @return {@code true} when the room/message pair exists
	 */
	public static boolean doCheckMessageIdMigration(String roomId, String messageId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT COUNT(*) FROM MESSAGE WHERE ROOM_ID = ? AND MESSAGE_ID = ?";
		try {
			return Boolean.TRUE.equals(QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, roomId);
				ps.setString(index++, messageId);
			}, rs -> {
				int count = rs.getInt(1);
				return count >= 1;
			}));
		} catch (Exception e) {
			classLogger.error("Failed to validate message migration for roomId '{}' and messageId '{}'.", roomId,
					messageId, e);
		}
		return false;
	}

	/**
	 * Checks whether an agent/model id exists in the AGENT table.
	 *
	 * @param agentId agent identifier
	 * @return {@code true} if the agent is registered
	 */
	public static boolean doModelIsRegistered(String agentId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT COUNT(*) FROM AGENT WHERE AGENT_ID = ?";
		try {
			return Boolean.TRUE.equals(QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, agentId);
			}, rs -> {
				int count = rs.getInt(1);
				return count >= 1;
			}));
		} catch (Exception e) {
			classLogger.error("Failed to check whether agent is registered for agentId '{}'.", agentId, e);
		}
		return false;
	}

	/**
	 * Creates an agent row with a generated id.
	 *
	 * @param agentName        agent display name
	 * @param agentDescription description text
	 * @param agentType        agent/model type
	 * @param author           the id and login type of the user whose call adds it;
	 *                         a null type stores none
	 * @return generated agent id
	 */
	public static String doCreateNewAgent(String agentName, String agentDescription, String agentType,
			Pair<String, String> author) {
		String agentId = GUID.v7().toUUID().toString();
		doCreateNewAgent(agentId, agentName, agentDescription, agentType, author);
		return agentId;
	}

	/**
	 * Creates an agent row with an explicit id.
	 *
	 * @param agentId          agent identifier
	 * @param agentName        agent display name
	 * @param agentDescription description text
	 * @param agentType        agent/model type
	 * @param author           the id and login type of the user whose call adds it;
	 *                         a null type stores none
	 */
	public static void doCreateNewAgent(String agentId, String agentName, String agentDescription, String agentType,
			Pair<String, String> author) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "INSERT INTO AGENT (AGENT_ID, AGENT_NAME, DESCRIPTION, AGENT_TYPE, "
				+ "AUTHOR, AUTHOR_TYPE, DATE_CREATED) VALUES (?, ?, ?, ?, ?, ?, ?)";
		try {
			QueryExecutionUtility.executeUpdate(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, agentId);
				ps.setString(index++, agentName);
				ps.setString(index++, agentDescription);
				ps.setString(index++, agentType);
				ps.setString(index++, author.getValue0());
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, author.getValue1());
				ps.setTimestamp(index++, Utility.getCurrentSqlTimestampUTC());
			});
		} catch (Exception e) {
			classLogger.error("Failed to create agent record for agentId '{}'.", agentId, e);
		}
	}

	/**
	 * Records a message using the current time and room id derived from insight id.
	 *
	 * @param messageId     message id
	 * @param messageType   message type
	 * @param messageData   serialized message payload
	 * @param messageMethod message method (for example, {@code ask})
	 * @param tokenSize     token count
	 * @param reponseTime   model response time
	 * @param agentId       agent/model id
	 * @param insightId     insight id
	 * @param sessionId     session id; the table keeps its hash
	 * @param userIdAndType the user's id and login type
	 * @param userName      user display name
	 * @param userEmail     user email
	 */
	public static void doRecordMessage(String messageId, String messageType, String messageData, String messageMethod,
			Integer tokenSize, Double reponseTime, String agentId, String insightId, String sessionId,
			Pair<String, String> userIdAndType, String userName, String userEmail) {
		ZonedDateTime dateCreated = ZonedDateTime.now();
		doRecordMessage(messageId, null, messageType, messageData, messageMethod, tokenSize, null, null, null, null,
				null, reponseTime, dateCreated, agentId, insightId, sessionId, insightId, // roomId
				userIdAndType, userName, userEmail);
	}

	/**
	 * Records a message using an explicit created timestamp.
	 *
	 * @param messageId     message id
	 * @param messageType   message type
	 * @param messageData   serialized message payload
	 * @param messageMethod message method
	 * @param tokenSize     token count
	 * @param reponseTime   model response time
	 * @param dateCreated   created time
	 * @param agentId       agent/model id
	 * @param insightId     insight id
	 * @param sessionId     session id
	 * @param roomId        room id
	 * @param userIdAndType the user's id and login type
	 * @param userName      user display name
	 * @param userEmail     user email
	 */
	public static void doRecordMessage(String messageId, String messageType, String messageData, String messageMethod,
			Integer tokenSize, Double reponseTime, ZonedDateTime dateCreated, String agentId, String insightId,
			String sessionId, String roomId, Pair<String, String> userIdAndType, String userName, String userEmail) {
		doRecordMessage(messageId, null, messageType, messageData, messageMethod, tokenSize, null, null, null, null,
				null, reponseTime, dateCreated, agentId, insightId, sessionId, insightId, // roomId
				userIdAndType, userName, userEmail);
	}

	/**
	 * Records a message row with full metadata, including optional transaction id.
	 *
	 * @param messageId     message id
	 * @param transactionId transaction id (nullable)
	 * @param messageType   message type
	 * @param messageData   serialized message payload
	 * @param messageMethod message method
	 * @param tokenSize     token count
	 * @param reponseTime   model response time
	 * @param dateCreated   created time
	 * @param agentId       agent/model id
	 * @param insightId     insight id
	 * @param sessionId     session id
	 * @param roomId        room id
	 * @param userIdAndType the user's id and login type
	 * @param userName      user display name
	 * @param userEmail     user email
	 */
	public static void doRecordMessage(String messageId, String transactionId, String messageType, String messageData,
			String messageMethod, Integer tokenSize, Double reponseTime, ZonedDateTime dateCreated, String agentId,
			String insightId, String sessionId, String roomId, Pair<String, String> userIdAndType, String userName,
			String userEmail) {
		doRecordMessage(messageId, transactionId, messageType, messageData, messageMethod, tokenSize, null, null, null,
				null, null, reponseTime, dateCreated, agentId, insightId, sessionId, roomId, userIdAndType, userName,
				userEmail);
	}

	/**
	 * Records a message row with granular, nullable per-transaction token counts.
	 * THINKING_TOKENS is intended for the RESPONSE row only (assistant output);
	 * pass null for the INPUT row.
	 */
	public static void doRecordMessage(String messageId, String transactionId, String messageType, String messageData,
			String messageMethod, Integer tokenSize, Integer inputTokens, Integer outputTokens, Integer cacheReadTokens,
			Integer cacheCreationTokens, Integer thinkingTokens, Double reponseTime, ZonedDateTime dateCreated,
			String agentId, String insightId, String sessionId, String roomId, Pair<String, String> userIdAndType,
			String userName, String userEmail) {
		doRecordMessage(messageId, transactionId, messageType, messageData, messageMethod, tokenSize, inputTokens,
				outputTokens, cacheReadTokens, cacheCreationTokens, thinkingTokens, reponseTime, dateCreated, agentId,
				insightId, sessionId, roomId, userIdAndType, userName, userEmail, null, null, null, null);
	}

	/**
	 * Records a message row with granular, nullable per-transaction token counts,
	 * the primary login's id and type, and the usage limit source the call was
	 * billed to. THINKING_TOKENS, RESPONSE_TIME and COST_MICROS are intended for
	 * the RESPONSE row only; pass null for the INPUT row.
	 *
	 * @param userIdAndType     the primary login's id and type
	 * @param billedSourceType  the source billed, for {@code BILLED_SOURCE_TYPE}:
	 *                          {@code USER}, {@code TEAM}, {@code PUBLIC},
	 *                          {@code ALL_MODELS} or {@code PLATFORM}, or null when
	 *                          no limit applied
	 * @param billedSubjectId   the id of the source billed, or null
	 * @param billedSubjectType the type of the source billed, or null
	 * @param costMicros        the call's cost in millionths of a dollar, or null
	 *                          when the model has no known prices
	 */
	public static void doRecordMessage(String messageId, String transactionId, String messageType, String messageData,
			String messageMethod, Integer tokenSize, Integer inputTokens, Integer outputTokens, Integer cacheReadTokens,
			Integer cacheCreationTokens, Integer thinkingTokens, Double reponseTime, ZonedDateTime dateCreated,
			String agentId, String insightId, String sessionId, String roomId, Pair<String, String> userIdAndType,
			String userName, String userEmail, String billedSourceType, String billedSubjectId,
			String billedSubjectType, Long costMicros) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		// convert the time to UTC
		ZonedDateTime dateCreatedUTC = Utility.convertZonedDateTimeToUTC(dateCreated);

		String query = "INSERT INTO MESSAGE (MESSAGE_ID, TRANSACTION_ID, MESSAGE_TYPE, MESSAGE_DATA, MESSAGE_METHOD, MESSAGE_TOKENS,"
				+ " INPUT_TOKENS, OUTPUT_TOKENS, CACHE_READ_TOKENS, CACHE_CREATION_TOKENS, THINKING_TOKENS, RESPONSE_TIME,"
				+ " DATE_CREATED, AGENT_ID, INSIGHT_ID, ROOM_ID, SESSIONID, USER_ID, USER_NAME, USER_EMAIL_ID,"
				+ " USER_TYPE, BILLED_SOURCE_TYPE, BILLED_SUBJECT_ID, BILLED_SUBJECT_TYPE, COST_MICROS) "
				+ "	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				QueryExecutionUtility.executeUpdate(connection, query, ps -> {
					int index = 1;
					ps.setString(index++, messageId);
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, transactionId);
					ps.setString(index++, messageType);
					if (messageData != null) {
						modelInferenceLogsDb.getQueryUtil().handleInsertionOfBlob(connection, ps, messageData, index++);
					} else {
						ps.setNull(index++, java.sql.Types.NULL);
					}
					ps.setString(index++, messageMethod);
					if (tokenSize != null) {
						ps.setInt(index++, tokenSize);
					} else {
						ps.setNull(index++, java.sql.Types.INTEGER);
					}
					if (inputTokens != null) {
						ps.setInt(index++, inputTokens);
					} else {
						ps.setNull(index++, java.sql.Types.INTEGER);
					}
					if (outputTokens != null) {
						ps.setInt(index++, outputTokens);
					} else {
						ps.setNull(index++, java.sql.Types.INTEGER);
					}
					if (cacheReadTokens != null) {
						ps.setInt(index++, cacheReadTokens);
					} else {
						ps.setNull(index++, java.sql.Types.INTEGER);
					}
					if (cacheCreationTokens != null) {
						ps.setInt(index++, cacheCreationTokens);
					} else {
						ps.setNull(index++, java.sql.Types.INTEGER);
					}
					if (thinkingTokens != null) {
						ps.setInt(index++, thinkingTokens);
					} else {
						ps.setNull(index++, java.sql.Types.INTEGER);
					}
					if (reponseTime != null) {
						ps.setDouble(index++, reponseTime);
					} else {
						ps.setNull(index++, java.sql.Types.DOUBLE);
					}
					ps.setTimestamp(index++, java.sql.Timestamp.valueOf(dateCreatedUTC.toLocalDateTime()));
					ps.setString(index++, agentId);
					ps.setString(index++, insightId);
					ps.setString(index++, roomId);
					ps.setString(index++, SessionIds.hash(sessionId));
					ps.setString(index++, userIdAndType.getValue0());
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, userName);
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, userEmail);
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, userIdAndType.getValue1());
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, billedSourceType);
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, billedSubjectId);
					modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, billedSubjectType);
					if (costMicros != null) {
						ps.setLong(index++, costMicros);
					} else {
						ps.setNull(index++, java.sql.Types.BIGINT);
					}
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to record message '{}' for roomId '{}'.", messageId, roomId, e);
		}
	}

	/**
	 * Marks a room inactive for a specific user.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @return {@code true} when the update succeeds
	 */
	public static boolean doSetRoomToInactive(Pair<String, String> userIdAndType, String roomId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(
						"UPDATE ROOM SET IS_ACTIVE=? WHERE ROOM_ID=? AND " + ownerCondition(userIdAndType))) {
					if (ps == null) {
						throw new IllegalArgumentException("Error generating prepared statement to set room inactive");
					}
					try {
						int parameterIndex = 1;
						ps.setBoolean(parameterIndex++, false);
						ps.setString(parameterIndex++, roomId);
						bindOwner(ps, parameterIndex, userIdAndType);
						ps.executeUpdate();
					} catch (Exception e) {
						classLogger.error("Failed to set room inactive for userId '{}' and roomId '{}'.",
								userIdAndType.getValue0(), roomId, e);
						throw e;
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Room deactivation flow failed for userId '{}' and roomId '{}'.",
					userIdAndType.getValue0(), roomId, e);
			return false;
		}
		return true;
	}

	/**
	 * Checks whether a room is inactive for a specific user: its row is marked
	 * inactive, as a guardrail, its user removing it or an admin closing it leaves
	 * it. A room with no row yet, such as a subagent's before its first message, is
	 * not inactive, and neither is a blank id.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @return {@code true} if the room is inactive
	 */
	public static boolean isRoomInActive(Pair<String, String> userIdAndType, String roomId) {
		if (userIdAndType == null || ValueUtils.isBlank(userIdAndType.getValue0()) || ValueUtils.isBlank(roomId)) {
			return false;
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__IS_ACTIVE"));
		qs.addExplicitFilter(LoginFilters.belongsToLogin("ROOM__USER_ID", "ROOM__USER_TYPE", userIdAndType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_ID", "==", roomId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ROOM__IS_ACTIVE", "==", false, PixelDataType.BOOLEAN));
		qs.setLimit(1);
		try {
			return !QueryExecutionUtility.queryList(modelInferenceLogsDb, qs, rs -> Boolean.TRUE).isEmpty();
		} catch (Exception e) {
			classLogger.error("Failed to check inactive state for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
			return false;
		}
	}

	/**
	 * Updates the pinned state for a room.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param pinned        new pinned state
	 * @return {@code true} when the update succeeds
	 */
	public static boolean doSetRoomToPinned(Pair<String, String> userIdAndType, String roomId, boolean pinned) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(
						"UPDATE ROOM SET PINNED=? WHERE ROOM_ID=? AND " + ownerCondition(userIdAndType))) {
					if (ps == null) {
						throw new IllegalArgumentException("Error generating prepared statement to set room pinned");
					}
					try {
						int parameterIndex = 1;
						ps.setBoolean(parameterIndex++, pinned);
						ps.setString(parameterIndex++, roomId);
						bindOwner(ps, parameterIndex, userIdAndType);
						ps.executeUpdate();
					} catch (Exception e) {
						classLogger.error("Failed to update pinned state for roomId '{}' and userId '{}'.", roomId,
								userIdAndType.getValue0(), e);
						throw e;
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Room pin update flow failed for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
			return false;
		}
		return true;
	}

	/**
	 * Searches messages for a user and project by keyword. Handles message_data as
	 * a binary field (bytea/blob/varbinary). Converts/casts as necessary for each
	 * DB so text search via LIKE is possible. Results are deduplicated to one row
	 * per room in SQL before limit/offset are applied, so pagination operates on
	 * rooms rather than raw message rows.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param projectId     the project to search within, or null/blank to search
	 *                      all projects for the user
	 * @param keyword       the text keyword to find in message bodies
	 * @return a list of matching rooms, one row per room (room_id, room_name, and
	 *         the room's date_created)
	 */
	public static List<Map<String, Object>> searchMessages(Pair<String, String> userIdAndType, String projectId,
			String keyword) {
		return searchMessages(userIdAndType, projectId, keyword, -1, 0, false, false);
	}

	/**
	 * Searches a user's messages by keyword, as
	 * {@link #searchMessages(Pair, String, String)} does, with paging and a choice
	 * of which rooms are searched. Only active rooms are searched, and the rooms
	 * come back newest first, one row per room.
	 *
	 * @param userIdAndType       the user's id and login type; a null type matches
	 *                            the id under any type
	 * @param projectId           the project to search within, or null or blank to
	 *                            search all of the user's projects
	 * @param keyword             the text to find in message bodies
	 * @param limit               the most rooms to return; zero or less returns
	 *                            every match
	 * @param offset              the number of rooms to skip; zero or less skips
	 *                            none
	 * @param includeUnnamedRooms whether rooms without a name are searched
	 * @param includeChildRooms   whether subagent rooms are searched
	 * @return one row per matching room, with its room_id, room_name and
	 *         date_created
	 */
	public static List<Map<String, Object>> searchMessages(Pair<String, String> userIdAndType, String projectId,
			String keyword, long limit, long offset, boolean includeUnnamedRooms, boolean includeChildRooms) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();

		// Room-only subquery selecting just the room IDs in scope for this user/
		// project. Used below as an indexed MESSAGE.ROOM_ID IN (...) filter so the
		// (unindexable) blob-to-text LIKE match only has to run against messages in
		// those rooms, instead of Postgres scanning every message row in the system
		// before the ROOM-side filters ever get applied.
		SelectQueryStruct roomScopeQs = new SelectQueryStruct();
		roomScopeQs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID"));
		addRoomScopeFilters(roomScopeQs, userIdAndType, projectId, includeUnnamedRooms, includeChildRooms);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID", "room_id"));
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_NAME", "room_name"));
		qs.addSelector(new QueryColumnSelector("ROOM__DATE_CREATED", "date_created"));

		// Use the search-specific conversion so malformed searchable content cannot
		// abort an otherwise unrelated room/project search.
		QueryFunctionSelector messageTextSelector = modelInferenceLogsDb.getQueryUtil()
				.getSearchableBlobToStringFunctionSelector(new QueryColumnSelector("MESSAGE__MESSAGE_DATA"),
						"message_text");

		// JOIN, filters, deduplication, and ordering
		qs.addRelation("MESSAGE__ROOM_ID", "ROOM__ROOM_ID", "inner.join");
		addRoomScopeFilters(qs, userIdAndType, projectId, includeUnnamedRooms, includeChildRooms);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("MESSAGE__ROOM_ID", "==", roomScopeQs));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(messageTextSelector, "?like", keyword,
				PixelDataType.CONST_STRING));

		qs.setDistinct(true);
		qs.addOrderBy(new QueryColumnOrderBySelector("date_created", "DESC"));
		qs.addOrderBy(new QueryColumnOrderBySelector("room_id", "DESC"));
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Narrows a room query to the active rooms of one user: the rooms the login
	 * owns, in the given project when there is one, with unnamed rooms and subagent
	 * rooms left out unless they are asked for.
	 *
	 * @param qs                  the query to add the filters to
	 * @param userIdAndType       the user's id and login type; a null type matches
	 *                            the id under any type
	 * @param projectId           the project the rooms belong to, or null or blank
	 *                            for every project
	 * @param includeUnnamedRooms whether rooms without a name stay in
	 * @param includeChildRooms   whether subagent rooms stay in
	 */
	private static void addRoomScopeFilters(SelectQueryStruct qs, Pair<String, String> userIdAndType, String projectId,
			boolean includeUnnamedRooms, boolean includeChildRooms) {
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ROOM__IS_ACTIVE", "==", true, PixelDataType.BOOLEAN));
		if (!ValueUtils.isBlank(projectId)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__PROJECT_ID", "==", projectId));
		}
		qs.addExplicitFilter(LoginFilters.belongsToLogin("ROOM__USER_ID", "ROOM__USER_TYPE", userIdAndType));
		if (!includeUnnamedRooms) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_NAME", "!=", null));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_NAME", "!=", ""));
		}
		if (!includeChildRooms) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__PARENT_ROOM_ID", "==", null));
		}
	}

	/**
	 * Updates a room's display name for a specific user.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param roomName      new room name
	 * @return {@code true} when the update succeeds
	 */
	public static boolean doSetNameForRoom(Pair<String, String> userIdAndType, String roomId, String roomName) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(
						"UPDATE ROOM SET ROOM_NAME=? WHERE ROOM_ID=? AND " + ownerCondition(userIdAndType))) {
					if (ps == null) {
						throw new IllegalArgumentException("Error generating prepared statement to set room name");
					}
					try {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, roomName);
						ps.setString(parameterIndex++, roomId);
						bindOwner(ps, parameterIndex, userIdAndType);
						ps.executeUpdate();
					} catch (Exception e) {
						classLogger.error("Failed to update room name for roomId '{}' and userId '{}'.", roomId,
								userIdAndType.getValue0(), e);
						throw e;
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Room rename flow failed for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
			return false;
		}
		return true;
	}

	/**
	 * Returns the current display name for a user's room.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @return current room name, or {@code null} when the room does not exist or
	 *         has no name set
	 */
	public static String doGetRoomName(Pair<String, String> userIdAndType, String roomId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT ROOM_NAME FROM ROOM WHERE ROOM_ID = ? AND " + ownerCondition(userIdAndType);
		try {
			return QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, ps -> {
				ps.setString(1, roomId);
				bindOwner(ps, 2, userIdAndType);
			}, rs -> rs.getString(1));
		} catch (Exception e) {
			classLogger.error("Failed to get room name for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
		return null;
	}

	/**
	 * Updates a room's display name only when the current name is still unset or
	 * still equal to the auto-derived default (the truncated initial request set at
	 * room creation). A custom name set by the user is never overwritten.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param roomName      new room name
	 * @param defaultName   auto-derived name that is allowed to be replaced
	 * @return {@code true} when a row was updated
	 */
	public static boolean doSetNameForRoomIfDefault(Pair<String, String> userIdAndType, String roomId, String roomName,
			String defaultName) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "UPDATE ROOM SET ROOM_NAME=? WHERE ROOM_ID=? AND (ROOM_NAME IS NULL OR ROOM_NAME='' OR ROOM_NAME=?)"
				+ " AND " + ownerCondition(userIdAndType);
		try {
			return QueryExecutionUtility.executeUpdate(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				ps.setString(index++, roomName);
				ps.setString(index++, roomId);
				ps.setString(index++, defaultName);
				bindOwner(ps, index, userIdAndType);
			}) > 0;
		} catch (Exception e) {
			classLogger.error("Failed to conditionally update room name for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
			return false;
		}
	}

	/**
	 * Returns ask-message history for a room/user sorted by creation date.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param dateSort      sort direction ({@code ASC} or {@code DESC})
	 * @return message history rows
	 */
	public static List<Map<String, Object>> doRetrieveConversation(Pair<String, String> userIdAndType, String roomId,
			String dateSort) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = retrieveMessageQS(userIdAndType, roomId, dateSort);
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Returns paginated ask-message history for a room/user.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param dateSort      sort direction ({@code ASC} or {@code DESC})
	 * @param limit         max rows to return
	 * @param offset        rows to skip
	 * @return message history rows
	 */
	public static List<Map<String, Object>> doRetrieveConversation(Pair<String, String> userIdAndType, String roomId,
			String dateSort, Integer limit, Integer offset) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = retrieveMessageQS(userIdAndType, roomId, dateSort);
		qs.setLimit(limit);
		qs.setOffSet(offset);
		List<Map<String, Object>> response = QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
		if (dateSort.equals("DESC")) {
			Collections.reverse(response);
		}
		return response;
	}

	/**
	 * Builds the base query for retrieving ask-message history.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param dateSort      sort direction ({@code ASC} or {@code DESC})
	 * @return configured query struct
	 */
	private static SelectQueryStruct retrieveMessageQS(Pair<String, String> userIdAndType, String roomId,
			String dateSort) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("MESSAGE__DATE_CREATED"));
		qs.addSelector(new QueryColumnSelector("MESSAGE__MESSAGE_TYPE"));
		qs.addSelector(new QueryColumnSelector("MESSAGE__MESSAGE_DATA"));
		qs.addSelector(new QueryColumnSelector("MESSAGE__MESSAGE_ID"));
		qs.addSelector(new QueryColumnSelector("FEEDBACK__RATING"));
		qs.addSelector(new QueryColumnSelector("FEEDBACK__FEEDBACK_TEXT"));

		qs.addRelation("MESSAGE__MESSAGE_ID", "FEEDBACK__MESSAGE_ID", "left.join");
		qs.addRelation("MESSAGE__MESSAGE_TYPE", "FEEDBACK__MESSAGE_TYPE", "left.join");

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__ROOM_ID", "==", roomId));
		qs.addExplicitFilter(LoginFilters.belongsToLogin("MESSAGE__USER_ID", "MESSAGE__USER_TYPE", userIdAndType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__MESSAGE_METHOD", "==", "ask"));
		qs.addOrderBy(new QueryColumnOrderBySelector("MESSAGE__DATE_CREATED", dateSort));
		return qs;
	}

	/**
	 * Returns nearest-neighbor message history for a room/user.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @param dateSort      sort direction ({@code ASC} or {@code DESC})
	 * @return nearest-neighbor message rows
	 */
	public static List<Map<String, Object>> doRetrieveNearestNeighbor(Pair<String, String> userIdAndType, String roomId,
			String dateSort) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("MESSAGE__DATE_CREATED"));
		qs.addSelector(new QueryColumnSelector("MESSAGE__MESSAGE_TYPE"));
		qs.addSelector(new QueryColumnSelector("MESSAGE__MESSAGE_DATA"));
		qs.addSelector(new QueryColumnSelector("MESSAGE__MESSAGE_ID"));
		qs.addSelector(new QueryColumnSelector("FEEDBACK__RATING"));
		qs.addSelector(new QueryColumnSelector("FEEDBACK__FEEDBACK_TEXT"));

		qs.addRelation("MESSAGE__MESSAGE_ID", "FEEDBACK__MESSAGE_ID", "left.join");
		qs.addRelation("MESSAGE__MESSAGE_TYPE", "FEEDBACK__MESSAGE_TYPE", "left.join");

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__ROOM_ID", "==", roomId));
		qs.addExplicitFilter(LoginFilters.belongsToLogin("MESSAGE__USER_ID", "MESSAGE__USER_TYPE", userIdAndType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__MESSAGE_METHOD", "==", "nearestNeighbor"));
		qs.addOrderBy(new QueryColumnOrderBySelector("MESSAGE__DATE_CREATED", dateSort));
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Verifies that a room belongs to a user and returns room/project identifiers.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @return verification rows (empty when invalid)
	 */
	public static List<Map<String, Object>> doVerifyConversation(Pair<String, String> userIdAndType, String roomId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID"));
		qs.addSelector(new QueryColumnSelector("ROOM__PROJECT_ID"));

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_ID", "==", roomId));
		qs.addExplicitFilter(LoginFilters.belongsToLogin("ROOM__USER_ID", "ROOM__USER_TYPE", userIdAndType));
		qs.setDistinct(true);
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Retrieves conversation rooms for a user with optional filtering, sorting, and
	 * paging.
	 * <p>
	 * Only active rooms are returned, and each room must have at least one stored
	 * message row with non-null message content.
	 * </p>
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param projectId     optional project identifier to further scope rooms; when
	 *                      {@code null}, rooms across all projects are eligible
	 * @param limit         maximum number of rooms to return; values {@code <= 0}
	 *                      disable limiting
	 * @param offset        number of rows to skip before collecting results; values
	 *                      {@code <= 0} disable offset paging
	 * @param sortDir       sort direction for {@code DATE_CREATED}; accepted values
	 *                      are {@code ASC} and {@code DESC} (any other value is
	 *                      treated as {@code DESC})
	 * @param search        optional room-name contains filter (case-insensitive
	 *                      {@code LIKE}); {@code null}/blank disables search
	 *                      filtering
	 * @param pinned        optional pinned-state filter; {@code true} returns only
	 *                      pinned rooms, {@code false} returns unpinned rooms
	 *                      (including {@code null} pinned values), and {@code null}
	 *                      disables pinned filtering
	 * @return a list of room records, where each map contains the selected room
	 *         fields for that row:
	 *         <ul>
	 *         <li>{@code ROOM_ID} (or aliased header for room id)</li>
	 *         <li>{@code ROOM_NAME} (or aliased header for room name)</li>
	 *         <li>{@code DATE_CREATED} (or aliased header for room create
	 *         timestamp)</li>
	 *         <li>{@code PINNED} (or aliased header for pinned state)</li>
	 *         <li>{@code WORKSPACE_ID} (or aliased header for workspace link)</li>
	 *         </ul>
	 */
	public static List<Map<String, Object>> getUserConversations(Pair<String, String> userIdAndType, String projectId,
			long limit, long offset, String sortDir, String search, Boolean pinned) {
		return getUserConversations(userIdAndType, projectId, limit, offset, sortDir, search, pinned, null, false,
				false);
	}

	/**
	 * Retrieves a user's conversation rooms with optional filtering, sorting and
	 * paging, including a search on each room's options. Only active rooms that
	 * hold a message are returned, and unnamed rooms and subagent rooms are left
	 * out.
	 *
	 * @param userIdAndType     the user's id and login type; a null type matches
	 *                          the id under any type
	 * @param projectId         the project the rooms belong to, or null for every
	 *                          project
	 * @param limit             the most rooms to return; zero or less returns every
	 *                          room
	 * @param offset            the number of rooms to skip; zero or less skips none
	 * @param sortDir           the direction to sort the creation date in, ASC or
	 *                          DESC; null sorts DESC
	 * @param search            text to find in the room name; null or blank lists
	 *                          rooms whatever their name
	 * @param pinned            true for pinned rooms only, false for rooms that are
	 *                          not pinned, null for both
	 * @param roomOptionsSearch text to find in the room's stored options; null or
	 *                          blank lists rooms whatever their options
	 * @return one row per room, with its ROOM_ID, ROOM_NAME, DATE_CREATED, PINNED
	 *         and WORKSPACE_ID
	 */
	public static List<Map<String, Object>> getUserConversations(Pair<String, String> userIdAndType, String projectId,
			long limit, long offset, String sortDir, String search, Boolean pinned, String roomOptionsSearch) {
		return getUserConversations(userIdAndType, projectId, limit, offset, sortDir, search, pinned, roomOptionsSearch,
				false, false);
	}

	/**
	 * Retrieves a user's conversation rooms with optional filtering, sorting and
	 * paging, including a search on each room's options and a choice of whether
	 * unnamed rooms and subagent rooms are listed. Only active rooms that hold a
	 * message are returned.
	 *
	 * @param userIdAndType       the user's id and login type; a null type matches
	 *                            the id under any type
	 * @param projectId           the project the rooms belong to, or null for every
	 *                            project
	 * @param limit               the most rooms to return; zero or less returns
	 *                            every room
	 * @param offset              the number of rooms to skip; zero or less skips
	 *                            none
	 * @param sortDir             the direction to sort the creation date in, ASC or
	 *                            DESC; null sorts DESC
	 * @param search              text to find in the room name; null or blank lists
	 *                            rooms whatever their name
	 * @param pinned              true for pinned rooms only, false for rooms that
	 *                            are not pinned, null for both
	 * @param roomOptionsSearch   text to find in the room's stored options; null or
	 *                            blank lists rooms whatever their options
	 * @param includeUnnamedRooms whether rooms without a name are listed
	 * @param includeChildRooms   whether subagent rooms are listed
	 * @return one row per room, with its ROOM_ID, ROOM_NAME, DATE_CREATED, PINNED
	 *         and WORKSPACE_ID
	 */
	public static List<Map<String, Object>> getUserConversations(Pair<String, String> userIdAndType, String projectId,
			long limit, long offset, String sortDir, String search, Boolean pinned, String roomOptionsSearch,
			boolean includeUnnamedRooms, boolean includeChildRooms) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID"));
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_NAME"));
		qs.addSelector(new QueryColumnSelector("ROOM__DATE_CREATED"));
		qs.addSelector(new QueryColumnSelector("ROOM__PINNED"));
		qs.addSelector(new QueryColumnSelector("ROOM__WORKSPACE_ID"));

		// Only rooms that are active, fit the restraints and have a saved message or an
		// external agent's run
		OrQueryFilter withConversation = new OrQueryFilter();
		withConversation.addFilter(SimpleQueryFilter.makeColToSubQuery("ROOM__ROOM_ID", "==",
				userRoomsQuery(userIdAndType, projectId, includeUnnamedRooms, includeChildRooms, "MESSAGE",
						SimpleQueryFilter.makeColToValFilter("MESSAGE__MESSAGE_DATA", "!=", null))));
		withConversation.addFilter(SimpleQueryFilter.makeColToSubQuery("ROOM__ROOM_ID", "==",
				userRoomsQuery(userIdAndType, projectId, includeUnnamedRooms, includeChildRooms, "AGENT_RUN",
						externalAgentRun())));
		qs.addExplicitFilter(withConversation);

		// SEARCH
		if (!ValueUtils.isBlank(search)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_NAME", "?like", "%" + search + "%",
					PixelDataType.CONST_STRING));
		}

		// ROOM OPTIONS SEARCH - free-text substring match on the OPTIONS text column.
		// Portable across H2 and PostgreSQL since OPTIONS is stored as plain text.
		if (!ValueUtils.isBlank(roomOptionsSearch)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__OPTIONS", "?like",
					"%" + roomOptionsSearch.trim() + "%", PixelDataType.CONST_STRING));
		}

		// PINNED filter
		// when pinned == true -> only rooms with PINNED == true
		// when pinned == false -> rooms with PINNED == false OR PINNED IS NULL (treat
		// unset as not pinned)
		if (pinned != null) {
			if (pinned.booleanValue()) {
				qs.addExplicitFilter(
						SimpleQueryFilter.makeColToValFilter("ROOM__PINNED", "==", true, PixelDataType.BOOLEAN));
			} else {
				qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__PINNED", "==",
						Arrays.asList(false, null), PixelDataType.BOOLEAN));
			}
		}

		// LIMIT/OFFSET
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		// SORTING
		sortDir = (sortDir != null) ? sortDir.trim().toUpperCase() : "DESC";
		qs.addOrderBy(new QueryColumnOrderBySelector("ROOM__DATE_CREATED", sortDir));
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Lists a user's playground rooms in one page, ordered by group, then pinned
	 * rooms first, then the sort column, then room id so pages never overlap. Each
	 * row adds {@code DATE_UPDATED} (last activity, falling back to creation),
	 * {@code WORKSPACE_NAME} (the agent). With a search, it adds
	 * {@code NAME_MATCH}; when messages are searched too, rooms whose name matches
	 * come first within their group.
	 *
	 * <p>
	 * The page is chosen in an inner query that touches only {@code ROOM}, plus
	 * {@code WORKSPACE} when grouping by agent and, when searching messages, a
	 * match on the room's own conversation (only for rooms whose name did not
	 * already match). The agent name is then read for the page's rows alone, and
	 * the page is re-sorted by the keys the inner query exposed.
	 */
	public static List<Map<String, Object>> getPlaygroundRooms(Pair<String, String> userIdAndType, String projectId,
			long limit, long offset, PlaygroundRoomSort sortBy, String sortDir, PlaygroundRoomGroup groupBy,
			PlaygroundRoomFilter filter) {
		Collection<String> roomIds = filter.roomIds();
		if (roomIds != null && roomIds.size() > MAX_PLAYGROUND_ROOM_IDS) {
			throw new IllegalArgumentException("At most " + MAX_PLAYGROUND_ROOM_IDS + " room ids can be requested");
		}
		if (roomIds != null && roomIds.isEmpty()) {
			return new ArrayList<>();
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb,
				playgroundRoomsQuery(modelInferenceLogsDb.getQueryUtil(), userIdAndType, projectId, limit, offset,
						sortBy, sortDir, groupBy, filter),
				0);
	}

	/**
	 * Builds the {@link #getPlaygroundRooms} query for a database dialect. The
	 * caller has already checked {@code roomIds}.
	 */
	static QueryExecutionUtility.ParameterizedQuery playgroundRoomsQuery(AbstractSqlQueryUtil queryUtil,
			Pair<String, String> userIdAndType, String projectId, long limit, long offset, PlaygroundRoomSort sortBy,
			String sortDir, PlaygroundRoomGroup groupBy, PlaygroundRoomFilter filter) {
		String search = filter.hasSearch() ? "%" + filter.search().trim().toLowerCase() + "%" : null;
		boolean searchMessages = search != null && filter.searchMessages();
		String direction = "ASC".equalsIgnoreCase(sortDir) ? "ASC" : "DESC";

		// order keys over r (ROOM) and w (WORKSPACE); each is exposed as SKn so the
		// outer query can re-sort the page without repeating the expressions
		List<String> keys = new ArrayList<>();
		List<String> directions = new ArrayList<>();
		List<Object> keyParams = new ArrayList<>();
		if (groupBy == PlaygroundRoomGroup.AGENT) {
			keys.add("CASE WHEN r.WORKSPACE_ID IS NULL THEN 1 ELSE 0 END");
			directions.add("ASC");
			keys.add("LOWER(w.NAME)");
			directions.add("ASC");
			keys.add("r.WORKSPACE_ID");
			directions.add("ASC");
		}
		if (searchMessages) {
			// a name match is what the user most likely meant
			keys.add("CASE WHEN LOWER(r.ROOM_NAME) LIKE ? THEN 0 ELSE 1 END");
			directions.add("ASC");
			keyParams.add(search);
		}
		keys.add("CASE WHEN r.PINNED = TRUE THEN 0 ELSE 1 END");
		directions.add("ASC");
		keys.add(switch (sortBy) {
		case DATE_UPDATED -> "COALESCE(r.UPDATED_AT, r.DATE_CREATED)";
		case NAME -> "LOWER(r.ROOM_NAME)";
		default -> "r.DATE_CREATED";
		});
		directions.add(direction);
		keys.add("r.ROOM_ID");
		directions.add("ASC");

		StringBuilder inner = new StringBuilder(
				"SELECT r.ROOM_ID, r.ROOM_NAME, r.DATE_CREATED, COALESCE(r.UPDATED_AT, r.DATE_CREATED) AS DATE_UPDATED, r.PINNED, r.WORKSPACE_ID");
		for (int i = 0; i < keys.size(); i++) {
			inner.append(", ").append(keys.get(i)).append(" AS SK").append(i);
		}
		inner.append(" FROM ROOM r");
		if (groupBy == PlaygroundRoomGroup.AGENT) {
			inner.append(" LEFT JOIN WORKSPACE w ON w.WORKSPACE_ID = r.WORKSPACE_ID");
		}

		List<Object> whereParams = new ArrayList<>();
		inner.append(" WHERE ").append(ownerCondition("r.", userIdAndType)).append(" AND r.IS_ACTIVE = TRUE");
		whereParams.addAll(ownerValues(userIdAndType));
		// matches getUserConversations: only rooms with at least one saved message, or
		// one an external agent ran in, whose model calls are not made here
		inner.append(
				" AND (EXISTS (SELECT 1 FROM MESSAGE m WHERE m.ROOM_ID = r.ROOM_ID AND m.MESSAGE_DATA IS NOT NULL)");
		inner.append(" OR EXISTS (SELECT 1 FROM AGENT_RUN ar WHERE ar.ROOM_ID = r.ROOM_ID AND ar.HARNESS_TYPE = ?))");
		whereParams.add(A2AAgentHarness.NAME);
		if (projectId != null) {
			inner.append(" AND r.PROJECT_ID = ?");
			whereParams.add(projectId);
		}
		if (!filter.includeUnnamedRooms()) {
			inner.append(" AND r.ROOM_NAME IS NOT NULL AND r.ROOM_NAME <> ''");
		}
		if (!filter.includeChildRooms()) {
			inner.append(" AND r.PARENT_ROOM_ID IS NULL");
		}
		if (filter.workspaceId() != null) {
			inner.append(" AND r.WORKSPACE_ID = ?");
			whereParams.add(filter.workspaceId());
		}
		if (searchMessages) {
			// Match what the user sees: the room's conversation (ROOM.MESSAGES), not the
			// MESSAGE log, whose rows hold each raw model call with its history, system
			// prompt and tool definitions. A room saved before conversations were kept
			// on the room falls back to its log. The name is checked first, so the
			// conversation is read only when the name did not match, and only for this
			// user's rooms.
			inner.append(" AND (LOWER(r.ROOM_NAME) LIKE ?")
					.append(" OR (r.MESSAGES IS NOT NULL AND LOWER(r.MESSAGES) LIKE ?)")
					.append(" OR (r.MESSAGES IS NULL AND EXISTS (SELECT 1 FROM MESSAGE sm WHERE sm.ROOM_ID = r.ROOM_ID")
					.append(" AND sm.MESSAGE_DATA IS NOT NULL AND LOWER(").append(searchableMessageText(queryUtil))
					.append(") LIKE ?)))");
			whereParams.add(search);
			whereParams.add(search);
			whereParams.add(search);
		} else if (search != null) {
			inner.append(" AND LOWER(r.ROOM_NAME) LIKE ?");
			whereParams.add(search);
		}
		Boolean pinned = filter.pinned();
		if (pinned != null) {
			inner.append(
					pinned.booleanValue() ? " AND r.PINNED = TRUE" : " AND (r.PINNED = FALSE OR r.PINNED IS NULL)");
		}
		Collection<String> roomIds = filter.roomIds();
		if (roomIds != null) {
			inner.append(" AND r.ROOM_ID IN (").append(String.join(", ", Collections.nCopies(roomIds.size(), "?")))
					.append(")");
			whereParams.addAll(roomIds);
		}
		inner.append(" ORDER BY ");
		for (int i = 0; i < keys.size(); i++) {
			inner.append(i == 0 ? "" : ", ").append("SK").append(i).append(" ").append(directions.get(i));
		}
		inner = queryUtil.addLimitOffsetToQuery(inner, limit, offset);

		StringBuilder sql = new StringBuilder("SELECT p.ROOM_ID AS \"ROOM_ID\", p.ROOM_NAME AS \"ROOM_NAME\", ")
				.append("p.DATE_CREATED AS \"DATE_CREATED\", p.DATE_UPDATED AS \"DATE_UPDATED\", ")
				.append("p.PINNED AS \"PINNED\", p.WORKSPACE_ID AS \"WORKSPACE_ID\", pw.NAME AS \"WORKSPACE_NAME\"");
		if (search != null) {
			sql.append(", CASE WHEN LOWER(p.ROOM_NAME) LIKE ? THEN TRUE ELSE FALSE END AS \"NAME_MATCH\"");
		}
		sql.append(" FROM (").append(inner).append(") p")
				.append(" LEFT JOIN WORKSPACE pw ON pw.WORKSPACE_ID = p.WORKSPACE_ID ORDER BY ");
		for (int i = 0; i < keys.size(); i++) {
			sql.append(i == 0 ? "" : ", ").append("p.SK").append(i).append(" ").append(directions.get(i));
		}

		// bind in text order: outer name match, inner order keys, inner filters
		List<Object> params = new ArrayList<>();
		if (search != null) {
			params.add(search);
		}
		params.addAll(keyParams);
		params.addAll(whereParams);

		return new QueryExecutionUtility.ParameterizedQuery(sql.toString(), params, 0);
	}

	/**
	 * The dialect's text for {@code sm.MESSAGE_DATA}, readable even for rows with
	 * invalid bytes, as {@link #searchMessages} searches it.
	 */
	private static String searchableMessageText(AbstractSqlQueryUtil queryUtil) {
		if (queryUtil.getDbType() == RdbmsTypeEnum.H2_DB) {
			// H2 2.x refuses CAST(BLOB AS TEXT); UTF8TOSTRING decodes the bytes
			return "UTF8TOSTRING(sm.MESSAGE_DATA)";
		}
		QueryFunctionSelector text = queryUtil
				.getSearchableBlobToStringFunctionSelector(new QueryOpaqueSelector("sm.MESSAGE_DATA"), "message_text");
		return queryUtil.buildFunctionSyntax(text, new SqlInterpreter());
	}

	/**
	 * Removes feedback for a message.
	 *
	 * @param messageId message identifier
	 */
	public static void removeFeedback(String messageId) {
		if (!feedbackExists(messageId)) {
			throw new SemossPixelException("No feedback found for the given messageId to remove.");
		}
		deleteFeedbackEntry(messageId);
	}

	/**
	 * Retrieves the stored room context for a user/room pair.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomId        room identifier
	 * @return room context rows
	 */
	public static List<Map<String, Object>> getRoomContext(Pair<String, String> userIdAndType, String roomId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "ROOM_CONTEXT"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(ROOM_TABLE_NAME + "ROOM_ID", "==", roomId));
		qs.addExplicitFilter(
				LoginFilters.belongsToLogin(ROOM_TABLE_NAME + "USER_ID", ROOM_TABLE_NAME + "USER_TYPE", userIdAndType));

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Retrieves the stored room options for a user/room pair.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return room options rows
	 */
	public static List<Map<String, Object>> getRoomOptions(String roomId, Pair<String, String> userIdAndType) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__OPTIONS"));
		// Also return the persisted room name so callers (e.g. the playground
		// room breadcrumb) can display it on load without a separate query.
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_NAME"));

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_ID", "==", roomId));
		qs.addExplicitFilter(LoginFilters.belongsToLogin("ROOM__USER_ID", "ROOM__USER_TYPE", userIdAndType));

		Set<String> mapKeys = new HashSet<>();
		mapKeys.add("OPTIONS");

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs, mapKeys);
	}

	/**
	 * Updates room options for a user/room pair.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param options       options map (nullable)
	 */
	public static void setRoomOptions(String roomId, Pair<String, String> userIdAndType, Map<String, Object> options) {
		try {
			updateRoomOptions(roomId, userIdAndType, options);
		} catch (Exception e) {
			classLogger.error("Failed to update room options for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
	}

	/**
	 * Same write as {@link #setRoomOptions}, but throws and returns the updated row
	 * count.
	 */
	public static int updateRoomOptions(String roomId, Pair<String, String> userIdAndType, Map<String, Object> options)
			throws Exception {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "UPDATE ROOM SET OPTIONS = ? WHERE ROOM_ID = ? AND " + ownerCondition(userIdAndType);
		return QueryExecutionUtility.executeUpdate(modelInferenceLogsDb, query, ps -> {
			int index = 1;
			modelInferenceLogsDb.getQueryUtil().setNullableJson(ps, index++, options, GSON);
			ps.setString(index++, roomId);
			bindOwner(ps, index, userIdAndType);
		});
	}

	/**
	 * Updates the workspace association for a room.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param workspaceId   workspace identifier (nullable)
	 */
	public static void setRoomWorkspaceId(String roomId, Pair<String, String> userIdAndType, String workspaceId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "UPDATE ROOM SET WORKSPACE_ID = ? WHERE ROOM_ID = ? AND " + ownerCondition(userIdAndType);

		try {
			QueryExecutionUtility.executeUpdate(modelInferenceLogsDb, query, ps -> {
				int index = 1;
				modelInferenceLogsDb.getQueryUtil().setNullableString(ps, index++, workspaceId);
				ps.setString(index++, roomId);
				bindOwner(ps, index, userIdAndType);
			});
		} catch (Exception e) {
			classLogger.error("Failed to set workspaceId for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
	}

	/**
	 * Updates room context for a user/room pair.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param context       room context payload
	 */
	public static void setRoomContext(String roomId, Pair<String, String> userIdAndType, String context) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(
						"UPDATE ROOM SET ROOM_CONTEXT=? WHERE ROOM_ID=? AND " + ownerCondition(userIdAndType))) {
					if (ps == null) {
						throw new IllegalArgumentException("Error generating prepared statement to set room context");
					}
					try {
						int parameterIndex = 1;
						modelInferenceLogsDb.getQueryUtil().setNullableLargeText(ps, parameterIndex++, context);
						ps.setString(parameterIndex++, roomId);
						bindOwner(ps, parameterIndex, userIdAndType);
						ps.executeUpdate();
					} catch (Exception e) {
						classLogger.error("Failed to update room context for roomId '{}' and userId '{}'.", roomId,
								userIdAndType.getValue0(), e);
						throw e;
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Room context update flow failed for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
	}

	/**
	 * Deletes the feedback row tied to a message id.
	 *
	 * @param messageId message identifier
	 */
	private static void deleteFeedbackEntry(String messageId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String deleteQuery = "DELETE FROM FEEDBACK WHERE MESSAGE_ID = ?";
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(deleteQuery)) {
					int index = 1;
					ps.setString(index++, messageId);
					int affectedRows = ps.executeUpdate();
					if (affectedRows == 0) {
						classLogger.warn(
								"No changes made while attempting to delete feedback for MESSAGE_ID: {}. Please verify the state of the feedback.",
								messageId);
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to delete feedback entry for messageId '{}'.", messageId, e);
			throw new SemossPixelException("Error while deleting feedback: " + e.getMessage());
		}
	}

	/**
	 * Adds up the usage of the {@code MESSAGE} rows a usage limit counter is filled
	 * from, in a window. Tokens are every row's {@code MESSAGE_TOKENS}, prompt and
	 * response; compute time is the RESPONSE rows' {@code RESPONSE_TIME}, so each
	 * call counts once; cost is {@code COST_MICROS}.
	 *
	 * @param metric what to add up
	 * @param filter which rows
	 * @param start  the window's start, inclusive
	 * @param end    the window's end, exclusive
	 * @return the total, 0 when there are no rows
	 * @throws Exception when the logs cannot be read
	 */
	public static long sumModelUsage(Metric metric, ModelUsageLogFilter filter, Instant start, Instant end)
			throws Exception {
		String sum;
		switch (metric) {
		case TOKENS:
			sum = "SUM(MESSAGE_TOKENS)";
			break;
		case COST:
			sum = "SUM(COST_MICROS)";
			break;
		case COMPUTE_TIME:
			sum = "SUM(RESPONSE_TIME)";
			break;
		default:
			throw new IllegalArgumentException("Unknown usage metric " + metric);
		}
		List<Object> values = new ArrayList<>();
		String where = usageWhere(filter, start, end, values);
		if (metric == Metric.COMPUTE_TIME) {
			where += " AND MESSAGE_TYPE = 'RESPONSE'";
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		Number total = QueryExecutionUtility.queryOne(modelInferenceLogsDb,
				"SELECT " + sum + " AS USAGE_TOTAL FROM MESSAGE" + where, ps -> bindUsageValues(ps, values),
				rs -> (Number) rs.getObject(1));
		return total == null ? 0 : (long) Math.ceil(total.doubleValue());
	}

	/**
	 * Adds up, for each model, the token counts of the {@code MESSAGE} rows a usage
	 * limit counter is filled from that were written before calls recorded their
	 * login type and cost, so their cost can be worked out at current prices.
	 *
	 * @param filter which rows
	 * @param start  the window's start, inclusive
	 * @param end    the window's end, exclusive
	 * @return the totals, one for each model
	 * @throws Exception when the logs cannot be read
	 */
	public static List<ModelUsageLogTotals> sumModelUsageBeforeCost(ModelUsageLogFilter filter, Instant start,
			Instant end) throws Exception {
		List<Object> values = new ArrayList<>();
		String where = usageWhere(filter, start, end, values) + " AND " + loggedBeforeCost("");
		String sql = "SELECT AGENT_ID, "
				+ "SUM(CASE WHEN MESSAGE_TYPE = 'INPUT' THEN MESSAGE_TOKENS ELSE 0 END) AS PROMPT_TOKENS, "
				+ "SUM(CASE WHEN MESSAGE_TYPE = 'RESPONSE' THEN MESSAGE_TOKENS ELSE 0 END) AS RESPONSE_TOKENS, "
				+ "SUM(CASE WHEN MESSAGE_TYPE = 'INPUT' THEN CACHE_READ_TOKENS ELSE 0 END) AS CACHE_READ, "
				+ "SUM(CASE WHEN MESSAGE_TYPE = 'INPUT' THEN CACHE_CREATION_TOKENS ELSE 0 END) AS CACHE_WRITE, "
				+ "SUM(CASE WHEN MESSAGE_TYPE = 'RESPONSE' THEN THINKING_TOKENS ELSE 0 END) AS THINKING "
				+ "FROM MESSAGE" + where + " GROUP BY AGENT_ID";
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		return QueryExecutionUtility.queryList(modelInferenceLogsDb, sql, ps -> bindUsageValues(ps, values),
				rs -> new ModelUsageLogTotals(rs.getString("AGENT_ID"), rs.getLong("PROMPT_TOKENS"),
						rs.getLong("CACHE_READ"), rs.getLong("CACHE_WRITE"), rs.getLong("RESPONSE_TOKENS"),
						rs.getLong("THINKING")));
	}

	/**
	 * The condition that a {@code MESSAGE} row was logged before calls recorded
	 * their login type and cost, so its cost is worked out from its model's current
	 * prices. Such a row has no cost, and either no login type yet or the
	 * LOGGED_BEFORE_COST mark it got when startup gave it one.
	 *
	 * @param alias the MESSAGE table's alias with its dot, such as {@code m.}, or
	 *              empty for none
	 * @return the condition
	 */
	public static String loggedBeforeCost(String alias) {
		return alias + "COST_MICROS IS NULL AND (" + alias + "USER_TYPE IS NULL OR " + alias
				+ "LOGGED_BEFORE_COST = TRUE)";
	}

	/**
	 * Builds the WHERE clause that picks the {@code MESSAGE} rows a usage limit
	 * counter counts in a window, from the counter's filter.
	 *
	 * @return the WHERE clause for a usage limit counter's rows, with its values
	 *         added to {@code values} in order
	 */
	private static String usageWhere(ModelUsageLogFilter filter, Instant start, Instant end, List<Object> values) {
		StringBuilder where = new StringBuilder(" WHERE DATE_CREATED >= ? AND DATE_CREATED < ?");
		values.add(Timestamp.valueOf(LocalDateTime.ofInstant(start, ZoneOffset.UTC)));
		values.add(Timestamp.valueOf(LocalDateTime.ofInstant(end, ZoneOffset.UTC)));
		if (filter.engineId() != null) {
			where.append(" AND AGENT_ID = ?");
			values.add(filter.engineId());
		}
		if (filter.userId() != null) {
			where.append(" AND USER_ID = ?");
			values.add(filter.userId());
			if (filter.userType() != null) {
				where.append(" AND USER_TYPE = ?");
				values.add(filter.userType());
			}
		}
		if (filter.billedSourceType() != null) {
			where.append(" AND BILLED_SOURCE_TYPE = ?");
			values.add(filter.billedSourceType());
		}
		if (filter.billedSubjectId() != null) {
			where.append(" AND BILLED_SUBJECT_ID = ?");
			values.add(filter.billedSubjectId());
		}
		if (filter.billedSubjectType() != null) {
			where.append(" AND BILLED_SUBJECT_TYPE = ?");
			values.add(filter.billedSubjectType());
		}
		if (filter.skipRouterRows()) {
			// a router writes route_ask and route_embeddings rows for itself; the model
			// it routes to writes the call again
			where.append(" AND (MESSAGE_METHOD IS NULL OR MESSAGE_METHOD NOT LIKE 'route_%')");
		}
		return where.toString();
	}

	/**
	 * Binds the values of a usage query's conditions to its statement, in order: a
	 * timestamp as a timestamp and every other value as text.
	 *
	 * @param ps     the statement to bind
	 * @param values the values, in the order of the statement's parameters
	 * @throws SQLException if a value cannot be bound
	 */
	private static void bindUsageValues(PreparedStatement ps, List<Object> values) throws SQLException {
		for (int i = 0; i < values.size(); i++) {
			Object value = values.get(i);
			if (value instanceof Timestamp) {
				ps.setTimestamp(i + 1, (Timestamp) value);
			} else {
				ps.setString(i + 1, String.valueOf(value));
			}
		}
	}

	/* -------- ROOM PIECES ------- */

	/**
	 * Updates persisted room message history and timestamp.
	 *
	 * @param roomId         room identifier
	 * @param userIdAndType  the user's id and login type; a null type matches the
	 *                       id under any type
	 * @param messageHistory serialized message history payload
	 * @return {@code true} when at least one row is updated
	 */
	public static boolean llm2_updateRoomMessages(String roomId, Pair<String, String> userIdAndType,
			String messageHistory) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			return QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				// Update messages and timestamp where room and user match
				String query = "UPDATE ROOM SET MESSAGES = ?, UPDATED_AT = ? WHERE ROOM_ID = ? AND "
						+ ownerCondition(userIdAndType);

				return QueryExecutionUtility.executeUpdate(connection, query, updateStmt -> {
					// Prepare statement
					updateStmt.setString(1, messageHistory);
					updateStmt.setTimestamp(2, Utility.getCurrentSqlTimestampUTC());
					updateStmt.setString(3, roomId);
					bindOwner(updateStmt, 4, userIdAndType);
				}) > 0;
			});
		} catch (Exception e) {
			classLogger.error("Failed to update room messages for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
			throw new IllegalArgumentException("Error updating room messages: " + e.getMessage());
		}
	}

	/**
	 * Updates message and transaction ids for a message pair produced from one
	 * transaction.
	 *
	 * @param transactionId original transaction/message id
	 * @param newMessageId  new persisted message id
	 * @param messageType   message type to update
	 */
	public static void updateMessageIds(String transactionId, String newMessageId, MessageType messageType) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String mType = null;
		if (messageType.equals(MessageType.INPUT_TEXT)) {
			mType = "INPUT";
		}
		if (messageType.equals(MessageType.RESPONSE_TEXT)) {
			mType = "RESPONSE";
		}
		if (mType == null) {
			// Non-persisted message types (e.g. RESPONSE_TOOL, INPUT_TOOL_EXEC) have no
			// corresponding MESSAGE table row -- silently skip rather than error.
			return;
		}

		String persistedMessageType = mType;
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				String updateQuery = "UPDATE MESSAGE SET MESSAGE_ID=?, TRANSACTION_ID=? WHERE MESSAGE_ID=? AND MESSAGE_TYPE=?";

				QueryExecutionUtility.executeUpdate(connection, updateQuery, updateStmt -> {
					updateStmt.setString(1, newMessageId);
					updateStmt.setString(2, transactionId);
					updateStmt.setString(3, transactionId);
					updateStmt.setString(4, persistedMessageType);
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error(
					"Failed to migrate message ids for transactionId '{}' to newMessageId '{}' for messageType '{}'.",
					transactionId, newMessageId, messageType, e);
		}
	}

	/**
	 * Updates room message history plus room metadata (name/model id).
	 *
	 * @param roomId         room identifier
	 * @param userIdAndType  the user's id and login type; a null type matches the
	 *                       id under any type
	 * @param messageHistory serialized message history payload
	 * @param roomName       new room name
	 * @param engineId       model/engine identifier
	 * @return {@code true} when at least one row is updated
	 */
	public static boolean llm2_updateRoomMessages(String roomId, Pair<String, String> userIdAndType,
			String messageHistory, String roomName, String engineId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			return QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				// Update messages and timestamp where room and user match
				String query = "UPDATE ROOM SET MESSAGES = ?, UPDATED_AT = ? , ROOM_NAME = ?, MODEL_ID = ?  WHERE ROOM_ID = ? AND "
						+ ownerCondition(userIdAndType);

				return QueryExecutionUtility.executeUpdate(connection, query, updateStmt -> {
					// Prepare statement
					updateStmt.setString(1, messageHistory);
					updateStmt.setTimestamp(2, Utility.getCurrentSqlTimestampUTC());
					updateStmt.setString(3, roomName);
					updateStmt.setString(4, engineId);
					updateStmt.setString(5, roomId);
					bindOwner(updateStmt, 6, userIdAndType);
				}) > 0;
			});
		} catch (Exception e) {
			classLogger.error("Failed to update room messages for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
			throw new IllegalArgumentException("Error updating room messages: " + e.getMessage());
		}
	}

	/**
	 * Retrieves a room entity for a user/room pair.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return room object, or {@code null} when not found
	 */
	public static Room getRoomById(String roomId, Pair<String, String> userIdAndType) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT * FROM ROOM WHERE ROOM_ID = ? AND " + ownerCondition(userIdAndType);
		try {
			return QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, stmt -> {
				stmt.setString(1, roomId);
				bindOwner(stmt, 2, userIdAndType);
			}, resultSet -> new Room(resultSet.getString("ROOM_ID"), resultSet.getString("USER_ID"),
					resultSet.getString("USER_TYPE"), resultSet.getString("ROOM_NAME"),
					resultSet.getString("ROOM_CONTEXT"), resultSet.getString("PROJECT_ID"),
					resultSet.getString("SHARE_ID"), resultSet.getBoolean("IS_ACTIVE"),
					resultSet.getTimestamp("DATE_CREATED"), resultSet.getTimestamp("UPDATED_AT"),
					resultSet.getString("MESSAGES"), resultSet.getBoolean("PINNED"), resultSet.getString("OPTIONS"),
					resultSet.getString("MODEL_ID"), resultSet.getString("PARENT_ROOM_ID")));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to retrieve room for roomId '{}' and userId '{}'.", roomId,
					userIdAndType.getValue0(), e);
		}
		return null;
	}

	/**
	 * The user's open rooms among the given ids, without their messages.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param roomIds       room identifiers
	 * @return one map per open room: ROOM_ID, ROOM_NAME, PROJECT_ID, OPTIONS (JSON
	 *         text), UPDATED_AT (Timestamp)
	 */
	public static List<Map<String, Object>> getActiveRoomSummaries(Pair<String, String> userIdAndType,
			List<String> roomIds) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		List<Map<String, Object>> rooms = new ArrayList<>();
		int batchSize = 500;
		for (int i = 0; i < roomIds.size(); i += batchSize) {
			List<String> batch = roomIds.subList(i, Math.min(i + batchSize, roomIds.size()));
			String query = "SELECT ROOM_ID, ROOM_NAME, PROJECT_ID, OPTIONS, UPDATED_AT FROM ROOM WHERE IS_ACTIVE = ? "
					+ "AND ROOM_ID IN (" + String.join(", ", Collections.nCopies(batch.size(), "?")) + ") AND "
					+ ownerCondition(userIdAndType);
			try {
				rooms.addAll(QueryExecutionUtility.queryList(modelInferenceLogsDb, query, stmt -> {
					int index = 1;
					stmt.setBoolean(index++, true);
					for (String roomId : batch) {
						stmt.setString(index++, roomId);
					}
					bindOwner(stmt, index, userIdAndType);
				}, resultSet -> {
					Map<String, Object> row = new HashMap<>();
					row.put("ROOM_ID", resultSet.getString("ROOM_ID"));
					row.put("ROOM_NAME", resultSet.getString("ROOM_NAME"));
					row.put("PROJECT_ID", resultSet.getString("PROJECT_ID"));
					row.put("OPTIONS", resultSet.getString("OPTIONS"));
					row.put("UPDATED_AT", resultSet.getTimestamp("UPDATED_AT"));
					return row;
				}));
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to read rooms for userId '{}'.", userIdAndType.getValue0(), e);
				throw new IllegalStateException("Could not read the rooms", e);
			}
		}
		return rooms;
	}

	/**
	 * The user's open rooms in a project, with their options and without their
	 * messages.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @param projectId     project identifier
	 * @return one map per open room: ROOM_ID, OPTIONS (JSON text)
	 */
	public static List<Map<String, Object>> getActiveRoomOptions(Pair<String, String> userIdAndType, String projectId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		String query = "SELECT ROOM_ID, OPTIONS FROM ROOM WHERE PROJECT_ID = ? AND IS_ACTIVE = ? AND "
				+ ownerCondition(userIdAndType);
		try {
			return QueryExecutionUtility.queryList(modelInferenceLogsDb, query, stmt -> {
				stmt.setString(1, projectId);
				stmt.setBoolean(2, true);
				bindOwner(stmt, 3, userIdAndType);
			}, resultSet -> {
				Map<String, Object> row = new HashMap<>();
				row.put("ROOM_ID", resultSet.getString("ROOM_ID"));
				row.put("OPTIONS", resultSet.getString("OPTIONS"));
				return row;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to read rooms for userId '{}' in project '{}'.", userIdAndType.getValue0(),
					projectId, e);
			throw new IllegalStateException("Could not read the rooms", e);
		}
	}

	/**
	 * Returns active-room rows for the specified user/room pair.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return active-room rows
	 */
	public static List<Map<String, Object>> getUserActiveRooms(String roomId, Pair<String, String> userIdAndType) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "IS_ACTIVE"));

		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(ROOM_TABLE_NAME + "IS_ACTIVE", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(ROOM_TABLE_NAME + "ROOM_ID", "==", roomId));
		qs.addExplicitFilter(
				LoginFilters.belongsToLogin(ROOM_TABLE_NAME + "USER_ID", ROOM_TABLE_NAME + "USER_TYPE", userIdAndType));

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/** Whether one of the user's logins owns the room and the room is active. */
	public static boolean userOwnsActiveRoom(User user, String roomId) {
		if (user == null || roomId == null || roomId.isBlank()) {
			return false;
		}
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			if (!getUserActiveRooms(roomId, login).isEmpty()) {
				return true;
			}
		}
		return false;
	}

	/**
	 * One of the user's active rooms with its MESSAGES, read only: nothing is
	 * cached, upgraded or written, so reading another chat leaves it as it was.
	 * Null when no login of the user owns an active room with that id.
	 */
	public static StoredRoom readOwnedRoom(User user, String roomId) {
		if (user == null || roomId == null || roomId.isBlank()) {
			return null;
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			String query = "SELECT " + STORED_ROOM_COLUMNS + ", r.MESSAGES FROM ROOM r WHERE r.ROOM_ID = ? AND "
					+ "r.IS_ACTIVE = TRUE AND " + ownerCondition("r.", login);
			try {
				StoredRoom room = QueryExecutionUtility.queryOne(modelInferenceLogsDb, query, stmt -> {
					stmt.setString(1, roomId);
					bindOwner(stmt, 2, login);
				}, resultSet -> storedRoom(resultSet, resultSet.getString("MESSAGES")));
				if (room != null) {
					return room;
				}
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to read room '{}'.", roomId, e);
			}
		}
		return null;
	}

	/**
	 * Builds a {@link StoredRoom} from the current row of a query that selected
	 * {@link #STORED_ROOM_COLUMNS}.
	 *
	 * @param resultSet the result set, on the row to read
	 * @param messages  the room's stored conversation, or null to leave it out
	 * @return the room
	 * @throws SQLException if a column cannot be read
	 */
	private static StoredRoom storedRoom(ResultSet resultSet, String messages) throws SQLException {
		return new StoredRoom(resultSet.getString("ROOM_ID"), resultSet.getString("ROOM_NAME"),
				resultSet.getString("PROJECT_ID"), resultSet.getString("PARENT_ROOM_ID"),
				resultSet.getString("OPTIONS"), messages, resultSet.getTimestamp("DATE_UPDATED"));
	}

	/**
	 * The user's active top-level rooms in a project whose name or stored
	 * conversation holds a term, newest activity first, then room id; messages are
	 * not returned. A coarse filter: the stored conversation includes system
	 * prompts and tool payloads, so callers check each candidate's cleaned text.
	 *
	 * @param excludeRoomId a room left out, such as the one asking; may be null
	 * @param since         only rooms active since then; may be null
	 * @param term          a lowercased term matched anywhere in the name or
	 *                      MESSAGES
	 * @param afterUpdated  with afterRoomId, continue after that room (a page
	 *                      pointer); may be null
	 */
	public static List<StoredRoom> roomMessageCandidates(User user, String projectId, String excludeRoomId,
			Timestamp since, String term, Timestamp afterUpdated, String afterRoomId, int limit) {
		List<Pair<String, String>> logins = user == null ? List.of() : User.getUserIdAndType(user);
		if (logins.isEmpty() || term == null || term.isBlank()) {
			return new ArrayList<>();
		}
		String updated = "COALESCE(r.UPDATED_AT, r.DATE_CREATED)";
		List<Object> params = new ArrayList<>();
		List<String> owners = new ArrayList<>();
		for (Pair<String, String> login : logins) {
			owners.add("(" + ownerCondition("r.", login) + ")");
			params.addAll(ownerValues(login));
		}
		StringBuilder sql = new StringBuilder("SELECT ").append(STORED_ROOM_COLUMNS).append(" FROM ROOM r WHERE (")
				.append(String.join(" OR ", owners)).append(") AND r.IS_ACTIVE = TRUE AND r.PARENT_ROOM_ID IS NULL");
		if (projectId != null) {
			sql.append(" AND r.PROJECT_ID = ?");
			params.add(projectId);
		}
		if (excludeRoomId != null) {
			sql.append(" AND r.ROOM_ID <> ?");
			params.add(excludeRoomId);
		}
		if (since != null) {
			sql.append(" AND ").append(updated).append(" >= ?");
			params.add(since);
		}
		if (afterUpdated != null && afterRoomId != null) {
			sql.append(" AND (").append(updated).append(" < ? OR (").append(updated).append(" = ? AND r.ROOM_ID > ?))");
			params.add(afterUpdated);
			params.add(afterUpdated);
			params.add(afterRoomId);
		}
		// LIKE treats % and _ as wildcards; a backslash escapes them on H2 and Postgres
		String like = "%" + term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%";
		sql.append(" AND (LOWER(r.ROOM_NAME) LIKE ? OR (r.MESSAGES IS NOT NULL AND LOWER(r.MESSAGES) LIKE ?))");
		params.add(like);
		params.add(like);
		sql.append(" ORDER BY ").append(updated).append(" DESC, r.ROOM_ID ASC");
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			return QueryExecutionUtility.queryList(modelInferenceLogsDb, sql.toString(), stmt -> {
				stmt.setMaxRows(limit);
				for (int i = 0; i < params.size(); i++) {
					stmt.setObject(i + 1, params.get(i));
				}
			}, resultSet -> storedRoom(resultSet, null));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to search the user's rooms.", e);
			throw new IllegalStateException("Could not search rooms", e);
		}
	}

	/**
	 * Validates that a room exists for a user and is currently active.
	 *
	 * @param roomId        room identifier
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return {@code true} when the room is valid and active
	 */
	public static boolean validUserRoom(String roomId, Pair<String, String> userIdAndType) {
		// check if the user has access and the room is active
		List<Map<String, Object>> roomActiveOutput = getUserActiveRooms(roomId, userIdAndType);
		// if there are no rooms or more than one returned, throw an error
		if (roomActiveOutput.size() != 1) {
			throw new IllegalArgumentException("Unable to find room");
		}
		// if it isn't active, throw an error
		if (roomActiveOutput.get(0).get("IS_ACTIVE").equals(false)) {
			throw new IllegalArgumentException("Room is closed");
		}
		return true;
	}

	/* -------- WORKSPACE PIECES ------- */

	/**
	 * The resources with each resource id and type once, the first listed kept, so
	 * a resource listed twice saves one WORKSPACE_RESOURCE row.
	 *
	 * @param resources the resources, each with resource_id and resource_type, or
	 *                  null for none
	 * @return the distinct resources, in the order listed
	 */
	private static List<Map<String, String>> distinctResources(List<Map<String, String>> resources) {
		if (resources == null) {
			return List.of();
		}
		Set<ResourceKey> listed = new HashSet<>();
		List<Map<String, String>> distinct = new ArrayList<>();
		for (Map<String, String> resource : resources) {
			if (listed.add(new ResourceKey(resource.get("resource_id"), resource.get("resource_type")))) {
				distinct.add(resource);
			}
		}
		return distinct;
	}

	/**
	 * Imports an agent definition and replaces its complete resource set
	 * atomically. Existing owners, creation dates, and room links survive an
	 * authorized replacement. New workspaces belong to the importing user and
	 * receive fresh timestamps. A resource listed twice is saved once. When another
	 * save inserts the workspace or one of its resources first, the unique key
	 * refuses this write's row and the write runs again on the saved one
	 * ({@link QueryExecutionUtility#writeRetryingOnDuplicateKey}).
	 *
	 * @param owner the importing user's id and login type, the owner of a new
	 *              workspace
	 */
	public static void importWorkspaceEntry(String workspaceId, Pair<String, String> owner, String name,
			String description, String systemPrompt, boolean active, String configJson,
			List<Map<String, String>> resources, boolean replace) throws SQLException {
		IRDBMSEngine database = SystemEngineRegistry.getModelInferenceLogsDb();
		List<Map<String, String>> distinct = distinctResources(resources);
		try {
			QueryExecutionUtility.writeRetryingOnDuplicateKey(database, connection -> {
				boolean exists;
				try (PreparedStatement statement = connection
						.prepareStatement("SELECT WORKSPACE_ID FROM WORKSPACE WHERE WORKSPACE_ID = ?")) {
					statement.setString(1, workspaceId);
					try (ResultSet result = statement.executeQuery()) {
						exists = result.next();
					}
				}
				if (exists && !replace) {
					throw new SQLException("Agent workspace already exists: " + workspaceId);
				}
				Timestamp now = Utility.getCurrentSqlTimestampUTC();
				String sql = exists
						? "UPDATE WORKSPACE SET NAME = ?, DESCRIPTION = ?, SYSTEM_PROMPT = ?, IS_ACTIVE = ?, CONFIG_JSON = ?, DATE_UPDATED = ? WHERE WORKSPACE_ID = ?"
						: "INSERT INTO WORKSPACE (NAME, DESCRIPTION, SYSTEM_PROMPT, IS_ACTIVE, CONFIG_JSON, DATE_UPDATED, WORKSPACE_ID, OWNER, OWNER_TYPE, DATE_CREATED) VALUES (?,?,?,?,?,?,?,?,?,?)";
				QueryExecutionUtility.executeUpdate(connection, sql, statement -> {
					statement.setString(1, name);
					database.getQueryUtil().setNullableLargeText(statement, 2, description);
					database.getQueryUtil().setNullableLargeText(statement, 3, systemPrompt);
					statement.setBoolean(4, active);
					database.getQueryUtil().setNullableLargeText(statement, 5, configJson);
					statement.setTimestamp(6, now);
					statement.setString(7, workspaceId);
					if (!exists) {
						statement.setString(8, owner.getValue0());
						database.getQueryUtil().setNullableString(statement, 9, owner.getValue1());
						statement.setTimestamp(10, now);
					}
				});
				QueryExecutionUtility.executeUpdate(connection, "DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ?",
						statement -> statement.setString(1, workspaceId));
				QueryExecutionUtility.executeBatch(connection,
						"INSERT INTO WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID, WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE, RESOURCE_SUBTYPE) VALUES (?,?,?,?,?)",
						distinct, (statement, resource) -> {
							statement.setString(1, resource.get("workspace_resource_id"));
							statement.setString(2, workspaceId);
							statement.setString(3, resource.get("resource_id"));
							statement.setString(4, resource.get("resource_type"));
							statement.setString(5, resource.get("resource_subtype"));
						});
				return null;
			});
		} catch (Exception e) {
			throw new SQLException("Unable to import agent workspace " + workspaceId, e);
		}
	}

	/**
	 * Creates a workspace record, its {@code CONFIG_JSON} and its optional
	 * workspace-resource rows in one write; a resource listed twice is saved once.
	 * A failure in any step rolls back the whole write.
	 *
	 * @param workspaceId          workspace identifier
	 * @param owner                the owner's user id and login type
	 * @param workspaceName        workspace display name
	 * @param workspaceDescription workspace description payload
	 * @param systemPrompt         workspace system prompt payload
	 * @param resources            optional workspace resources
	 * @param configJsonChange     builds the workspace's {@code CONFIG_JSON} from
	 *                             {@code null}, since a new workspace has none
	 *                             stored; a {@code null} change or result leaves
	 *                             the column empty
	 * @throws Exception if creation fails; nothing is saved
	 */
	public static void createNewWorkspaceEntry(String workspaceId, Pair<String, String> owner, String workspaceName,
			String workspaceDescription, String systemPrompt, List<Map<String, String>> resources,
			UnaryOperator<JSONObject> configJsonChange) throws Exception {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		AbstractSqlQueryUtil queryUtil = modelInferenceLogsDb.getQueryUtil();
		Timestamp now = Utility.getCurrentSqlTimestampUTC();

		List<Map<String, String>> distinct = distinctResources(resources);

		try {
			JSONObject configJson = configJsonChange == null ? null : configJsonChange.apply(null);
			String serializedConfig = configJson == null ? null : configJson.toString();
			QueryExecutionUtility.write(modelInferenceLogsDb, con -> {
				QueryExecutionUtility.executeUpdate(con,
						"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, DESCRIPTION, SYSTEM_PROMPT, CONFIG_JSON, OWNER, OWNER_TYPE, IS_ACTIVE, DATE_CREATED, DATE_UPDATED) VALUES (?,?,?,?,?,?,?,?,?,?)",
						ps -> {
							int index = 1;
							ps.setString(index++, workspaceId);
							ps.setString(index++, workspaceName);
							queryUtil.setNullableLargeText(ps, index++, workspaceDescription);
							queryUtil.setNullableLargeText(ps, index++, systemPrompt);
							queryUtil.setNullableLargeText(ps, index++, serializedConfig);
							ps.setString(index++, owner.getValue0());
							queryUtil.setNullableString(ps, index++, owner.getValue1());
							ps.setBoolean(index++, true);
							ps.setTimestamp(index++, now);
							ps.setTimestamp(index++, now);
						});

				if (!distinct.isEmpty()) {
					QueryExecutionUtility.executeBatch(con,
							"INSERT INTO WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID, WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE, RESOURCE_SUBTYPE) VALUES (?,?,?,?,?)",
							distinct, (ps, res) -> {
								int index = 1;
								ps.setString(index++, res.get("workspace_resource_id"));
								ps.setString(index++, res.get("workspace_id"));
								ps.setString(index++, res.get("resource_id"));
								ps.setString(index++, res.get("resource_type"));
								ps.setString(index++, res.get("resource_subtype"));
							});
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to create workspace '{}' for owner '{}' with resources.", workspaceId,
					owner.getValue0(), e);
			throw new IllegalArgumentException("Error creating workspace: " + e.getMessage(), e);
		}
	}

	/**
	 * Creates or updates a workspace from its complete definition in one write.
	 *
	 * <p>
	 * A missing WORKSPACE row is inserted, active and owned by {@code owner}. An
	 * existing row gets the name, description, system prompt and CONFIG_JSON, and
	 * keeps its owner, active state and creation date. The workspace's resources of
	 * the {@code managedResourceTypes} are then made exactly {@code resources}: a
	 * listed resource the workspace lacks is inserted, a listed resource it has
	 * keeps its row, and a row of a managed type that is not listed is deleted and
	 * logged. Resources of other types are left untouched. A failure in any step
	 * rolls back the whole write. When another server saves the workspace or one of
	 * its resources first, such as a system agent seeded by two servers starting at
	 * once, the unique key refuses this write's row and the write runs again on the
	 * saved one ({@link QueryExecutionUtility#writeRetryingOnDuplicateKey}).
	 *
	 * @param workspaceId          workspace identifier
	 * @param owner                the owner's user id and login type, stored only
	 *                             when the workspace is created
	 * @param name                 workspace display name
	 * @param description          workspace description payload
	 * @param systemPrompt         workspace system prompt payload
	 * @param configJson           the CONFIG_JSON to store, or {@code null} to
	 *                             clear it
	 * @param resources            the resources of the managed types, each with
	 *                             workspace_resource_id, resource_id, resource_type
	 *                             and resource_subtype
	 * @param managedResourceTypes the resource types {@code resources} lists
	 *                             completely
	 * @return {@code true} when the workspace was created, {@code false} when it
	 *         was updated
	 * @throws SQLException if the write fails; nothing is saved
	 */
	public static boolean saveWorkspace(String workspaceId, Pair<String, String> owner, String name, String description,
			String systemPrompt, JSONObject configJson, List<Map<String, String>> resources,
			Set<String> managedResourceTypes) throws SQLException {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		AbstractSqlQueryUtil queryUtil = modelInferenceLogsDb.getQueryUtil();
		String serializedConfig = configJson == null ? null : configJson.toString();
		Set<ResourceKey> listed = new HashSet<>();
		for (Map<String, String> resource : resources) {
			listed.add(new ResourceKey(resource.get("resource_id"), resource.get("resource_type")));
		}
		try {
			return QueryExecutionUtility.writeRetryingOnDuplicateKey(modelInferenceLogsDb, connection -> {
				Timestamp now = Utility.getCurrentSqlTimestampUTC();
				boolean created = !Boolean.TRUE.equals(
						QueryExecutionUtility.queryOne(connection, "SELECT 1 FROM WORKSPACE WHERE WORKSPACE_ID = ?",
								ps -> ps.setString(1, workspaceId), rs -> true));
				if (created) {
					QueryExecutionUtility.executeUpdate(connection,
							"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, DESCRIPTION, SYSTEM_PROMPT, CONFIG_JSON, OWNER, OWNER_TYPE, IS_ACTIVE, DATE_CREATED, DATE_UPDATED) VALUES (?,?,?,?,?,?,?,?,?,?)",
							ps -> {
								int index = 1;
								ps.setString(index++, workspaceId);
								ps.setString(index++, name);
								queryUtil.setNullableLargeText(ps, index++, description);
								queryUtil.setNullableLargeText(ps, index++, systemPrompt);
								queryUtil.setNullableLargeText(ps, index++, serializedConfig);
								queryUtil.setNullableString(ps, index++, owner.getValue0());
								queryUtil.setNullableString(ps, index++, owner.getValue1());
								ps.setBoolean(index++, true);
								ps.setTimestamp(index++, now);
								ps.setTimestamp(index++, now);
							});
				} else {
					QueryExecutionUtility.executeUpdate(connection,
							"UPDATE WORKSPACE SET NAME = ?, DESCRIPTION = ?, SYSTEM_PROMPT = ?, CONFIG_JSON = ?, DATE_UPDATED = ? WHERE WORKSPACE_ID = ?",
							ps -> {
								int index = 1;
								ps.setString(index++, name);
								queryUtil.setNullableLargeText(ps, index++, description);
								queryUtil.setNullableLargeText(ps, index++, systemPrompt);
								queryUtil.setNullableLargeText(ps, index++, serializedConfig);
								ps.setTimestamp(index++, now);
								ps.setString(index++, workspaceId);
							});
				}

				Set<ResourceKey> saved = new HashSet<>(QueryExecutionUtility.queryList(connection,
						"SELECT RESOURCE_ID, RESOURCE_TYPE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ?",
						ps -> ps.setString(1, workspaceId), rs -> new ResourceKey(rs.getString(1), rs.getString(2))));
				List<Map<String, String>> missing = new ArrayList<>();
				for (Map<String, String> resource : resources) {
					ResourceKey key = new ResourceKey(resource.get("resource_id"), resource.get("resource_type"));
					// a resource listed twice is inserted once
					if (saved.add(key)) {
						missing.add(resource);
					}
				}
				// a row with no resource id names nothing to remove
				List<ResourceKey> unlisted = new ArrayList<>();
				for (ResourceKey key : saved) {
					if (key.resourceId() != null && managedResourceTypes.contains(key.resourceType())
							&& !listed.contains(key)) {
						unlisted.add(key);
					}
				}

				if (!missing.isEmpty()) {
					QueryExecutionUtility.executeBatch(connection,
							"INSERT INTO WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID, WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE, RESOURCE_SUBTYPE) VALUES (?,?,?,?,?)",
							missing, (ps, resource) -> {
								int index = 1;
								ps.setString(index++, resource.get("workspace_resource_id"));
								ps.setString(index++, workspaceId);
								ps.setString(index++, resource.get("resource_id"));
								ps.setString(index++, resource.get("resource_type"));
								ps.setString(index++, resource.get("resource_subtype"));
							});
				}
				if (!unlisted.isEmpty()) {
					QueryExecutionUtility.executeBatch(connection,
							"DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ? AND RESOURCE_ID = ? AND RESOURCE_TYPE = ?",
							unlisted, (ps, key) -> {
								ps.setString(1, workspaceId);
								ps.setString(2, key.resourceId());
								ps.setString(3, key.resourceType());
							});
				}
				for (ResourceKey key : unlisted) {
					classLogger.info(
							"Removing {} resource '{}' from workspace '{}'; its definition no longer lists it.",
							key.resourceType(), key.resourceId(), workspaceId);
				}
				return created;
			});
		} catch (Exception e) {
			classLogger.error("Failed to save workspace '{}' and its resources.", workspaceId, e);
			throw new SQLException("Failed to save workspace " + workspaceId + ": " + e.getMessage(), e);
		}
	}

	/**
	 * Updates a workspace record and its {@code CONFIG_JSON}, and replaces
	 * <b>all</b> of its resource associations - MCP engines/projects, prompts, and
	 * skills alike - in one write. A failure in any step rolls back the whole
	 * write.
	 * <p>
	 * The supplied {@code resources} list is treated as the complete desired set:
	 * every existing {@code WORKSPACE_RESOURCE} row for the workspace is deleted
	 * and replaced with the rows derived from {@code resources}. Callers must
	 * therefore pass the full resource set (including any skills to keep); a
	 * resource omitted from the list is detached. (Incremental skill attach/detach
	 * without a full rewrite is available via {@code AttachSkillToWorkspaceReactor}
	 * / {@code DetachSkillFromWorkspaceReactor}.) A resource listed twice is saved
	 * once. When another save of the workspace inserts one of the resources first,
	 * the unique key refuses this write's row and the write runs again, replacing
	 * that save's rows ({@link QueryExecutionUtility#writeRetryingOnDuplicateKey}).
	 *
	 * @param workspaceId          workspace identifier
	 * @param workspaceName        workspace display name
	 * @param workspaceDescription workspace description payload
	 * @param systemPrompt         workspace system prompt payload
	 * @param isActive             active state, or null to leave it untouched even
	 *                             if a persona was activated or deactivated while
	 *                             its profile was being edited
	 * @param resources            complete replacement resource list (engines,
	 *                             projects, prompts, and skills)
	 * @param configJsonChange     builds the new {@code CONFIG_JSON} from the
	 *                             stored one, read in the same write; a
	 *                             {@code null} change or result leaves the column
	 *                             untouched
	 * @throws Exception if update fails; nothing is saved
	 */
	public static void updateWorkspaceEntry(String workspaceId, String workspaceName, String workspaceDescription,
			String systemPrompt, Boolean isActive, List<Map<String, String>> resources,
			UnaryOperator<JSONObject> configJsonChange) throws Exception {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		AbstractSqlQueryUtil queryUtil = modelInferenceLogsDb.getQueryUtil();
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		List<Map<String, String>> distinct = distinctResources(resources);

		try {
			QueryExecutionUtility.writeRetryingOnDuplicateKey(modelInferenceLogsDb, con -> {
				QueryExecutionUtility.executeUpdate(con,
						"UPDATE WORKSPACE SET NAME = ?, DESCRIPTION = ?, SYSTEM_PROMPT = ?, "
								+ (isActive == null ? "" : "IS_ACTIVE = ?, ")
								+ "DATE_UPDATED = ? WHERE WORKSPACE_ID = ?",
						ps -> {
							int index = 1;
							ps.setString(index++, workspaceName);
							queryUtil.setNullableLargeText(ps, index++, workspaceDescription);
							queryUtil.setNullableLargeText(ps, index++, systemPrompt);
							if (isActive != null) {
								ps.setBoolean(index++, isActive);
							}
							ps.setTimestamp(index++, now);
							ps.setString(index++, workspaceId);
						});
				if (configJsonChange != null) {
					changeWorkspaceConfigJson(con, queryUtil, workspaceId, configJsonChange);
				}

				QueryExecutionUtility.executeUpdate(con, "DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ?",
						ps -> {
							int index = 1;
							ps.setString(index++, workspaceId);
						});

				if (!distinct.isEmpty()) {
					QueryExecutionUtility.executeBatch(con,
							"INSERT INTO WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID, WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE, RESOURCE_SUBTYPE) VALUES (?,?,?,?,?)",
							distinct, (ps, res) -> {
								int index = 1;
								ps.setString(index++, res.get("workspace_resource_id"));
								ps.setString(index++, res.get("workspace_id"));
								ps.setString(index++, res.get("resource_id"));
								ps.setString(index++, res.get("resource_type"));
								ps.setString(index++, res.get("resource_subtype"));
							});
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to update workspace '{}' and refresh workspace resources.", workspaceId, e);
			throw new IllegalArgumentException("Error updating workspace: " + e.getMessage(), e);
		}
	}

	/**
	 * Deletes a workspace and associated links to resources and rooms.
	 *
	 * @param workspaceId workspace identifier
	 */
	public static void deleteWorkspaceEntry(String workspaceId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, con -> {
				try (PreparedStatement ps1 = con
						.prepareStatement("DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ?");
						PreparedStatement ps2 = con
								.prepareStatement("UPDATE ROOM SET WORKSPACE_ID = NULL WHERE WORKSPACE_ID = ?");
						PreparedStatement ps3 = con.prepareStatement("DELETE FROM WORKSPACE WHERE WORKSPACE_ID = ?");) {
					ps1.setString(1, workspaceId);
					ps2.setString(1, workspaceId);
					ps3.setString(1, workspaceId);
					ps1.execute();
					ps2.execute();
					ps3.execute();
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to delete workspace '{}' and related room/resource links.", workspaceId, e);
			throw new IllegalArgumentException("Error deleting workspace: " + e.getMessage(), e);
		}
	}

	/**
	 * Fetches one workspace entry by id.
	 *
	 * @param workspaceId workspace identifier
	 * @return workspace map, or {@code null} when not found
	 */
	public static Map<String, Object> getWorkspaceEntry(String workspaceId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("WORKSPACE__WORKSPACE_ID", "workspace_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__DESCRIPTION", "description"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__SYSTEM_PROMPT", "system_prompt"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__CONFIG_JSON", "config_json"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__OWNER", "owner"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__OWNER_TYPE", "owner_type"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__IS_ACTIVE", "is_active"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__DATE_CREATED", "date_created"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE__DATE_UPDATED", "date_updated"));

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("WORKSPACE__WORKSPACE_ID", "==", workspaceId));

		qs.setLimit(1L);

		Map<String, Object> result = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				String[] headers = headerRow.getHeaders();
				Object[] values = headerRow.getValues();
				result = new HashMap<String, Object>();
				for (int i = 0; i < headers.length; i++) {
					if (values[i] instanceof java.sql.Clob) {
						String value = AbstractSqlQueryUtil.flushClobToString((java.sql.Clob) values[i]);
						result.put(headers[i], value);
					} else if (values[i] instanceof java.sql.Blob) {
						String value = AbstractSqlQueryUtil.flushBlobToString((java.sql.Blob) values[i]);
						result.put(headers[i], value);
					} else if (values[i] instanceof prerna.date.SemossDate) {
						String value = ((prerna.date.SemossDate) values[i]).getFormatted("yyyy-MM-dd'T'HH:mm:ss'Z'");
						result.put(headers[i], value);
					} else {
						result.put(headers[i], values[i]);
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to fetch workspace entry for workspaceId '{}'.", workspaceId, e);
		}
		return result;
	}

	/**
	 * Returns the parsed {@code WORKSPACE.CONFIG_JSON} for a workspace, or
	 * {@code null} when the column is missing / empty / unparseable.
	 *
	 * <p>
	 * {@code CONFIG_JSON} carries the per-workspace agent config - system prompt
	 * mirror, MCPs, budgets, hooks. Consumers (AgentConfigLoader,
	 * Room.getAllToolsJsonForRoom) layer this on top of the other WORKSPACE columns
	 * and the WORKSPACE_RESOURCE reads.
	 *
	 * @param workspaceId workspace identifier
	 * @return parsed JSON object, or {@code null}
	 */
	public static JSONObject getWorkspaceConfigJson(String workspaceId) {
		if (workspaceId == null) {
			return null;
		}
		Map<String, Object> row = getWorkspaceEntry(workspaceId);
		if (row == null) {
			return null;
		}
		Object raw = row.get("config_json");
		if (raw == null) {
			return null;
		}
		return parseWorkspaceConfigJson(workspaceId, String.valueOf(raw));
	}

	/**
	 * Parses a stored {@code WORKSPACE.CONFIG_JSON} value.
	 *
	 * @param workspaceId workspace identifier, for the log
	 * @param text        the stored value
	 * @return parsed JSON object, or {@code null} when the value is null, blank or
	 *         unparseable
	 */
	private static JSONObject parseWorkspaceConfigJson(String workspaceId, String text) {
		String trimmed = ValueUtils.trimToNull(text);
		if (trimmed == null) {
			return null;
		}
		try {
			return new JSONObject(trimmed);
		} catch (Exception e) {
			classLogger.error("Failed to parse WORKSPACE.CONFIG_JSON for workspaceId '{}'", workspaceId, e);
			return null;
		}
	}

	/**
	 * Writes {@code WORKSPACE.CONFIG_JSON} and DATE_UPDATED for a workspace inside
	 * the caller's transaction. Closes only the statement it creates.
	 *
	 * @param connection  connection whose transaction the caller owns
	 * @param queryUtil   dialect of the model inference logs database
	 * @param workspaceId workspace identifier
	 * @param serialized  JSON text to persist, or {@code null} to clear the column
	 * @throws Exception if the update fails
	 */
	private static void updateWorkspaceConfigJson(Connection connection, AbstractSqlQueryUtil queryUtil,
			String workspaceId, String serialized) throws Exception {
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		QueryExecutionUtility.executeUpdate(connection,
				"UPDATE WORKSPACE SET CONFIG_JSON = ?, DATE_UPDATED = ? WHERE WORKSPACE_ID = ?", ps -> {
					int index = 1;
					queryUtil.setNullableLargeText(ps, index++, serialized);
					ps.setTimestamp(index++, now);
					ps.setString(index++, workspaceId);
				});
	}

	/**
	 * Reads and parses {@code WORKSPACE.CONFIG_JSON} inside the caller's
	 * transaction. Closes only the statement and result it creates.
	 *
	 * @param connection  connection whose transaction the caller owns
	 * @param workspaceId workspace identifier
	 * @return parsed JSON object, or {@code null} when the workspace does not exist
	 *         or its value is null, blank or unparseable
	 * @throws Exception if the read fails
	 */
	private static JSONObject readWorkspaceConfigJson(Connection connection, String workspaceId) throws Exception {
		String text = QueryExecutionUtility.queryOne(connection,
				"SELECT CONFIG_JSON FROM WORKSPACE WHERE WORKSPACE_ID = ?", ps -> ps.setString(1, workspaceId),
				rs -> rs.getString(1));
		return parseWorkspaceConfigJson(workspaceId, text);
	}

	/**
	 * Reads, changes and writes back {@code WORKSPACE.CONFIG_JSON} inside the
	 * caller's transaction, so the change is applied to the value it read. The
	 * change returns the JSON to store, or {@code null} to leave the column
	 * untouched.
	 *
	 * @param connection  connection whose transaction the caller owns
	 * @param queryUtil   dialect of the model inference logs database
	 * @param workspaceId workspace identifier
	 * @param change      builds the new config from the current one, which is
	 *                    {@code null} when missing, blank or unparseable
	 * @throws Exception if the read or the write fails
	 */
	private static void changeWorkspaceConfigJson(Connection connection, AbstractSqlQueryUtil queryUtil,
			String workspaceId, UnaryOperator<JSONObject> change) throws Exception {
		JSONObject updated = change.apply(readWorkspaceConfigJson(connection, workspaceId));
		if (updated != null) {
			updateWorkspaceConfigJson(connection, queryUtil, workspaceId, updated.toString());
		}
	}

	/**
	 * Attaches a skill to a workspace in one write: the skill's
	 * {@code WORKSPACE_RESOURCE} row is inserted when the workspace has none, and
	 * the skill is added to {@code WORKSPACE.CONFIG_JSON.skills[]}, which mirrors
	 * those rows, as {@link #configWithSkill(JSONObject, String, String)}
	 * describes. Attaching a skill the workspace already has saves no new row, and
	 * when another attach saves the skill's row first, the unique key refuses this
	 * write's row and the write runs again on the saved one
	 * ({@link QueryExecutionUtility#writeRetryingOnDuplicateKey}). A failure in any
	 * step rolls back the whole write.
	 *
	 * @param workspaceId   workspace identifier
	 * @param skillId       skill identifier to attach
	 * @param pinnedVersion optional pinned version, saved as a new row's
	 *                      RESOURCE_SUBTYPE and the mirror entry's
	 *                      {@code pinned_version}; omitted when null/empty
	 * @return the skill's resource row and whether it was inserted
	 * @throws SQLException if the write fails; nothing is saved
	 */
	public static SkillAttachment attachSkillToWorkspace(String workspaceId, String skillId, String pinnedVersion)
			throws SQLException {
		if (workspaceId == null || workspaceId.isEmpty()) {
			throw new IllegalArgumentException("workspaceId is required");
		}
		if (skillId == null || skillId.isEmpty()) {
			throw new IllegalArgumentException("skillId is required");
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			return QueryExecutionUtility.writeRetryingOnDuplicateKey(modelInferenceLogsDb, connection -> {
				String existingId = QueryExecutionUtility.queryOne(connection,
						"SELECT WORKSPACE_RESOURCE_ID FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ? AND RESOURCE_ID = ? AND RESOURCE_TYPE = ?",
						ps -> {
							ps.setString(1, workspaceId);
							ps.setString(2, skillId);
							ps.setString(3, SKILL_RESOURCE_TYPE);
						}, rs -> rs.getString(1));
				SkillAttachment attachment = existingId != null ? new SkillAttachment(existingId, false)
						: new SkillAttachment(GUID.v7().toString(), true);
				if (attachment.created()) {
					QueryExecutionUtility.executeUpdate(connection,
							"INSERT INTO WORKSPACE_RESOURCE (WORKSPACE_RESOURCE_ID, WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE, RESOURCE_SUBTYPE) VALUES (?,?,?,?,?)",
							ps -> {
								ps.setString(1, attachment.workspaceResourceId());
								ps.setString(2, workspaceId);
								ps.setString(3, skillId);
								ps.setString(4, SKILL_RESOURCE_TYPE);
								ps.setString(5,
										pinnedVersion == null || pinnedVersion.isEmpty() ? null : pinnedVersion);
							});
				}
				changeWorkspaceConfigJson(connection, modelInferenceLogsDb.getQueryUtil(), workspaceId,
						cfg -> configWithSkill(cfg, skillId, pinnedVersion));
				return attachment;
			});
		} catch (Exception e) {
			classLogger.error("Failed to attach skill '{}' to workspace '{}'.", skillId, workspaceId, e);
			throw new SQLException("Failed to attach skill " + skillId + ": " + e.getMessage(), e);
		}
	}

	/**
	 * Detaches a skill from a workspace in one write: the skill's
	 * {@code WORKSPACE_RESOURCE} rows are deleted and the skill is removed from
	 * {@code WORKSPACE.CONFIG_JSON.skills[]}, as
	 * {@link #configWithoutSkill(JSONObject, String)} describes. The mirror is
	 * cleared even when the workspace has no row for the skill. A failure in any
	 * step rolls back the whole write.
	 *
	 * @param workspaceId workspace identifier
	 * @param skillId     skill identifier to detach
	 * @return the number of resource rows deleted
	 * @throws SQLException if the write fails; nothing is changed
	 */
	public static int detachSkillFromWorkspace(String workspaceId, String skillId) throws SQLException {
		if (workspaceId == null || workspaceId.isEmpty()) {
			throw new IllegalArgumentException("workspaceId is required");
		}
		if (skillId == null || skillId.isEmpty()) {
			throw new IllegalArgumentException("skillId is required");
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			return QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				int deleted = QueryExecutionUtility.executeUpdate(connection,
						"DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ? AND RESOURCE_ID = ? AND RESOURCE_TYPE = ?",
						ps -> {
							ps.setString(1, workspaceId);
							ps.setString(2, skillId);
							ps.setString(3, SKILL_RESOURCE_TYPE);
						});
				changeWorkspaceConfigJson(connection, modelInferenceLogsDb.getQueryUtil(), workspaceId,
						cfg -> configWithoutSkill(cfg, skillId));
				return deleted;
			});
		} catch (Exception e) {
			classLogger.error("Failed to detach skill '{}' from workspace '{}'.", skillId, workspaceId, e);
			throw new SQLException("Failed to detach skill " + skillId + ": " + e.getMessage(), e);
		}
	}

	/**
	 * Adds a skill reference to a workspace config's {@code skills[]}, the mirror
	 * of the workspace's SKILL rows in {@code WORKSPACE_RESOURCE}, the same
	 * dual-write pattern MCPs use
	 * ({@code AbstractWorkspaceReactor.configJsonWithCoreFields}). A skill already
	 * present (matched by {@code skill_id}) is left untouched.
	 *
	 * <p>
	 * The entry shape matches what {@code AgentConfigLoader.resolveSkills} reads:
	 * {@code { "skill_id": <id>, "pinned_version": <optional> }}. Note the key is
	 * {@code skill_id} - NOT {@code id} as the MCP mirror uses.
	 *
	 * @param cfg           the stored config, or {@code null} when missing, blank
	 *                      or unparseable
	 * @param skillId       skill identifier to add
	 * @param pinnedVersion optional pinned version; the key is omitted when
	 *                      null/empty
	 * @return the config to store, or {@code null} when the skill is already
	 *         present and nothing needs writing
	 */
	private static JSONObject configWithSkill(JSONObject cfg, String skillId, String pinnedVersion) {
		JSONObject config = cfg;
		if (config == null) {
			config = new JSONObject();
			config.put("schema_version", 1);
		}
		JSONArray skills = config.optJSONArray("skills");
		if (skills == null) {
			skills = new JSONArray();
		}
		for (int i = 0; i < skills.length(); i++) {
			JSONObject s = skills.optJSONObject(i);
			if (s != null && skillId.equals(s.optString("skill_id", null))) {
				return null;
			}
		}
		JSONObject entry = new JSONObject();
		entry.put("skill_id", skillId);
		if (pinnedVersion != null && !pinnedVersion.isEmpty()) {
			entry.put("pinned_version", pinnedVersion);
		}
		skills.put(entry);
		config.put("skills", skills);
		return config;
	}

	/**
	 * Removes a skill reference from a workspace config's {@code skills[]}.
	 *
	 * @param cfg     the stored config, or {@code null} when missing, blank or
	 *                unparseable
	 * @param skillId skill identifier to remove
	 * @return the config to store, or {@code null} when the config, its
	 *         {@code skills} array or the skill is missing and nothing needs
	 *         writing
	 */
	private static JSONObject configWithoutSkill(JSONObject cfg, String skillId) {
		if (cfg == null) {
			return null;
		}
		JSONArray skills = cfg.optJSONArray("skills");
		if (skills == null || skills.length() == 0) {
			return null;
		}
		JSONArray kept = new JSONArray();
		boolean removed = false;
		for (int i = 0; i < skills.length(); i++) {
			JSONObject s = skills.optJSONObject(i);
			if (s != null && skillId.equals(s.optString("skill_id", null))) {
				removed = true;
				continue;
			}
			kept.put(skills.get(i));
		}
		if (!removed) {
			return null;
		}
		cfg.put("skills", kept);
		return cfg;
	}

	/** Keeps the runs of external agents, which log no model calls here. */
	private static SimpleQueryFilter externalAgentRun() {
		return SimpleQueryFilter.makeColToValFilter("AGENT_RUN__HARNESS_TYPE", "==", A2AAgentHarness.NAME);
	}

	/**
	 * The ids of a user's active rooms that have a matching row in another table.
	 *
	 * @param userIdAndType       the user's id and login type
	 * @param projectId           the project the rooms are of, or null for any
	 * @param includeUnnamedRooms whether rooms without a name are included
	 * @param includeChildRooms   whether subagent rooms are included
	 * @param table               the other table, which has a ROOM_ID
	 * @param rows                which of its rows count
	 * @return the query
	 */
	private static SelectQueryStruct userRoomsQuery(Pair<String, String> userIdAndType, String projectId,
			boolean includeUnnamedRooms, boolean includeChildRooms, String table, SimpleQueryFilter rows) {
		SelectQueryStruct subQs = new SelectQueryStruct();
		subQs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID"));
		subQs.addRelation("ROOM__ROOM_ID", table + "__ROOM_ID", "inner.join");
		subQs.addExplicitFilter(LoginFilters.belongsToLogin("ROOM__USER_ID", "ROOM__USER_TYPE", userIdAndType));
		subQs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ROOM__IS_ACTIVE", "==", true, PixelDataType.BOOLEAN));
		subQs.addExplicitFilter(rows);
		if (projectId != null) {
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__PROJECT_ID", "==", projectId));
		}
		if (!includeUnnamedRooms) {
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_NAME", "!=", null));
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__ROOM_NAME", "!=", ""));
		}
		if (!includeChildRooms) {
			// Exclude subagent rooms -- these are real Room rows (their roomId is the
			// subagent's runId) created purely as a spawned subagent's private
			// workspace, not user-initiated conversations. See AgentSubAgentRegistry.
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__PARENT_ROOM_ID", "==", null));
		}
		return subQs;
	}

	/**
	 * Returns paginated room entries for a workspace visible to the requesting
	 * user.
	 *
	 * @param workspaceId workspace identifier
	 * @param user        requesting user
	 * @param limit       max rows to return
	 * @param offset      rows to skip
	 * @param filters     optional additional filters
	 * @param sorts       optional sort overrides
	 * @return paginated room payload with total count
	 */
	public static Map<String, Object> getWorkspaceRoomsForUser(String workspaceId, User user, long limit, long offset,
			GenRowFilters filters, List<IQuerySort> sorts) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_ID", "room_id"));
		qs.addSelector(new QueryColumnSelector("ROOM__ROOM_NAME", "room_name"));
		qs.addSelector(new QueryColumnSelector("ROOM__AGENT_ID", "model_id"));
		qs.addSelector(new QueryColumnSelector("ROOM__WORKSPACE_ID", "workspace_id"));
		qs.addSelector(new QueryColumnSelector("ROOM__DATE_CREATED", "date_created"));
		qs.addSelector(new QueryColumnSelector("ROOM__UPDATED_AT", "date_updated"));
		qs.addSelector(new QueryOpaqueSelector("COUNT(*) OVER()", "total_row_count"));

		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__WORKSPACE_ID", "==", workspaceId));
		qs.addExplicitFilter(LoginFilters.belongsToAnyLogin("ROOM__USER_ID", "ROOM__USER_TYPE", user));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ROOM__IS_ACTIVE", "==", true, PixelDataType.BOOLEAN));

		// room has at least one non-null message, or a run of an external agent
		SelectQueryStruct messageExistsQs = new SelectQueryStruct();
		messageExistsQs.addSelector(new QueryColumnSelector("MESSAGE__ROOM_ID"));
		messageExistsQs.addRelation("MESSAGE__ROOM_ID", "ROOM__ROOM_ID", "inner.join");
		messageExistsQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MESSAGE__MESSAGE_DATA", "!=", null));
		messageExistsQs
				.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ROOM__WORKSPACE_ID", "==", workspaceId));
		messageExistsQs.addExplicitFilter(LoginFilters.belongsToAnyLogin("ROOM__USER_ID", "ROOM__USER_TYPE", user));
		messageExistsQs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ROOM__IS_ACTIVE", "==", true, PixelDataType.BOOLEAN));
		SelectQueryStruct externalRunExistsQs = new SelectQueryStruct();
		externalRunExistsQs.addSelector(new QueryColumnSelector("AGENT_RUN__ROOM_ID"));
		externalRunExistsQs.addExplicitFilter(externalAgentRun());
		externalRunExistsQs
				.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("AGENT_RUN__WORKSPACE_ID", "==", workspaceId));
		OrQueryFilter withConversation = new OrQueryFilter();
		withConversation.addFilter(SimpleQueryFilter.makeColToSubQuery("ROOM__ROOM_ID", "==", messageExistsQs));
		withConversation.addFilter(SimpleQueryFilter.makeColToSubQuery("ROOM__ROOM_ID", "==", externalRunExistsQs));
		qs.addExplicitFilter(withConversation);

		// append other filters directly in
		if (filters != null && !filters.isEmpty()) {
			qs.mergeExplicitFilters(filters);
		}

		qs.setLimit(limit);
		qs.setOffSet(offset);
		if (sorts == null || sorts.isEmpty()) {
			qs.addOrderBy("ROOM__DATE_CREATED", "DESC");
		} else {
			qs.addOrderBy(sorts);
		}

		Map<String, Object> roomPage = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			Map<String, Object> workspaces = new HashMap<>();
			List<Map<String, Object>> roomDetails = new ArrayList<>();
			Long totalCount = 0L;
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				String[] headers = headerRow.getHeaders();
				Object[] values = headerRow.getValues();
				Map<String, Object> map = new HashMap<String, Object>();
				for (int i = 0; i < headers.length; i++) {
					if (values[i] instanceof java.sql.Clob) {
						String value = AbstractSqlQueryUtil.flushClobToString((java.sql.Clob) values[i]);
						map.put(headers[i], value);
					} else if (values[i] instanceof java.sql.Blob) {
						String value = AbstractSqlQueryUtil.flushBlobToString((java.sql.Blob) values[i]);
						map.put(headers[i], value);
					} else if (values[i] instanceof prerna.date.SemossDate) {
						String value = ((prerna.date.SemossDate) values[i]).getFormatted("yyyy-MM-dd'T'HH:mm:ss'Z'");
						map.put(headers[i], value);
					} else {
						map.put(headers[i], values[i]);
					}
				}

				Object totalCountObj = map.remove("total_row_count");
				if (totalCountObj != null && totalCount == 0) {
					if (totalCountObj instanceof Number) {
						totalCount = ((Number) totalCountObj).longValue();
					} else {
						classLogger.warn("Unexpected total_row_count type: {}", totalCountObj.getClass());
					}
				}
				roomDetails.add(map);
			}
			workspaces.put("total_count", totalCount);
			workspaces.put("rooms", roomDetails);
			roomPage = workspaces;
		} catch (Exception e) {
			classLogger.error("Failed to fetch workspace rooms for workspaceId '{}'.", workspaceId, e);
		}
		return roomPage;
	}

	/**
	 * Returns paginated workspace entries visible to the user.
	 *
	 * @param user               requesting user
	 * @param limit              max rows to return
	 * @param offset             rows to skip
	 * @param filters            optional additional filters
	 * @param sorts              optional sort overrides
	 * @param sharedWorkspaceIds workspace ids visible to the user
	 * @return paginated workspace payload with total count
	 */
	public static Map<String, Object> getWorkspaceEntriesForUser(User user, long limit, long offset,
			GenRowFilters filters, List<IQuerySort> sorts, Set<String> sharedWorkspaceIds) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();

		// This can get reworked but only does anything if sharedWorkspaceIds is not
		// null
		if (sharedWorkspaceIds == null || sharedWorkspaceIds.isEmpty()) {
			return new HashMap<String, Object>();
		}

		SelectQueryStruct subQs = new SelectQueryStruct();
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__WORKSPACE_ID", "workspace_id"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__NAME", "name"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__DESCRIPTION", "description"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__SYSTEM_PROMPT", "system_prompt"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__OWNER", "owner"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__OWNER_TYPE", "owner_type"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__IS_ACTIVE", "is_active"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__DATE_CREATED", "date_created"));
		subQs.addSelector(new QueryColumnSelector("WORKSPACE__DATE_UPDATED", "date_updated"));

		subQs.addSelector(QueryIfSelector.makeQueryIfSelector(
				LoginFilters.belongsToAnyLogin("WORKSPACE__OWNER", "WORKSPACE__OWNER_TYPE", user),
				new QueryConstantSelector(Boolean.TRUE), new QueryConstantSelector(Boolean.FALSE), "is_creator"));

		subQs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("WORKSPACE__WORKSPACE_ID", "==", sharedWorkspaceIds));

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryTypedColumnSelector("subquery__workspace_id", "workspace_id", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__name", "name", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__description", "description", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__system_prompt", "system_prompt", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__owner", "owner", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__owner_type", "owner_type", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__is_active", "is_active", SemossDataType.BOOLEAN));
		qs.addSelector(new QueryTypedColumnSelector("subquery__date_created", "date_created", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__date_updated", "date_updated", SemossDataType.STRING));
		qs.addSelector(new QueryTypedColumnSelector("subquery__is_creator", "is_creator", SemossDataType.BOOLEAN));
		qs.addSelector(new QueryOpaqueSelector("COUNT(*) OVER()", "total_row_count"));

		if (filters != null && !filters.isEmpty()) {
			qs.mergeExplicitFilters(filters);
		}

		qs.setLimit(limit);
		qs.setOffSet(offset);

		if (sorts == null || sorts.isEmpty()) {
			qs.addOrderBy("date_updated", "DESC");
		} else {
			qs.addOrderBy(sorts);
		}

		IQueryInterpreter interpreter = modelInferenceLogsDb.getQueryInterpreter();
		interpreter.setQueryStruct(subQs);
		String subQuery = interpreter.composeQuery();
		qs.setCustomFrom(subQuery);
		qs.setCustomFromAliasName("subquery");

		Map<String, Object> workspacePage = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			Map<String, Object> workspaces = new HashMap<>();
			List<Map<String, Object>> workspaceDetails = new ArrayList<>();
			Long totalCount = 0L;
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				String[] headers = headerRow.getHeaders();
				Object[] values = headerRow.getValues();
				Map<String, Object> map = new HashMap<String, Object>();
				for (int i = 0; i < headers.length; i++) {
					if (values[i] instanceof java.sql.Clob) {
						String value = AbstractSqlQueryUtil.flushClobToString((java.sql.Clob) values[i]);
						map.put(headers[i], value);
					} else if (values[i] instanceof java.sql.Blob) {
						String value = AbstractSqlQueryUtil.flushBlobToString((java.sql.Blob) values[i]);
						map.put(headers[i], value);
					} else if (values[i] instanceof prerna.date.SemossDate) {
						String value = ((prerna.date.SemossDate) values[i]).getFormatted("yyyy-MM-dd'T'HH:mm:ss'Z'");
						map.put(headers[i], value);
					} else {
						map.put(headers[i], values[i]);
					}
				}
				Object totalCountObj = map.remove("total_row_count");
				if (totalCount == 0 && totalCountObj != null) {
					if (totalCountObj instanceof Number) {
						totalCount = ((Number) totalCountObj).longValue();
					} else {
						classLogger.warn("Unexpected total_row_count type: {}", totalCountObj.getClass());
					}
				}
				workspaceDetails.add(map);
			}
			workspaces.put("total_count", totalCount);
			workspaces.put("workspaces", workspaceDetails);
			workspacePage = workspaces;
		} catch (Exception e) {
			classLogger.error("Failed to fetch workspace entries for user-visible workspace ids.", e);
		}
		return workspacePage;
	}

	/**
	 * The SQL condition that a row belongs to a user: their id, and their login
	 * type unless it is not known.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return the condition on USER_ID and USER_TYPE, with a placeholder for the id
	 *         and, when the type is known, one for the type
	 */
	public static String ownerCondition(Pair<String, String> userIdAndType) {
		return ownerCondition("", userIdAndType);
	}

	/**
	 * The SQL condition that a row belongs to a user, as
	 * {@link #ownerCondition(Pair)} gives it, on the columns of a table alias.
	 *
	 * @param prefix        the table alias and a dot, such as {@code r.}, or empty
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return the condition, with a placeholder for the id and, when the type is
	 *         known, one for the type
	 */
	public static String ownerCondition(String prefix, Pair<String, String> userIdAndType) {
		return userIdAndType.getValue1() == null ? prefix + "USER_ID = ?"
				: prefix + "USER_ID = ? AND " + prefix + "USER_TYPE = ?";
	}

	/**
	 * Binds the values {@link #ownerCondition(Pair)} holds placeholders for.
	 *
	 * @param ps            the statement
	 * @param index         the first placeholder's index
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return the index of the next placeholder
	 * @throws SQLException when a value cannot be bound
	 */
	public static int bindOwner(PreparedStatement ps, int index, Pair<String, String> userIdAndType)
			throws SQLException {
		int next = index;
		for (String value : ownerValues(userIdAndType)) {
			ps.setString(next++, value);
		}
		return next;
	}

	/**
	 * Lists the values {@link #ownerCondition(Pair)} holds placeholders for, in
	 * their order, for a query that binds a list of parameters.
	 *
	 * @param userIdAndType the user's id and login type; a null type matches the id
	 *                      under any type
	 * @return the id, then the type when it is known
	 */
	public static List<String> ownerValues(Pair<String, String> userIdAndType) {
		return userIdAndType.getValue1() == null ? Collections.singletonList(userIdAndType.getValue0())
				: Arrays.asList(userIdAndType.getValue0(), userIdAndType.getValue1());
	}

	/**
	 * Fetches the workspace-resource rows of a workspace, only those of the given
	 * resource types when some are given.
	 *
	 * @param workspaceId   workspace identifier
	 * @param resourceTypes the resource types to return, such as SKILL or VECTOR;
	 *                      null or empty returns every type
	 * @return workspace resource rows, or null when they cannot be read
	 */
	public static List<Map<String, Object>> getWorkspaceResourcesByType(String workspaceId,
			List<String> resourceTypes) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__WORKSPACE_RESOURCE_ID", "workspace_resource_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__WORKSPACE_ID", "workspace_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__RESOURCE_ID", "resource_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__RESOURCE_TYPE", "resource_type"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__RESOURCE_SUBTYPE", "resource_subtype"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("WORKSPACE_RESOURCE__WORKSPACE_ID", "==", workspaceId));
		if (resourceTypes != null && !resourceTypes.isEmpty()) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("WORKSPACE_RESOURCE__RESOURCE_TYPE", "==", resourceTypes));
		}

		List<Map<String, Object>> resources = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			List<Map<String, Object>> results = new ArrayList<>();
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				String[] headers = headerRow.getHeaders();
				Object[] values = headerRow.getValues();
				Map<String, Object> map = new HashMap<String, Object>();
				for (int i = 0; i < headers.length; i++) {
					if (values[i] instanceof java.sql.Clob) {
						String value = AbstractSqlQueryUtil.flushClobToString((java.sql.Clob) values[i]);
						map.put(headers[i], value);
					} else if (values[i] instanceof java.sql.Blob) {
						String value = AbstractSqlQueryUtil.flushBlobToString((java.sql.Blob) values[i]);
						map.put(headers[i], value);
					} else {
						map.put(headers[i], values[i]);
					}
				}
				results.add(map);
			}
			resources = results;
		} catch (Exception e) {
			classLogger.error("Failed to fetch workspace resources for workspaceId '{}' and resourceTypes '{}'.",
					workspaceId, resourceTypes, e);
		}
		return resources;
	}

	/**
	 * Fetches workspace-resource rows by workspace and optional ignoring resource
	 * types.
	 *
	 * @param workspaceId   workspace identifier
	 * @param resourceTypes resource types filter to ignore (nullable)
	 * @return workspace resource rows
	 */
	public static List<Map<String, Object>> getWorkspaceResourcesIgnoringType(String workspaceId,
			List<String> resourceTypes) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__WORKSPACE_RESOURCE_ID", "workspace_resource_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__WORKSPACE_ID", "workspace_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__RESOURCE_ID", "resource_id"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__RESOURCE_TYPE", "resource_type"));
		qs.addSelector(new QueryColumnSelector("WORKSPACE_RESOURCE__RESOURCE_SUBTYPE", "resource_subtype"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("WORKSPACE_RESOURCE__WORKSPACE_ID", "==", workspaceId));
		if (resourceTypes != null && !resourceTypes.isEmpty()) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("WORKSPACE_RESOURCE__RESOURCE_TYPE", "!=", resourceTypes));
		}

		List<Map<String, Object>> resources = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(modelInferenceLogsDb, qs)) {
			List<Map<String, Object>> results = new ArrayList<>();
			while (wrapper.hasNext()) {
				IHeadersDataRow headerRow = wrapper.next();
				String[] headers = headerRow.getHeaders();
				Object[] values = headerRow.getValues();
				Map<String, Object> map = new HashMap<String, Object>();
				for (int i = 0; i < headers.length; i++) {
					if (values[i] instanceof java.sql.Clob) {
						String value = AbstractSqlQueryUtil.flushClobToString((java.sql.Clob) values[i]);
						map.put(headers[i], value);
					} else if (values[i] instanceof java.sql.Blob) {
						String value = AbstractSqlQueryUtil.flushBlobToString((java.sql.Blob) values[i]);
						map.put(headers[i], value);
					} else {
						map.put(headers[i], values[i]);
					}
				}
				results.add(map);
			}
			resources = results;
		} catch (Exception e) {
			classLogger.error("Failed to fetch workspace resources for workspaceId '{}' and resourceTypes '{}'.",
					workspaceId, resourceTypes, e);
		}
		return resources;
	}

	/**
	 * Fetches workspace resources with optional type/subtype filters.
	 *
	 * @param workspaceId     workspace identifier
	 * @param resourceType    resource type filter (nullable)
	 * @param resourceSubType resource subtype filter (nullable)
	 * @return workspace resource rows
	 */
	public static List<Map<String, String>> getWorkspaceResources(String workspaceId, String resourceType,
			String resourceSubType) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			StringBuilder sql = new StringBuilder("SELECT RESOURCE_ID, RESOURCE_TYPE, RESOURCE_SUBTYPE "
					+ "FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ?");
			List<Object> params = new ArrayList<>();
			params.add(workspaceId);
			if (resourceType != null) {
				sql.append(" AND RESOURCE_TYPE = ?");
				params.add(resourceType);
			}
			if (resourceSubType != null) {
				sql.append(" AND RESOURCE_SUBTYPE = ?");
				params.add(resourceSubType);
			}
			return QueryExecutionUtility.queryList(modelInferenceLogsDb, sql.toString(), ps -> {
				for (int i = 0; i < params.size(); i++) {
					ps.setObject(i + 1, params.get(i));
				}
			}, rs -> {
				Map<String, String> resource = new HashMap<>();
				resource.put("resource_id", rs.getString("RESOURCE_ID"));
				resource.put("resource_type", rs.getString("RESOURCE_TYPE"));
				resource.put("resource_subtype", rs.getString("RESOURCE_SUBTYPE"));
				return resource;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error(
					"Failed to fetch workspace resources for workspaceId '{}', resourceType '{}', resourceSubType '{}'.",
					workspaceId, resourceType, resourceSubType, e);
			throw new IllegalArgumentException("Error fetching workspace resources: " + e.getMessage(), e);
		}
	}

	/**
	 * Returns per-user model usage aggregates for an engine.
	 *
	 * @param agentId   engine identifier
	 * @param startDate optional inclusive start date (nullable)
	 * @param endDate   optional inclusive end date (nullable)
	 * @return per-user usage rows
	 */
	public static List<Map<String, Object>> getModelInferenceUserReport(String agentId, String startDate,
			String endDate) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();

		// SELECT fields
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_NAME", "user"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_ID", "user_id"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_TYPE", "user_type"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				MESSAGE_TABLE_NAME + "MESSAGE_ID", "messages"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "tokens"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.AVERAGE_2,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "avg_tokens"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX,
				MESSAGE_TABLE_NAME + "DATE_CREATED", "last_utilized_date"));

		// WHERE AGENT_ID = ? and date filter
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", agentId));

		if (startDate != null && endDate != null) {
			addStartDateEndDateFilter(qs, startDate, endDate);
		}

		// GROUP BY userName, userId and userType
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_NAME"));
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_ID"));
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_TYPE"));
		qs.addOrderBy("last_utilized_date", "DESC");

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Returns per-project model usage aggregates for an engine.
	 *
	 * @param agentId   engine identifier
	 * @param startDate optional inclusive start date (nullable)
	 * @param endDate   optional inclusive end date (nullable)
	 * @return per-project usage rows
	 */
	public static List<Map<String, Object>> getModelInferenceAppReport(String agentId, String startDate,
			String endDate) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// SELECT fields
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_NAME", "project_name"));
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_ID", "project_id"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				MESSAGE_TABLE_NAME + "MESSAGE_ID", "messages"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "tokens"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.AVERAGE_2,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "avg_tokens"));

		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX,
				MESSAGE_TABLE_NAME + "DATE_CREATED", "last_utilized_date"));

		// JOIN MESSAGE.ROOM_ID = ROOM.ROOM_ID
		qs.addRelation(MESSAGE_TABLE_NAME + "ROOM_ID", ROOM_TABLE_NAME + "ROOM_ID", "left.join");

		// Filter on AGENT_ID
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", agentId));

		if (startDate != null && endDate != null) {
			addStartDateEndDateFilter(qs, startDate, endDate);
		}

		// GROUP BY project name + id
		qs.addGroupBy(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_NAME"));
		qs.addGroupBy(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_ID"));
		qs.addOrderBy("last_utilized_date", "DESC");

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Get user model usage per specific engines
	 *
	 * @param user      The user to get usage for
	 * @param engineIds List of engine IDs to filter by
	 * @param startDate Optional start date (format: YYYY-MM-DD)
	 * @param endDate   Optional end date (format: YYYY-MM-DD)
	 * @return List of maps containing usage data per engine
	 */
	public static List<Map<String, Object>> getUserModelUsagePerEngine(User user, List<String> engineIds,
			String startDate, String endDate) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();

		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "AGENT_ID", "ENGINE_ID"));

		// INPUT_TOKENS / RESPONSE_TOKENS: derived from MESSAGE_TOKENS via CASE so that
		// records written before per-type granular columns existed are still included.
		QueryIfSelector inputIf = QueryIfSelector.makeQueryIfSelector(
				SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "MESSAGE_TYPE", "==", "INPUT"),
				new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_TOKENS"), new QueryConstantSelector(0),
				"INPUT_IF");
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM, inputIf, "INPUT_TOKENS"));

		QueryIfSelector responseIf = QueryIfSelector.makeQueryIfSelector(
				SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "MESSAGE_TYPE", "==", "RESPONSE"),
				new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_TOKENS"), new QueryConstantSelector(0),
				"RESPONSE_IF");
		qs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM, responseIf, "RESPONSE_TOKENS"));

		// TOTAL_TOKENS: sum across all rows covers the full history.
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
				MESSAGE_TABLE_NAME + "MESSAGE_TOKENS", "TOTAL_TOKENS"));

		// Granular token detail columns: only populated for records written after
		// per-type tracking was introduced. Prefixed DETAIL_ so the reactor can nest
		// them into a TOKEN_DETAIL sub-object without conflicting with the
		// INPUT_TOKENS, RESPONSE_TOKENS and TOTAL_TOKENS names above.
		qs.addSelector(
				QueryFunctionSelector.makeCoalesceSelector(
						QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
								MESSAGE_TABLE_NAME + "INPUT_TOKENS", null),
						new QueryConstantSelector(0), "DETAIL_INPUT_TOKENS"));
		qs.addSelector(QueryFunctionSelector.makeCoalesceSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
						MESSAGE_TABLE_NAME + "OUTPUT_TOKENS", null),
				new QueryConstantSelector(0), "DETAIL_OUTPUT_TOKENS"));
		qs.addSelector(QueryFunctionSelector.makeCoalesceSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
						MESSAGE_TABLE_NAME + "CACHE_READ_TOKENS", null),
				new QueryConstantSelector(0), "DETAIL_CACHE_READ_TOKENS"));
		qs.addSelector(QueryFunctionSelector.makeCoalesceSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
						MESSAGE_TABLE_NAME + "CACHE_CREATION_TOKENS", null),
				new QueryConstantSelector(0), "DETAIL_CACHE_CREATION_TOKENS"));
		qs.addSelector(QueryFunctionSelector.makeCoalesceSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM,
						MESSAGE_TABLE_NAME + "THINKING_TOKENS", null),
				new QueryConstantSelector(0), "DETAIL_THINKING_TOKENS"));

		// Count number of requests (INPUT messages only)
		QueryIfSelector requestIf = QueryIfSelector.makeQueryIfSelector(
				SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "MESSAGE_TYPE", "==", "INPUT"),
				new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_ID"), new QueryConstantSelector(null),
				"REQUEST_IF");
		qs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT, requestIf, "TOTAL_REQUESTS"));

		// usage belongs to the primary login, by its id and type
		Pair<String, String> primary = User.getPrimaryUserIdAndTypePair(user);
		qs.addExplicitFilter(
				LoginFilters.belongsToLogin(MESSAGE_TABLE_NAME + "USER_ID", MESSAGE_TABLE_NAME + "USER_TYPE", primary));

		// Filter by engine IDs
		if (engineIds != null && !engineIds.isEmpty()) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", engineIds));
		}

		// Filter by date range if provided; the end date counts in full, so the range
		// ends at the start of the next day
		if (!ValueUtils.isBlank(startDate) && !ValueUtils.isBlank(endDate)) {
			AndQueryFilter andFilters = new AndQueryFilter();
			andFilters.addFilter(
					SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "DATE_CREATED", ">=", startDate.trim()));
			andFilters.addFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "DATE_CREATED", "<",
					LocalDate.parse(endDate.trim()).plusDays(1).toString()));
			qs.addExplicitFilter(andFilters);
		}

		// Group by engine
		qs.addGroupBy(new QueryColumnSelector(MESSAGE_TABLE_NAME + "AGENT_ID"));
		// Order by engine ID
		qs.addOrderBy(MESSAGE_TABLE_NAME + "AGENT_ID", "ASC");

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Returns feedback records for the admin dashboard, joining FEEDBACK with
	 * MESSAGE and ROOM to expose user, project, and agent context.
	 *
	 * @param limit         max rows to return (nullable)
	 * @param offset        rows to skip (nullable)
	 * @param startDate     inclusive lower bound on FEEDBACK_DATE (nullable)
	 * @param endDate       inclusive upper bound on FEEDBACK_DATE (nullable)
	 * @param projectId     filter by project (nullable)
	 * @param userIdAndType filter by user (nullable); a null type matches the id
	 *                      under any login type
	 * @param engineId      filter by agent/engine (nullable)
	 * @return list of feedback record maps
	 */
	public static List<Map<String, Object>> getFeedbackForAdmin(String limit, String offset, String startDate,
			String endDate, String projectId, Pair<String, String> userIdAndType, String engineId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();

		// Feedback columns
		qs.addSelector(new QueryColumnSelector(FEEDBACK_TABLE_NAME + "MESSAGE_ID"));
		qs.addSelector(new QueryColumnSelector(FEEDBACK_TABLE_NAME + "MESSAGE_TYPE"));
		qs.addSelector(new QueryColumnSelector(FEEDBACK_TABLE_NAME + "FEEDBACK_TEXT"));
		qs.addSelector(new QueryColumnSelector(FEEDBACK_TABLE_NAME + "FEEDBACK_DATE"));
		qs.addSelector(new QueryColumnSelector(FEEDBACK_TABLE_NAME + "RATING"));

		// Message columns for context
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_ID"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_TYPE"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "USER_NAME"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "AGENT_ID"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "DATE_CREATED"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_DATA"));
		qs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "TRANSACTION_ID"));

		// Room columns for project context
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_ID"));
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "PROJECT_NAME"));
		qs.addSelector(new QueryColumnSelector(ROOM_TABLE_NAME + "WORKSPACE_ID"));

		// Join FEEDBACK -> MESSAGE on MESSAGE_ID
		qs.addRelation(FEEDBACK_TABLE_NAME + "MESSAGE_ID", MESSAGE_TABLE_NAME + "MESSAGE_ID", "inner.join");
		// Join MESSAGE -> ROOM on ROOM_ID
		qs.addRelation(MESSAGE_TABLE_NAME + "ROOM_ID", ROOM_TABLE_NAME + "ROOM_ID", "left.join");

		// Optional filters
		if (!ValueUtils.isBlank(projectId)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(ROOM_TABLE_NAME + "PROJECT_ID", "==", projectId));
		}
		if (userIdAndType != null && !ValueUtils.isBlank(userIdAndType.getValue0())) {
			qs.addExplicitFilter(LoginFilters.belongsToLogin(MESSAGE_TABLE_NAME + "USER_ID",
					MESSAGE_TABLE_NAME + "USER_TYPE", userIdAndType));
		}
		if (!ValueUtils.isBlank(engineId)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", engineId));
		}

		// Date range filter on FEEDBACK_DATE
		addFeedbackDateFilter(qs, startDate, endDate);

		// Default sort by FEEDBACK_DATE descending
		qs.addOrderBy(FEEDBACK_TABLE_NAME + "FEEDBACK_DATE", "DESC");

		addLimitAndOffSet(qs, limit, offset);
		List<Map<String, Object>> feedbackList = QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);

		// Ensure WORKSPACE_ID is always present in the payload (serializer drops nulls)
		for (Map<String, Object> row : feedbackList) {
			if (row.get("WORKSPACE_ID") == null) {
				row.put("WORKSPACE_ID", "");
			}
		}

		attachInputPromptsByTransactionId(modelInferenceLogsDb, feedbackList);
		return feedbackList;
	}

	/**
	 * For each feedback row in {@code feedbackList}, looks up the paired INPUT
	 * message (same TRANSACTION_ID) and stamps its MESSAGE_DATA onto the row under
	 * the {@code PROMPT} key. Rows without a matching INPUT row get a null PROMPT.
	 */
	private static void attachInputPromptsByTransactionId(IRDBMSEngine modelInferenceLogsDb,
			List<Map<String, Object>> feedbackList) {
		if (feedbackList == null || feedbackList.isEmpty()) {
			return;
		}

		Set<String> transactionIds = new HashSet<>();
		for (Map<String, Object> row : feedbackList) {
			Object txId = row.get("TRANSACTION_ID");
			if (txId != null) {
				transactionIds.add(txId.toString());
			}
		}
		if (transactionIds.isEmpty()) {
			for (Map<String, Object> row : feedbackList) {
				row.put("PROMPT", null);
			}
			return;
		}

		SelectQueryStruct inputQs = new SelectQueryStruct();
		inputQs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "TRANSACTION_ID"));
		inputQs.addSelector(new QueryColumnSelector(MESSAGE_TABLE_NAME + "MESSAGE_DATA"));
		inputQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "TRANSACTION_ID", "==",
				new ArrayList<>(transactionIds)));
		inputQs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "MESSAGE_TYPE", "==", "INPUT"));

		List<Map<String, Object>> inputRows = QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, inputQs);
		Map<String, Object> txIdToInputData = new HashMap<>();
		for (Map<String, Object> inputRow : inputRows) {
			Object txId = inputRow.get("TRANSACTION_ID");
			if (txId != null) {
				txIdToInputData.put(txId.toString(), inputRow.get("MESSAGE_DATA"));
			}
		}

		for (Map<String, Object> row : feedbackList) {
			Object txId = row.get("TRANSACTION_ID");
			row.put("PROMPT", txId == null ? null : txIdToInputData.get(txId.toString()));
		}
	}

	/**
	 * Returns aggregate feedback counts for the admin dashboard: total, positive,
	 * and negative counts, optionally grouped/filtered by project, user, engine, or
	 * date range.
	 *
	 * @param startDate     inclusive lower bound on FEEDBACK_DATE (nullable)
	 * @param endDate       inclusive upper bound on FEEDBACK_DATE (nullable)
	 * @param projectId     filter by project (nullable)
	 * @param userIdAndType filter by user (nullable); a null type matches the id
	 *                      under any login type
	 * @param engineId      filter by agent/engine (nullable)
	 * @return list of count maps with TOTAL_FEEDBACK, POSITIVE_FEEDBACK,
	 *         NEGATIVE_FEEDBACK
	 */
	public static List<Map<String, Object>> getFeedbackCountForAdmin(String startDate, String endDate, String projectId,
			Pair<String, String> userIdAndType, String engineId) {
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		SelectQueryStruct qs = new SelectQueryStruct();

		// Total feedback count
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				FEEDBACK_TABLE_NAME + "MESSAGE_ID", "TOTAL_FEEDBACK"));

		// Positive feedback count: SUM(CASE WHEN RATING = true THEN 1 ELSE 0 END)
		QueryIfSelector positiveIf = new QueryIfSelector();
		positiveIf.setCondition(SimpleQueryFilter.makeColToValFilter(FEEDBACK_TABLE_NAME + "RATING", "==", true));
		positiveIf.setPrecedent(new QueryConstantSelector(1));
		positiveIf.setAntecedent(new QueryConstantSelector(0));

		qs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM, positiveIf, "POSITIVE_FEEDBACK"));

		// Negative feedback count: SUM(CASE WHEN RATING = false THEN 1 ELSE 0 END)
		QueryIfSelector negativeIf = new QueryIfSelector();
		negativeIf.setCondition(SimpleQueryFilter.makeColToValFilter(FEEDBACK_TABLE_NAME + "RATING", "==", false));
		negativeIf.setPrecedent(new QueryConstantSelector(1));
		negativeIf.setAntecedent(new QueryConstantSelector(0));

		qs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.SUM, negativeIf, "NEGATIVE_FEEDBACK"));

		// Join FEEDBACK -> MESSAGE on MESSAGE_ID
		qs.addRelation(FEEDBACK_TABLE_NAME + "MESSAGE_ID", MESSAGE_TABLE_NAME + "MESSAGE_ID", "inner.join");
		// Join MESSAGE -> ROOM on ROOM_ID
		qs.addRelation(MESSAGE_TABLE_NAME + "ROOM_ID", ROOM_TABLE_NAME + "ROOM_ID", "left.join");

		// Optional filters
		if (!ValueUtils.isBlank(projectId)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(ROOM_TABLE_NAME + "PROJECT_ID", "==", projectId));
		}
		if (userIdAndType != null && !ValueUtils.isBlank(userIdAndType.getValue0())) {
			qs.addExplicitFilter(LoginFilters.belongsToLogin(MESSAGE_TABLE_NAME + "USER_ID",
					MESSAGE_TABLE_NAME + "USER_TYPE", userIdAndType));
		}
		if (!ValueUtils.isBlank(engineId)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(MESSAGE_TABLE_NAME + "AGENT_ID", "==", engineId));
		}

		// Date range filter on FEEDBACK_DATE
		addFeedbackDateFilter(qs, startDate, endDate);

		return QueryExecutionUtility.flushRsToMap(modelInferenceLogsDb, qs);
	}

	/**
	 * Adds a date range filter on FEEDBACK__FEEDBACK_DATE, comparing only the date
	 * portion (time is stripped via CAST). Both bounds are inclusive.
	 *
	 * @param qs        the query struct to modify
	 * @param startDate inclusive lower bound (nullable)
	 * @param endDate   inclusive upper bound (nullable)
	 */
	private static void addFeedbackDateFilter(SelectQueryStruct qs, String startDate, String endDate) {
		boolean hasStart = !ValueUtils.isBlank(startDate);
		boolean hasEnd = !ValueUtils.isBlank(endDate);
		if (!hasStart && !hasEnd) {
			return;
		}
		if (hasStart ^ hasEnd) {
			throw new IllegalArgumentException(
					"Both startDate and endDate must be provided for the feedback date filter");
		}

		// Build a CAST(FEEDBACK.FEEDBACK_DATE AS DATE) selector so we compare
		// only the date portion, making both start and end fully inclusive.
		QueryFunctionSelector castSelector = new QueryFunctionSelector();
		castSelector.setFunction(QueryFunctionHelper.CAST);
		castSelector.addInnerSelector(new QueryColumnSelector(FEEDBACK_TABLE_NAME + "FEEDBACK_DATE"));
		castSelector.setDataType("DATE");

		AndQueryFilter andFilters = new AndQueryFilter();
		andFilters.addFilter(
				SimpleQueryFilter.makeColToValFilter(castSelector, ">=", startDate, PixelDataType.CONST_STRING));
		andFilters.addFilter(
				SimpleQueryFilter.makeColToValFilter(castSelector, "<=", endDate, PixelDataType.CONST_STRING));
		qs.addExplicitFilter(andFilters);
	}

	// ============================================================
	// Skills
	//
	// A skill is a Project of type SKILL; the Project owns content (SKILL.md
	// under version/assets/skill/), versioning (git in version/), and
	// permissions. WORKSPACE_RESOURCE__ rows with RESOURCE_TYPE='SKILL' attach
	// skills to workspaces, mirrored into CONFIG_JSON.skills[].
	// ============================================================

	/**
	 * Detaches a skill project from every workspace that references it: deletes the
	 * WORKSPACE_RESOURCE__ rows (RESOURCE_TYPE='SKILL') and scrubs the matching
	 * {@code CONFIG_JSON.skills[]} mirror entry in each affected workspace. Does
	 * NOT delete the underlying Project - callers (typically the project-delete
	 * path) own that.
	 *
	 * <p>
	 * Attach writes the WORKSPACE_RESOURCE row AND the CONFIG_JSON.skills[] mirror
	 * (see {@link #attachSkillToWorkspace(String, String, String)}); delete must
	 * clear BOTH. Skipping the mirror leaves a dangling skill id that
	 * {@code AgentConfigLoader.resolveSkills} still returns, so the run-time
	 * {@code SkillStager} fails it every run.
	 *
	 * <p>
	 * The referencing workspaces are read, the rows deleted and each workspace's
	 * mirror scrubbed in one write, as
	 * {@link #configWithoutSkill(JSONObject, String)} describes. A config that
	 * cannot be parsed is left as it is.
	 *
	 * @param projectId skill project identifier
	 * @throws IllegalArgumentException if the write fails; nothing is changed
	 */
	public static void detachSkillFromAllWorkspaces(String projectId) {
		if (!SystemEngineRegistry.isModelInferenceLogsDbLoaded()) {
			classLogger.warn("Model inference logs db is not loaded; skipping workspace scrub for skill '{}'",
					projectId);
			return;
		}
		IRDBMSEngine modelInferenceLogsDb = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			QueryExecutionUtility.write(modelInferenceLogsDb, connection -> {
				List<String> workspaceIds = QueryExecutionUtility.queryList(connection,
						"SELECT DISTINCT WORKSPACE_ID FROM WORKSPACE_RESOURCE WHERE RESOURCE_TYPE = ? AND RESOURCE_ID = ?",
						ps -> {
							ps.setString(1, SKILL_RESOURCE_TYPE);
							ps.setString(2, projectId);
						}, rs -> rs.getString(1));
				QueryExecutionUtility.executeUpdate(connection,
						"DELETE FROM WORKSPACE_RESOURCE WHERE RESOURCE_TYPE = ? AND RESOURCE_ID = ?", ps -> {
							ps.setString(1, SKILL_RESOURCE_TYPE);
							ps.setString(2, projectId);
						});
				for (String workspaceId : workspaceIds) {
					if (!ValueUtils.isBlank(workspaceId)) {
						changeWorkspaceConfigJson(connection, modelInferenceLogsDb.getQueryUtil(), workspaceId,
								cfg -> configWithoutSkill(cfg, projectId));
					}
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to detach skill '{}' from workspaces.", projectId, e);
			throw new IllegalArgumentException("Error detaching skill from workspaces: " + e.getMessage(), e);
		}
	}

}
