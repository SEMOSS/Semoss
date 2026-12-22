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
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.RowsWithNoLoginTypeMigration;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Fills the model inference logs rows stored by releases from before their id
 * and login type columns:
 * <ul>
 * <li>ROOM_ID and MODEL_ID, when the schema sync adds them to an existing ROOM
 * or MESSAGE table, take the values of INSIGHT_ID and AGENT_ID, and the
 * INSIGHT_ID constraints of ROOM and MESSAGE are dropped, in the sync's own
 * stage before startup serves requests
 * ({@link #moveToIdColumns(Connection, MissingIdColumns)}). The stage commits
 * the added columns with their values, so a start that fails to fill them
 * leaves the columns for the next start to add and fill.</li>
 * <li>The rows that store a user id with no login type get one, on a virtual
 * thread that starts once startup has created the tables and indexes, so
 * startup does not wait for it. A room takes the type its own model calls, or
 * else its own agent runs, were logged with when they agree on one, and an
 * agent run action its run's type when the run's owner decides it. The rest of
 * ROOM, AGENT_RUN, AGENT_RUN_ACTION, WORKSPACE, AGENT and then MESSAGE take the
 * type of their id's oldest login, one user at a time
 * ({@link RowsWithNoLoginTypeMigration#fillWhileServing}). Each MESSAGE row
 * typed is marked LOGGED_BEFORE_COST, since it was logged before calls recorded
 * their cost.</li>
 * </ul>
 * Reads match a stored user by id and login type, so a row is found by its
 * owner once it has its type. The login type fills run on every start and
 * change only the rows with no type, so servers that start together, and a
 * later start after a stop, finish the rows left.
 *
 * @deprecated 2026-12-09. Serves databases started on releases from before
 *             ROOM_ID, MODEL_ID and the login type columns. Remove it, with its
 *             calls in
 *             {@link ModelInferenceLogsUtils#initModelInferenceLogsDatabase()},
 *             once no such database is left.
 */
@Deprecated
final class ModelInferenceLogsIdColumnsAndLoginTypeMigration {

	private static final Logger classLogger = LogManager
			.getLogger(ModelInferenceLogsIdColumnsAndLoginTypeMigration.class);

	private static final String THREAD_NAME = "model-inference-logs-login-type-migration";

	// A room with no login type takes the one its own model calls, or its own agent
	// runs, were logged with, when they agree on one
	private static final String FILL_ROOM_TYPES_FROM_MESSAGES = fillTypeFromRows("ROOM", "MESSAGE",
			"s.ROOM_ID = ROOM.ROOM_ID AND s.USER_ID = ROOM.USER_ID");
	private static final String FILL_ROOM_TYPES_FROM_RUNS = fillTypeFromRows("ROOM", "AGENT_RUN",
			"s.ROOM_ID = ROOM.ROOM_ID AND s.USER_ID = ROOM.USER_ID");
	// An action the run's owner decides takes the run's login type
	private static final String FILL_ACTION_TYPES_FROM_RUNS = fillTypeFromRows("AGENT_RUN_ACTION", "AGENT_RUN",
			"s.RUN_ID = AGENT_RUN_ACTION.RUN_ID AND s.USER_ID = AGENT_RUN_ACTION.USER_ID");

	// The tables that store a user id beside its login type, given the type of the
	// id's oldest login when they have none, in this order. MESSAGE, the largest,
	// is last, and each of its rows typed is marked LOGGED_BEFORE_COST
	private static final List<UserColumns> USER_COLUMNS = List.of(
			new UserColumns("ROOM", "USER_ID", "USER_TYPE", "ROOM_ID", null),
			new UserColumns("AGENT_RUN", "USER_ID", "USER_TYPE", "RUN_ID", null),
			new UserColumns("AGENT_RUN_ACTION", "USER_ID", "USER_TYPE", "ACTION_ID", null),
			new UserColumns("WORKSPACE", "OWNER", "OWNER_TYPE", "WORKSPACE_ID", null),
			new UserColumns("AGENT", "AUTHOR", "AUTHOR_TYPE", "AGENT_ID", null),
			new UserColumns("MESSAGE", "USER_ID", "USER_TYPE", "MESSAGE_ID", "LOGGED_BEFORE_COST"));

	/**
	 * Which of ROOM_ID and MODEL_ID an existing ROOM or MESSAGE table lacks before
	 * the schema sync, which adds them.
	 *
	 * @param roomId  whether ROOM or MESSAGE lacks ROOM_ID
	 * @param modelId whether ROOM or MESSAGE lacks MODEL_ID
	 */
	record MissingIdColumns(boolean roomId, boolean modelId) {
	}

	/**
	 * A table that stores a user id beside its login type, as
	 * {@link RowsWithNoLoginTypeMigration#fillWhileServing} types it.
	 *
	 * @param table      the table
	 * @param idColumn   the user id column
	 * @param typeColumn the login type column
	 * @param keyColumn  the column that names one row, so a user's rows are typed a
	 *                   part at a time
	 * @param markColumn the boolean column set to true on each row typed, or null
	 *                   for none
	 */
	private record UserColumns(String table, String idColumn, String typeColumn, String keyColumn, String markColumn) {
	}

	private ModelInferenceLogsIdColumnsAndLoginTypeMigration() {

	}

	/**
	 * Reads which of ROOM_ID and MODEL_ID an existing ROOM or MESSAGE table lacks.
	 * Startup reads it before the schema sync, which adds each declared column an
	 * existing table lacks, so a column missing here is one the sync adds.
	 *
	 * @param engine the model inference logs database
	 * @return the id columns the sync adds
	 * @throws Exception when the tables cannot be read
	 */
	@Deprecated
	static MissingIdColumns findMissingIdColumns(IRDBMSEngine engine) throws Exception {
		return QueryExecutionUtility.read(engine,
				conn -> new MissingIdColumns(
						existingTableLacksColumn(engine, conn, "ROOM", "ROOM_ID")
								|| existingTableLacksColumn(engine, conn, "MESSAGE", "ROOM_ID"),
						existingTableLacksColumn(engine, conn, "ROOM", "MODEL_ID")
								|| existingTableLacksColumn(engine, conn, "MESSAGE", "MODEL_ID")));
	}

	/**
	 * Moves ROOM and MESSAGE to the ROOM_ID and MODEL_ID columns the schema sync
	 * adds, on the connection of the sync's stage, before startup serves requests.
	 * When the sync adds ROOM_ID, the INSIGHT_ID constraints of ROOM and MESSAGE
	 * are dropped and ROOM_ID is filled from INSIGHT_ID; when it adds MODEL_ID,
	 * MODEL_ID is filled from AGENT_ID. The stage commits the added columns with
	 * their values, so a fill that fails is thrown to the stage, which rolls the
	 * added columns back with it, and the next start finds them missing and moves
	 * the rows again. A database that commits each schema change as it runs, such
	 * as H2, keeps the added columns when the fill fails.
	 *
	 * @param conn    the connection whose transaction the stage owns
	 * @param missing the id columns the sync adds
	 * @throws SQLException when a fill fails
	 */
	@Deprecated
	static void moveToIdColumns(Connection conn, MissingIdColumns missing) throws SQLException {
		if (missing.roomId()) {
			dropInsightIdConstraints(conn);
			fillFromColumn(conn, "ROOM_ID", "INSIGHT_ID");
		}
		if (missing.modelId()) {
			fillFromColumn(conn, "MODEL_ID", "AGENT_ID");
		}
	}

	/**
	 * Drops the INSIGHT_ID constraints of ROOM and MESSAGE. A drop that fails, such
	 * as one of a constraint that does not exist, is undone alone, so the stage's
	 * transaction goes on.
	 *
	 * @param conn the connection whose transaction the stage owns
	 */
	private static void dropInsightIdConstraints(Connection conn) {
		String dropMessageFK = "ALTER TABLE MESSAGE DROP CONSTRAINT MESSAGE_INSIGHT_ID_ROOM_INSIGHT_ID_KEY";
		String dropRoomPK = "ALTER TABLE ROOM DROP CONSTRAINT ROOM_KEY";
		try {
			QueryExecutionUtility.runUndoingOnFailure(conn, c -> executeSql(c, dropMessageFK));
		} catch (Exception ex) {
			classLogger.warn("Tried to drop MESSAGE_INSIGHT_ID_ROOM_INSIGHT_ID_KEY but it probably does not exist", ex);
		}
		try {
			QueryExecutionUtility.runUndoingOnFailure(conn, c -> executeSql(c, dropRoomPK));
		} catch (Exception ex) {
			classLogger.warn("Tried to drop ROOM_KEY but it probably does not exist", ex);
		}
	}

	/**
	 * Gives the rows stored with no login type their type
	 * ({@link #run(IRDBMSEngine)}) on a virtual thread of its own, so startup does
	 * not wait for it. Startup calls it once it has created the tables and indexes:
	 * a fill holds locks on the rows it changes until it commits, and an index
	 * created on the same table would wait for them.
	 *
	 * @param engine the model inference logs database
	 */
	@Deprecated
	static void startInBackground(IRDBMSEngine engine) {
		Thread.ofVirtual().name(THREAD_NAME).start(() -> run(engine));
	}

	/**
	 * Gives the rows stored with no login type their type
	 * ({@link #fillLoginTypes(IRDBMSEngine)}), logging when it starts and ends.
	 *
	 * @param engine the model inference logs database
	 */
	@Deprecated
	static void run(IRDBMSEngine engine) {
		classLogger.info("Filling the login types of the model inference logs rows stored without one");
		fillLoginTypes(engine);
		classLogger.info("Filled the login types of the model inference logs rows stored without one");
	}

	/**
	 * Gives the rows that store a user id with no login type their type. A room
	 * takes the type its own model calls, or else its own agent runs, were logged
	 * with when they agree on one, and an action its run's type when the run's
	 * owner decides it, in one write. The rest take the type of their id's oldest
	 * login, one user at a time in commits of a few hundred rows
	 * ({@link RowsWithNoLoginTypeMigration#fillWhileServing}); rows of an id with
	 * no login keep none. A failure is logged, and the next start tries again.
	 *
	 * @param engine the model inference logs database
	 */
	@Deprecated
	static void fillLoginTypes(IRDBMSEngine engine) {
		try {
			int[] counts = runInOneCommit(engine, FILL_ROOM_TYPES_FROM_MESSAGES, FILL_ROOM_TYPES_FROM_RUNS,
					FILL_ACTION_TYPES_FROM_RUNS);
			if (counts[0] + counts[1] + counts[2] > 0) {
				classLogger.info(
						"Gave {} ROOM rows the login type of their model calls, {} the login type of their "
								+ "agent runs, and {} AGENT_RUN_ACTION rows the login type of their run",
						counts[0], counts[1], counts[2]);
			}
		} catch (Exception e) {
			classLogger.warn("Unable to give rooms and agent run actions the login type of their own rows", e);
		}
		for (UserColumns columns : USER_COLUMNS) {
			RowsWithNoLoginTypeMigration.fillWhileServing(engine, columns.table(), columns.idColumn(),
					columns.typeColumn(), columns.keyColumn(), columns.markColumn());
		}
	}

	/**
	 * The update that gives each row of a table with no login type the type that
	 * its matching rows in another table were stored with, when those rows have
	 * exactly one type.
	 *
	 * @param target the table to fill, with USER_TYPE beside USER_ID
	 * @param source the table to read the type from, aliased s, with USER_TYPE
	 * @param match  the condition that a source row matches the target row
	 * @return the update statement
	 */
	private static String fillTypeFromRows(String target, String source, String match) {
		String typedSourceRows = " FROM " + source + " s WHERE " + match
				+ " AND s.USER_TYPE IS NOT NULL AND s.USER_TYPE <> '')";
		return "UPDATE " + target + " SET USER_TYPE = (SELECT MIN(s.USER_TYPE)" + typedSourceRows
				+ " WHERE USER_TYPE IS NULL AND (SELECT COUNT(DISTINCT s.USER_TYPE)" + typedSourceRows + " = 1";
	}

	/**
	 * Fills an id column of ROOM and MESSAGE from the column it replaces, on the
	 * stage's connection, which commits the fill with the rest of the stage.
	 *
	 * @param conn   the connection whose transaction the stage owns
	 * @param column the id column the sync added, such as ROOM_ID
	 * @param source the column it replaces, such as INSIGHT_ID
	 * @throws SQLException when an update fails
	 */
	private static void fillFromColumn(Connection conn, String column, String source) throws SQLException {
		String emptyRows = " WHERE " + column + " IS NULL OR " + column + " = ''";
		try (Statement stmt = conn.createStatement()) {
			int rooms = stmt.executeUpdate("UPDATE ROOM SET " + column + " = " + source + emptyRows);
			int messages = stmt.executeUpdate("UPDATE MESSAGE SET " + column + " = " + source + emptyRows);
			classLogger.info("Filled {} from {} on {} ROOM rows and {} MESSAGE rows", column, source, rooms, messages);
		}
	}

	/**
	 * Runs updates in order, in one write.
	 *
	 * @param engine  the model inference logs database
	 * @param updates the update statements
	 * @return the update count of each statement, in order
	 * @throws Exception if a statement fails; every update is rolled back
	 */
	private static int[] runInOneCommit(IRDBMSEngine engine, String... updates) throws Exception {
		return QueryExecutionUtility.write(engine, connection -> {
			int[] counts = new int[updates.length];
			try (Statement stmt = connection.createStatement()) {
				for (int i = 0; i < updates.length; i++) {
					counts[i] = stmt.executeUpdate(updates[i]);
				}
			}
			return counts;
		});
	}

	/**
	 * Whether a table that exists lacks a column, as the database lists the table's
	 * columns. A table that does not exist yet does not count, since the sync
	 * creates it with every column, and neither does a table whose columns cannot
	 * be read, which the database lists as none.
	 *
	 * @param engine the model inference logs database
	 * @param conn   database connection
	 * @param table  the table
	 * @param column the column, upper case
	 * @return true when the table exists, its columns were read, and the column is
	 *         not among them
	 */
	private static boolean existingTableLacksColumn(IRDBMSEngine engine, Connection conn, String table, String column) {
		AbstractSqlQueryUtil queryUtil = engine.getQueryUtil();
		String database = engine.getDatabase();
		String schema = engine.getSchema();
		if (!queryUtil.tableExists(conn, table, database, schema)) {
			return false;
		}
		// the query util lists the column names upper case
		List<String> columns = queryUtil.getTableColumns(conn, table, database, schema);
		return !columns.isEmpty() && !columns.contains(column);
	}

	/**
	 * Executes a single SQL statement.
	 *
	 * @param conn database connection
	 * @param sql  SQL statement to execute
	 * @throws SQLException if execution fails
	 */
	private static void executeSql(Connection conn, String sql) throws SQLException {
		try (Statement stmt = conn.createStatement()) {
			classLogger.info("Running sql {}", sql);
			stmt.execute(sql);
		}
	}
}
