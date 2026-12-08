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
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * The start up stages that ready a model inference logs database for the
 * WORKSPACE and WORKSPACE_RESOURCE unique keys
 * {@link ModelInferenceLogsOwlCreator} declares, added on 2026-12-08 with those
 * keys. A database started on an earlier release can hold rows the keys refuse,
 * and a unique index is not created over them. The stages run after the plain
 * indexes, in this order:
 * <ul>
 * <li>{@link #removeKeylessRows()} deletes the WORKSPACE rows with no
 * WORKSPACE_ID, which no read can open, and the WORKSPACE_RESOURCE rows with no
 * WORKSPACE_ID, RESOURCE_ID or RESOURCE_TYPE, which belong to no agent, name
 * nothing, or match no read by type. SQL Server, and Oracle for a key of
 * several columns, refuse a second row with the same null key, so two such rows
 * would keep the keys from being created.</li>
 * <li>{@link #removeDuplicates(IRDBMSEngine)}: of a WORKSPACE_ID's rows, the
 * one updated last is kept. Every row of the id is deleted and that row is
 * inserted back, since the rows have no other column that tells them apart. Of
 * the rows of one WORKSPACE_ID, RESOURCE_ID and RESOURCE_TYPE, the one with the
 * lowest WORKSPACE_RESOURCE_ID is kept.</li>
 * <li>The unique indexes are created.</li>
 * <li>{@link #dropWorkspaceIdIndex(IRDBMSEngine)} drops the plain WORKSPACE_ID
 * index, since WORKSPACE_WORKSPACE_ID_UNIQUE serves the same lookups.</li>
 * </ul>
 * Each deletion and removal is logged.
 *
 * @deprecated Added 2026-12-08. Release from before this unique keys commit may
 *             hold duplicate rows.
 */
@Deprecated
final class WorkspaceUniqueKeyMigration {

	private static final Logger classLogger = LogManager.getLogger(WorkspaceUniqueKeyMigration.class);

	// the plain WORKSPACE_ID index, whose lookups
	// WORKSPACE_WORKSPACE_ID_UNIQUE serves
	private static final String WORKSPACE_ID_INDEX = "WORKSPACE_WORKSPACE_ID_INDEX";

	/**
	 * One stored WORKSPACE row, every column but WORKSPACE_ID, read to keep one row
	 * of a WORKSPACE_ID that has several.
	 *
	 * @param name         NAME
	 * @param description  DESCRIPTION
	 * @param systemPrompt SYSTEM_PROMPT
	 * @param configJson   CONFIG_JSON
	 * @param owner        OWNER
	 * @param ownerType    OWNER_TYPE
	 * @param active       IS_ACTIVE, or null when the row has none
	 * @param dateCreated  DATE_CREATED
	 * @param dateUpdated  DATE_UPDATED
	 */
	private record StoredWorkspace(String name, String description, String systemPrompt, String configJson,
			String owner, String ownerType, Boolean active, Timestamp dateCreated, Timestamp dateUpdated) {
	}

	/**
	 * A resource a workspace has more than one WORKSPACE_RESOURCE row for, and the
	 * row that is kept.
	 *
	 * @param workspaceId  WORKSPACE_ID
	 * @param resourceId   RESOURCE_ID
	 * @param resourceType RESOURCE_TYPE
	 * @param keptRowId    the lowest WORKSPACE_RESOURCE_ID of its rows
	 */
	private record DuplicateResource(String workspaceId, String resourceId, String resourceType, String keptRowId) {
	}

	private WorkspaceUniqueKeyMigration() {
	}

	/**
	 * The stage that deletes the WORKSPACE and WORKSPACE_RESOURCE rows with a null
	 * key column, as the class describes.
	 *
	 * @return the stage, to run before the unique indexes are created
	 */
	@Deprecated
	static JdbcStage removeKeylessRows() {
		return new JdbcStage("keyless workspaces",
				"Deleting the WORKSPACE and WORKSPACE_RESOURCE rows with a null key column", conn -> {
					int workspaces = QueryExecutionUtility.executeUpdate(conn,
							"DELETE FROM WORKSPACE WHERE WORKSPACE_ID IS NULL", QueryExecutionUtility.NO_PARAMETERS);
					int resources = QueryExecutionUtility.executeUpdate(conn,
							"DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID IS NULL OR RESOURCE_ID IS NULL OR RESOURCE_TYPE IS NULL",
							QueryExecutionUtility.NO_PARAMETERS);
					if (workspaces > 0) {
						classLogger.info("Deleted {} WORKSPACE rows with no WORKSPACE_ID", workspaces);
					}
					if (resources > 0) {
						classLogger.info(
								"Deleted {} WORKSPACE_RESOURCE rows with no WORKSPACE_ID, RESOURCE_ID or RESOURCE_TYPE",
								resources);
					}
				});
	}

	/**
	 * The stage that removes the duplicate WORKSPACE and WORKSPACE_RESOURCE rows,
	 * as the class describes.
	 *
	 * @param engine the model inference logs database
	 * @return the stage, to run before the unique indexes are created
	 */
	@Deprecated
	static JdbcStage removeDuplicates(IRDBMSEngine engine) {
		return new JdbcStage("duplicate workspaces", "Removing the duplicate WORKSPACE and WORKSPACE_RESOURCE rows",
				conn -> {
					removeDuplicateWorkspaces(conn, engine.getQueryUtil());
					removeDuplicateResources(conn);
				});
	}

	/**
	 * The stage that drops the plain WORKSPACE_ID index when it exists.
	 *
	 * @param engine the model inference logs database
	 * @return the stage, to run after the unique indexes are created
	 */
	@Deprecated
	static JdbcStage dropWorkspaceIdIndex(IRDBMSEngine engine) {
		return new JdbcStage("plain workspace index",
				"Dropping " + WORKSPACE_ID_INDEX + ", since WORKSPACE_WORKSPACE_ID_UNIQUE serves its lookups",
				conn -> AbstractOwlCreator.dropIndexIfExists(engine, conn, WORKSPACE_ID_INDEX, "WORKSPACE"));
	}

	/**
	 * Keeps the last updated WORKSPACE row of each WORKSPACE_ID that has several,
	 * on the caller's connection.
	 *
	 * @param conn      connection whose transaction the caller owns
	 * @param queryUtil dialect of the model inference logs database
	 * @throws Exception when a statement fails
	 */
	private static void removeDuplicateWorkspaces(Connection conn, AbstractSqlQueryUtil queryUtil) throws Exception {
		List<String> duplicateWorkspaceIds = QueryExecutionUtility.queryList(conn,
				"SELECT WORKSPACE_ID FROM WORKSPACE WHERE WORKSPACE_ID IS NOT NULL GROUP BY WORKSPACE_ID HAVING COUNT(*) > 1",
				QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getString(1));
		for (String workspaceId : duplicateWorkspaceIds) {
			List<StoredWorkspace> rows = QueryExecutionUtility.queryList(conn,
					"SELECT NAME, DESCRIPTION, SYSTEM_PROMPT, CONFIG_JSON, OWNER, OWNER_TYPE, IS_ACTIVE, DATE_CREATED, DATE_UPDATED FROM WORKSPACE WHERE WORKSPACE_ID = ?",
					ps -> ps.setString(1, workspaceId), rs -> {
						// wasNull tells of the last column read, so it is read right after IS_ACTIVE
						boolean active = rs.getBoolean(7);
						Boolean activeOrNull = rs.wasNull() ? null : active;
						return new StoredWorkspace(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
								rs.getString(5), rs.getString(6), activeOrNull, rs.getTimestamp(8), rs.getTimestamp(9));
					});
			// another writer removed the rows since they were counted
			if (rows.isEmpty()) {
				continue;
			}
			// a row with no DATE_UPDATED counts as the oldest
			StoredWorkspace kept = Collections.max(rows,
					Comparator.comparing(row -> row.dateUpdated(), Comparator.nullsFirst(Comparator.naturalOrder())));
			QueryExecutionUtility.executeUpdate(conn, "DELETE FROM WORKSPACE WHERE WORKSPACE_ID = ?",
					ps -> ps.setString(1, workspaceId));
			QueryExecutionUtility.executeUpdate(conn,
					"INSERT INTO WORKSPACE (WORKSPACE_ID, NAME, DESCRIPTION, SYSTEM_PROMPT, CONFIG_JSON, OWNER, OWNER_TYPE, IS_ACTIVE, DATE_CREATED, DATE_UPDATED) VALUES (?,?,?,?,?,?,?,?,?,?)",
					ps -> {
						int index = 1;
						ps.setString(index++, workspaceId);
						queryUtil.setNullableString(ps, index++, kept.name());
						queryUtil.setNullableLargeText(ps, index++, kept.description());
						queryUtil.setNullableLargeText(ps, index++, kept.systemPrompt());
						queryUtil.setNullableLargeText(ps, index++, kept.configJson());
						queryUtil.setNullableString(ps, index++, kept.owner());
						queryUtil.setNullableString(ps, index++, kept.ownerType());
						if (kept.active() == null) {
							ps.setNull(index++, Types.BOOLEAN);
						} else {
							ps.setBoolean(index++, kept.active());
						}
						ps.setTimestamp(index++, kept.dateCreated());
						ps.setTimestamp(index++, kept.dateUpdated());
					});
			classLogger.info("Kept the last updated of the {} WORKSPACE rows of workspace {}", rows.size(),
					workspaceId);
		}
	}

	/**
	 * Keeps the WORKSPACE_RESOURCE row with the lowest WORKSPACE_RESOURCE_ID of
	 * each WORKSPACE_ID, RESOURCE_ID and RESOURCE_TYPE that has several, on the
	 * caller's connection.
	 *
	 * @param conn connection whose transaction the caller owns
	 * @throws Exception when a statement fails
	 */
	private static void removeDuplicateResources(Connection conn) throws Exception {
		List<DuplicateResource> duplicateResources = QueryExecutionUtility.queryList(conn,
				"SELECT WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE, MIN(WORKSPACE_RESOURCE_ID) FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID IS NOT NULL AND RESOURCE_ID IS NOT NULL AND RESOURCE_TYPE IS NOT NULL GROUP BY WORKSPACE_ID, RESOURCE_ID, RESOURCE_TYPE HAVING COUNT(*) > 1",
				QueryExecutionUtility.NO_PARAMETERS,
				rs -> new DuplicateResource(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)));
		if (duplicateResources.isEmpty()) {
			return;
		}
		QueryExecutionUtility.executeBatch(conn,
				"DELETE FROM WORKSPACE_RESOURCE WHERE WORKSPACE_ID = ? AND RESOURCE_ID = ? AND RESOURCE_TYPE = ? AND WORKSPACE_RESOURCE_ID <> ?",
				duplicateResources, (ps, duplicate) -> {
					ps.setString(1, duplicate.workspaceId());
					ps.setString(2, duplicate.resourceId());
					ps.setString(3, duplicate.resourceType());
					ps.setString(4, duplicate.keptRowId());
				});
		for (DuplicateResource duplicate : duplicateResources) {
			classLogger.info("Kept WORKSPACE_RESOURCE row {} of {} {} in workspace {} and removed its duplicates",
					duplicate.keptRowId(), duplicate.resourceType(), duplicate.resourceId(), duplicate.workspaceId());
		}
	}
}
