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
package prerna.notifications;

import java.sql.Connection;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * The start up stages that ready a notification database for the
 * NOTIFICATION_EVENT and NOTIFICATION_USER_STATE unique keys
 * {@link NotificationOwlCreator} declares, added on 2026-12-08 with those keys.
 * A database started on an earlier release can hold rows the keys refuse, and a
 * unique index is not created over them. The stages run after the plain
 * indexes, in this order:
 * <ul>
 * <li>{@link #removeKeylessRows()} deletes the NOTIFICATION_EVENT rows with no
 * NOTIFICATION_ID, which no read or dismiss can name, and the
 * NOTIFICATION_USER_STATE rows with no NOTIFICATION_ID, USER_ID or USER_TYPE,
 * which no read of a login's state matches. SQL Server, and Oracle for a key of
 * several columns, refuse a second row with the same null key, so two such rows
 * would keep the keys from being created.</li>
 * <li>{@link #removeDuplicates(IRDBMSEngine)}: of a NOTIFICATION_ID's rows, the
 * one created first is kept, since a repeated send returns the notification the
 * id already names. Every row of the id is deleted and that row is inserted
 * back, since the rows have no other column that tells them apart. The
 * NOTIFICATION_USER_STATE rows of one notification and login are merged into
 * one, read when any of them is read and dismissed when any of them is
 * dismissed, with the earliest of their times, as the inbox shows them.</li>
 * <li>The unique indexes are created.</li>
 * <li>{@link #dropReplacedIndexes(IRDBMSEngine)} drops the plain
 * NOTIFICATION_EVENT_NOTIFICATION_ID_INDEX and
 * NOTIFICATION_USER_STATE_NOTIFICATION_USER_INDEX, since the unique keys on the
 * same columns serve their lookups.</li>
 * </ul>
 * Each deletion, removal and merge is logged.
 *
 * @deprecated Added 2026-12-08. Release from before this unique keys commit may
 *             hold duplicate rows.
 */
@Deprecated
final class NotificationUniqueKeyMigration {

	private static final Logger classLogger = LogManager.getLogger(NotificationUniqueKeyMigration.class);

	// the plain indexes on the columns of NOTIFICATION_EVENT_NOTIFICATION_ID_UNIQUE
	// and NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE, whose lookups the keys
	// serve
	private static final String NOTIFICATION_ID_INDEX = "NOTIFICATION_EVENT_NOTIFICATION_ID_INDEX";
	private static final String NOTIFICATION_USER_INDEX = "NOTIFICATION_USER_STATE_NOTIFICATION_USER_INDEX";

	/**
	 * One stored NOTIFICATION_EVENT row, every column but NOTIFICATION_ID, read to
	 * keep one row of a NOTIFICATION_ID that has several.
	 *
	 * @param type             TYPE
	 * @param scopeType        SCOPE_TYPE
	 * @param scopeId          SCOPE_ID
	 * @param audienceType     AUDIENCE_TYPE
	 * @param audienceId       AUDIENCE_ID
	 * @param audienceUserType AUDIENCE_USER_TYPE
	 * @param title            TITLE
	 * @param message          MESSAGE
	 * @param priority         PRIORITY
	 * @param displaySurface   DISPLAY_SURFACE
	 * @param sourceType       SOURCE_TYPE
	 * @param sourceId         SOURCE_ID
	 * @param targetType       TARGET_TYPE
	 * @param targetId         TARGET_ID
	 * @param metadataJson     METADATA_JSON
	 * @param createdBy        CREATED_BY
	 * @param createdByType    CREATED_BY_TYPE
	 * @param createdAt        CREATED_AT
	 */
	private record StoredNotification(String type, String scopeType, String scopeId, String audienceType,
			String audienceId, String audienceUserType, String title, String message, String priority,
			String displaySurface, String sourceType, String sourceId, String targetType, String targetId,
			String metadataJson, String createdBy, String createdByType, Timestamp createdAt) {
	}

	/**
	 * A notification and login with more than one NOTIFICATION_USER_STATE row.
	 *
	 * @param notificationId NOTIFICATION_ID
	 * @param userId         USER_ID
	 * @param userType       USER_TYPE
	 */
	private record DuplicateState(String notificationId, String userId, String userType) {
	}

	/**
	 * One stored NOTIFICATION_USER_STATE row, or the row its duplicates merge into.
	 *
	 * @param read        IS_READ
	 * @param readAt      READ_AT
	 * @param dismissed   IS_DISMISSED
	 * @param dismissedAt DISMISSED_AT
	 */
	private record StoredState(boolean read, Timestamp readAt, boolean dismissed, Timestamp dismissedAt) {
	}

	private NotificationUniqueKeyMigration() {
	}

	/**
	 * The stage that deletes the NOTIFICATION_EVENT and NOTIFICATION_USER_STATE
	 * rows with a null key column, as the class describes.
	 *
	 * @return the stage, to run before the unique indexes are created
	 */
	@Deprecated
	static JdbcStage removeKeylessRows() {
		return new JdbcStage("keyless notifications",
				"Deleting the NOTIFICATION_EVENT and NOTIFICATION_USER_STATE rows with a null key column", conn -> {
					int notifications = QueryExecutionUtility.executeUpdate(conn,
							"DELETE FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID IS NULL",
							QueryExecutionUtility.NO_PARAMETERS);
					int states = QueryExecutionUtility.executeUpdate(conn,
							"DELETE FROM NOTIFICATION_USER_STATE WHERE NOTIFICATION_ID IS NULL OR USER_ID IS NULL OR USER_TYPE IS NULL",
							QueryExecutionUtility.NO_PARAMETERS);
					if (notifications > 0) {
						classLogger.info("Deleted {} NOTIFICATION_EVENT rows with no NOTIFICATION_ID", notifications);
					}
					if (states > 0) {
						classLogger.info(
								"Deleted {} NOTIFICATION_USER_STATE rows with no NOTIFICATION_ID, USER_ID or USER_TYPE",
								states);
					}
				});
	}

	/**
	 * The stage that removes the duplicate NOTIFICATION_EVENT rows and merges the
	 * duplicate NOTIFICATION_USER_STATE rows, as the class describes.
	 *
	 * @param engine the notification database
	 * @return the stage, to run before the unique indexes are created
	 */
	@Deprecated
	static JdbcStage removeDuplicates(IRDBMSEngine engine) {
		return new JdbcStage("duplicate notifications",
				"Removing the duplicate NOTIFICATION_EVENT rows and merging the duplicate NOTIFICATION_USER_STATE rows",
				conn -> {
					removeDuplicateNotifications(conn, engine.getQueryUtil());
					mergeDuplicateStates(conn);
				});
	}

	/**
	 * The stage that drops the plain indexes the unique keys replace, when they
	 * exist.
	 *
	 * @param engine the notification database
	 * @return the stage, to run after the unique indexes are created
	 */
	@Deprecated
	static JdbcStage dropReplacedIndexes(IRDBMSEngine engine) {
		return new JdbcStage("plain notification indexes", "Dropping " + NOTIFICATION_ID_INDEX + " and "
				+ NOTIFICATION_USER_INDEX + ", since the unique keys on their columns serve their lookups", conn -> {
					AbstractOwlCreator.dropIndexIfExists(engine, conn, NOTIFICATION_ID_INDEX, "NOTIFICATION_EVENT");
					AbstractOwlCreator.dropIndexIfExists(engine, conn, NOTIFICATION_USER_INDEX,
							"NOTIFICATION_USER_STATE");
				});
	}

	/**
	 * Keeps the first created NOTIFICATION_EVENT row of each NOTIFICATION_ID that
	 * has several, on the caller's connection.
	 *
	 * @param conn      connection whose transaction the caller owns
	 * @param queryUtil dialect of the notification database
	 * @throws Exception when a statement fails
	 */
	private static void removeDuplicateNotifications(Connection conn, AbstractSqlQueryUtil queryUtil) throws Exception {
		List<String> duplicateIds = QueryExecutionUtility.queryList(conn,
				"SELECT NOTIFICATION_ID FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID IS NOT NULL GROUP BY NOTIFICATION_ID HAVING COUNT(*) > 1",
				QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getString(1));
		for (String notificationId : duplicateIds) {
			List<StoredNotification> rows = QueryExecutionUtility.queryList(conn,
					"SELECT TYPE, SCOPE_TYPE, SCOPE_ID, AUDIENCE_TYPE, AUDIENCE_ID, AUDIENCE_USER_TYPE, TITLE, MESSAGE, PRIORITY, DISPLAY_SURFACE, SOURCE_TYPE, SOURCE_ID, TARGET_TYPE, TARGET_ID, METADATA_JSON, CREATED_BY, CREATED_BY_TYPE, CREATED_AT FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID = ?",
					ps -> ps.setString(1, notificationId),
					rs -> new StoredNotification(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
							rs.getString(5), rs.getString(6), rs.getString(7), rs.getString(8), rs.getString(9),
							rs.getString(10), rs.getString(11), rs.getString(12), rs.getString(13), rs.getString(14),
							rs.getString(15), rs.getString(16), rs.getString(17), rs.getTimestamp(18)));
			// another writer removed the rows since they were counted
			if (rows.isEmpty()) {
				continue;
			}
			// a row with no CREATED_AT counts as the newest
			StoredNotification kept = Collections.min(rows,
					Comparator.comparing(row -> row.createdAt(), Comparator.nullsLast(Comparator.naturalOrder())));
			QueryExecutionUtility.executeUpdate(conn, "DELETE FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID = ?",
					ps -> ps.setString(1, notificationId));
			QueryExecutionUtility.executeUpdate(conn,
					"INSERT INTO NOTIFICATION_EVENT (NOTIFICATION_ID,TYPE,SCOPE_TYPE,SCOPE_ID,AUDIENCE_TYPE,AUDIENCE_ID,AUDIENCE_USER_TYPE,TITLE,MESSAGE,PRIORITY,DISPLAY_SURFACE,SOURCE_TYPE,SOURCE_ID,TARGET_TYPE,TARGET_ID,METADATA_JSON,CREATED_BY,CREATED_BY_TYPE,CREATED_AT) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
					ps -> {
						int index = 1;
						ps.setString(index++, notificationId);
						queryUtil.setNullableString(ps, index++, kept.type());
						queryUtil.setNullableString(ps, index++, kept.scopeType());
						queryUtil.setNullableString(ps, index++, kept.scopeId());
						queryUtil.setNullableString(ps, index++, kept.audienceType());
						queryUtil.setNullableString(ps, index++, kept.audienceId());
						queryUtil.setNullableString(ps, index++, kept.audienceUserType());
						queryUtil.setNullableString(ps, index++, kept.title());
						queryUtil.setNullableLargeText(ps, index++, kept.message());
						queryUtil.setNullableString(ps, index++, kept.priority());
						queryUtil.setNullableString(ps, index++, kept.displaySurface());
						queryUtil.setNullableString(ps, index++, kept.sourceType());
						queryUtil.setNullableString(ps, index++, kept.sourceId());
						queryUtil.setNullableString(ps, index++, kept.targetType());
						queryUtil.setNullableString(ps, index++, kept.targetId());
						queryUtil.setNullableLargeText(ps, index++, kept.metadataJson());
						queryUtil.setNullableString(ps, index++, kept.createdBy());
						queryUtil.setNullableString(ps, index++, kept.createdByType());
						ps.setTimestamp(index++, kept.createdAt());
					});
			classLogger.info("Kept the first created of the {} NOTIFICATION_EVENT rows of notification {}", rows.size(),
					notificationId);
		}
	}

	/**
	 * Merges the NOTIFICATION_USER_STATE rows of each notification and login that
	 * has several into one, on the caller's connection.
	 *
	 * @param conn connection whose transaction the caller owns
	 * @throws Exception when a statement fails
	 */
	private static void mergeDuplicateStates(Connection conn) throws Exception {
		List<DuplicateState> duplicateStates = QueryExecutionUtility.queryList(conn,
				"SELECT NOTIFICATION_ID, USER_ID, USER_TYPE FROM NOTIFICATION_USER_STATE WHERE NOTIFICATION_ID IS NOT NULL AND USER_ID IS NOT NULL AND USER_TYPE IS NOT NULL GROUP BY NOTIFICATION_ID, USER_ID, USER_TYPE HAVING COUNT(*) > 1",
				QueryExecutionUtility.NO_PARAMETERS,
				rs -> new DuplicateState(rs.getString(1), rs.getString(2), rs.getString(3)));
		for (DuplicateState duplicate : duplicateStates) {
			List<StoredState> rows = QueryExecutionUtility.queryList(conn,
					"SELECT IS_READ, READ_AT, IS_DISMISSED, DISMISSED_AT FROM NOTIFICATION_USER_STATE WHERE NOTIFICATION_ID = ? AND USER_ID = ? AND USER_TYPE = ?",
					ps -> {
						ps.setString(1, duplicate.notificationId());
						ps.setString(2, duplicate.userId());
						ps.setString(3, duplicate.userType());
					},
					rs -> new StoredState(rs.getBoolean(1), rs.getTimestamp(2), rs.getBoolean(3), rs.getTimestamp(4)));
			// another writer removed the rows since they were counted
			if (rows.isEmpty()) {
				continue;
			}
			StoredState merged = merge(rows);
			QueryExecutionUtility.executeUpdate(conn,
					"DELETE FROM NOTIFICATION_USER_STATE WHERE NOTIFICATION_ID = ? AND USER_ID = ? AND USER_TYPE = ?",
					ps -> {
						ps.setString(1, duplicate.notificationId());
						ps.setString(2, duplicate.userId());
						ps.setString(3, duplicate.userType());
					});
			QueryExecutionUtility.executeUpdate(conn,
					"INSERT INTO NOTIFICATION_USER_STATE (NOTIFICATION_ID,USER_ID,USER_TYPE,IS_READ,READ_AT,IS_DISMISSED,DISMISSED_AT) VALUES (?,?,?,?,?,?,?)",
					ps -> {
						ps.setString(1, duplicate.notificationId());
						ps.setString(2, duplicate.userId());
						ps.setString(3, duplicate.userType());
						ps.setBoolean(4, merged.read());
						ps.setTimestamp(5, merged.readAt());
						ps.setBoolean(6, merged.dismissed());
						ps.setTimestamp(7, merged.dismissedAt());
					});
			classLogger.info(
					"Merged the {} NOTIFICATION_USER_STATE rows of notification {} for {} {} into one (read {}, dismissed {})",
					rows.size(), duplicate.notificationId(), duplicate.userType(), duplicate.userId(), merged.read(),
					merged.dismissed());
		}
	}

	/**
	 * The one state the rows of a notification and login merge into: read when any
	 * row is read, at the earliest time a read row has, and dismissed when any row
	 * is dismissed, at the earliest time a dismissed row has.
	 *
	 * @param rows the rows, at least one
	 * @return the merged state
	 */
	private static StoredState merge(List<StoredState> rows) {
		boolean read = rows.stream().anyMatch(row -> row.read());
		boolean dismissed = rows.stream().anyMatch(row -> row.dismissed());
		Timestamp readAt = rows.stream().filter(row -> row.read()).map(row -> row.readAt()).filter(Objects::nonNull)
				.min(Comparator.naturalOrder()).orElse(null);
		Timestamp dismissedAt = rows.stream().filter(row -> row.dismissed()).map(row -> row.dismissedAt())
				.filter(Objects::nonNull).min(Comparator.naturalOrder()).orElse(null);
		return new StoredState(read, readAt, dismissed, dismissedAt);
	}
}
