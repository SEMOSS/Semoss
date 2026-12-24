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

import java.sql.Clob;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.github.f4b6a3.uuid.alt.GUID;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.RowsWithNoLoginTypeMigration;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityUserUtils;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.NotificationConstants;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.QueryExecutionUtility.JdbcWork;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public class NotificationDbUtils {

	private static final Logger classLogger = LogManager.getLogger(NotificationDbUtils.class);

	private static final Gson GSON = new Gson();

	// App scopes with no project row behind them. Every signed-in user can read
	// their notifications, so they count as accessible apps for everyone.
	private static final List<String> SYSTEM_APP_SCOPE_IDS = List.of(CollaborationUtils.COLLABORATION_PROJECT_ID);

	static boolean initialized = false;

	private NotificationDbUtils() {

	}

	public static void loadNotificationDatabase() throws Exception {
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		NotificationOwlCreator owlCreator = new NotificationOwlCreator(notificationDb.getQueryUtil());
		if (owlCreator.needsRemake(notificationDb)) {
			owlCreator.remakeOwl(notificationDb);
		}
		initialize(owlCreator);
		initialized = true;
	}

	/**
	 * Determine if the notification db is present.
	 * 
	 * @return
	 */
	public static boolean isInitalized() {
		return NotificationDbUtils.initialized;
	}

	/**
	 * Whether the user can read notifications scoped to an app: any signed-in user
	 * for a system app such as Collaboration, otherwise viewers of the project.
	 */
	public static boolean canViewAppScope(User user, String projectId) {
		if (StringUtils.isBlank(projectId)) {
			return false;
		}
		String id = projectId.trim();
		return SYSTEM_APP_SCOPE_IDS.contains(id) || SecurityProjectUtils.userCanViewProject(user, id);
	}

	/**
	 * Normalizes a read-scope selector (blank means ALL) and checks that the user
	 * may read it.
	 *
	 * @return ALL, SYSTEM, or APP
	 */
	public static String resolveReadScope(User user, String scopeType, String scopeId) {
		String normalized = StringUtils.isBlank(scopeType) ? NotificationConstants.FetchScope.ALL
				: scopeType.trim().toUpperCase();
		if (!NotificationConstants.FetchScope.isValid(normalized)) {
			throw new IllegalArgumentException("Notification scopeType must be ALL, SYSTEM, or APP");
		}
		if (NotificationConstants.FetchScope.APP.equals(normalized)) {
			if (StringUtils.isBlank(scopeId)) {
				throw new IllegalArgumentException("Notification scopeId is required when scopeType is APP");
			}
			if (!canViewAppScope(user, scopeId)) {
				throw new IllegalArgumentException(
						"Project does not exist or user does not have access to the project");
			}
		}
		return normalized;
	}

	/**
	 * Brings the notification database in line with the OWL creator. The tables,
	 * columns and plain indexes, then the creator login types, are committed in
	 * stages, and a failure there is thrown. The unique keys are created after
	 * them, as {@link #syncUniqueKeys(IRDBMSEngine, NotificationOwlCreator)} says.
	 *
	 * @param owlCreator the creator that declares the tables and indexes
	 * @throws Exception when the tables, columns, plain indexes or login types
	 *                   cannot be saved
	 */
	private static void initialize(NotificationOwlCreator owlCreator) throws Exception {
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		// the tables, columns and plain indexes the OWL creator declares
		JdbcStage.Work tables = conn -> {
			owlCreator.syncSchema(notificationDb, conn);
			owlCreator.syncPlainIndexes(notificationDb, conn);
		};
		// the notifications kept with no creator login type take the type of their id's
		// oldest login
		JdbcStage.Work loginTypes = conn -> RowsWithNoLoginTypeMigration.fillBeforeServing(notificationDb,
				"NOTIFICATION_EVENT", "CREATED_BY", "CREATED_BY_TYPE");
		QueryExecutionUtility.writeInStages(notificationDb,
				new JdbcStage("tables", "Creating the notification tables, columns and plain indexes", tables),
				new JdbcStage("login types", "Filling the creator login types of notifications stored without one",
						loginTypes));
		syncUniqueKeys(notificationDb, owlCreator);
	}

	/**
	 * Creates the unique keys the OWL creator declares:
	 * NOTIFICATION_EVENT_NOTIFICATION_ID_UNIQUE, which keeps one notification per
	 * id, and NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE, which keeps one
	 * state row per notification and login. The stages run on one connection, each
	 * committed before the next: the rows the keys refuse are cleared, as
	 * {@link NotificationUniqueKeyMigration} describes, then the keys are created,
	 * then the plain indexes they replace are dropped. A failure stops the stages
	 * after it, is logged and never blocks startup; the next start runs the stages
	 * again.
	 *
	 * @param notificationDb the notification database
	 * @param owlCreator     the creator that declares the keys
	 */
	static void syncUniqueKeys(IRDBMSEngine notificationDb, NotificationOwlCreator owlCreator) {
		try {
			QueryExecutionUtility.writeInStages(notificationDb, NotificationUniqueKeyMigration.removeKeylessRows(),
					NotificationUniqueKeyMigration.removeDuplicates(notificationDb),
					new JdbcStage("unique keys", "Creating the unique keys NotificationOwlCreator declares",
							conn -> owlCreator.syncUniqueIndexes(notificationDb, conn)),
					NotificationUniqueKeyMigration.dropReplacedIndexes(notificationDb));
		} catch (Exception e) {
			classLogger.warn(
					"Unable to create the unique keys NotificationOwlCreator declares; the next start tries again", e);
		}
	}

	/**
	 * Notifies the catalog's authors and the affected user, with nothing to say
	 * about when that user's access ends, such as a request or a denied one.
	 *
	 * @see #createNotification(User, String, String, String, String, String,
	 *      String, String, String, String, String)
	 */
	public static void createNotification(User loggedInUser, String affectedUserId, String affectedUserType,
			String catalogId, String notificationType, String notificationSource, String priority,
			String affectedUserPreviousRole, String affectedUserNewRole, String displaySurface) {
		createNotification(loggedInUser, affectedUserId, affectedUserType, catalogId, notificationType,
				notificationSource, priority, affectedUserPreviousRole, affectedUserNewRole, null, displaySurface);
	}

	/**
	 * Adapter for existing access-request notification producers. Notifies the
	 * catalog's authors and the affected user.
	 *
	 * <p>
	 * The recipients are read from the security database first. The notification
	 * rows for every recipient are then inserted in one write on the notification
	 * database, so either every recipient is notified or none is. A failed write is
	 * logged and not thrown.
	 * </p>
	 *
	 * @param loggedInUser             who made the change
	 * @param affectedUserId           the person whose access it is, or null when
	 *                                 the notification is about the catalog item
	 * @param affectedUserType         that person's login type
	 * @param catalogId                the project or the engine
	 * @param notificationType         one of {@link NotificationConstants.Type}
	 * @param notificationSource       {@link NotificationConstants#APP_CATALOG} for
	 *                                 a project, else the engine's type
	 * @param priority                 one of {@link NotificationConstants.Priority}
	 * @param affectedUserPreviousRole the level the person had, or null
	 * @param affectedUserNewRole      the level the person has or asks for, or null
	 * @param affectedUserEndDate      when the person's access ends, in UTC as an
	 *                                 ISO date and time; blank when the change
	 *                                 removed its end date; null when there is
	 *                                 nothing to say
	 * @param displaySurface           one of
	 *                                 {@link NotificationConstants.DisplaySurface}
	 */
	public static void createNotification(User loggedInUser, String affectedUserId, String affectedUserType,
			String catalogId, String notificationType, String notificationSource, String priority,
			String affectedUserPreviousRole, String affectedUserNewRole, String affectedUserEndDate,
			String displaySurface) {
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		List<Map<String, Object>> authorRecipients = NotificationConstants.APP_CATALOG
				.equalsIgnoreCase(notificationSource) ? SecurityProjectUtils.getProjectAuthors(catalogId)
						: SecurityEngineUtils.getEngineAuthors(catalogId);
		List<Map<String, Object>> recipients = authorRecipients == null ? new ArrayList<>()
				: new ArrayList<>(authorRecipients);

		boolean affectedUserFound = false;
		if (affectedUserId != null) {
			for (Map<String, Object> recipient : recipients) {
				if (recipient == null) {
					continue;
				}
				if (affectedUserId.equals(recipient.get("userId"))) {
					affectedUserFound = true;
					break;
				}
			}
		}

		if (!affectedUserFound && affectedUserId != null) {
			Map<String, Object> affectedUser = new HashMap<>();
			affectedUser.put("userId", affectedUserId);
			affectedUser.put("userType", affectedUserType);
			recipients.add(affectedUser);
		}

		AuthProvider creatorLogin = loggedInUser.getLogins().get(0);
		String createdBy = loggedInUser.getAccessToken(creatorLogin).getId();
		String createdByType = creatorLogin.getLabel();
		Timestamp createdAt = Utility.getCurrentSqlTimestampUTC();
		String type = deriveType(notificationType);
		String scopeType = deriveScopeType(notificationSource);
		String scopeId = NotificationConstants.Scope.APP.equals(scopeType) ? catalogId : null;
		String sourceType = deriveSourceType(notificationSource);
		String targetType = NotificationConstants.Scope.APP.equals(scopeType) ? NotificationConstants.Target.APP
				: NotificationConstants.Target.NONE;
		String metadataJson = buildLegacyMetadata(affectedUserId, affectedUserType, affectedUserPreviousRole,
				affectedUserNewRole, affectedUserEndDate, notificationType, notificationSource);

		List<Map<String, Object>> notified = new ArrayList<>();
		for (Map<String, Object> recipient : recipients) {
			if (recipient != null && recipient.get("userId") != null) {
				notified.add(recipient);
			}
		}
		if (notified.isEmpty()) {
			return;
		}

		String query = "INSERT INTO NOTIFICATION_EVENT (NOTIFICATION_ID,TYPE,SCOPE_TYPE,SCOPE_ID,AUDIENCE_TYPE,AUDIENCE_ID,AUDIENCE_USER_TYPE,TITLE,MESSAGE,PRIORITY,DISPLAY_SURFACE,SOURCE_TYPE,SOURCE_ID,TARGET_TYPE,TARGET_ID,METADATA_JSON,CREATED_BY,CREATED_BY_TYPE,CREATED_AT) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
		try {
			QueryExecutionUtility.executeBatch(notificationDb, query, notified, (ps, recipient) -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, GUID.v7().toUUID().toString());
				ps.setString(parameterIndex++, type);
				ps.setString(parameterIndex++, scopeType);
				ps.setString(parameterIndex++, scopeId);
				ps.setString(parameterIndex++, NotificationConstants.Audience.USER);
				ps.setString(parameterIndex++, String.valueOf(recipient.get("userId")));
				ps.setString(parameterIndex++,
						recipient.get("userType") == null ? null : String.valueOf(recipient.get("userType")));
				ps.setString(parameterIndex++, "NOTIFICATION");
				ps.setString(parameterIndex++, null);
				ps.setString(parameterIndex++, normalizePriority(priority));
				ps.setString(parameterIndex++, normalizeDisplaySurface(displaySurface));
				ps.setString(parameterIndex++, sourceType);
				ps.setString(parameterIndex++, catalogId);
				ps.setString(parameterIndex++, targetType);
				ps.setString(parameterIndex++, catalogId);
				ps.setString(parameterIndex++, metadataJson);
				ps.setString(parameterIndex++, createdBy);
				ps.setString(parameterIndex++, createdByType);
				ps.setTimestamp(parameterIndex++, createdAt);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to insert notifications for {} recipients on catalog {}", notified.size(),
					catalogId, e);
		}
	}

	/**
	 * Inserts a notification under a new id.
	 *
	 * @param createdBy the login that makes it, as its user id and login type;
	 *                  either may be null
	 * @return the new notification's id
	 */
	static String insertNotificationEvent(String type, String scopeType, String scopeId, String audienceType,
			String audienceId, String audienceUserType, String title, String message, String priority,
			String displaySurface, String sourceType, String sourceId, String targetType, String targetId,
			String metadataJson, Pair<String, String> createdBy) {
		return insertNotificationEventRow(GUID.v7().toUUID().toString(), false, type, scopeType, scopeId, audienceType,
				audienceId, audienceUserType, title, message, priority, displaySurface, sourceType, sourceId,
				targetType, targetId, metadataJson, createdBy);
	}

	/**
	 * Inserts under a caller-chosen id so a producer can find (and dismiss) its own
	 * notification later. The id is also the idempotency key: a retried producer
	 * gets the existing notification back instead of a duplicate. The lookup of the
	 * id and the insert run in one write. When another send saves the id between
	 * the two, NOTIFICATION_EVENT_NOTIFICATION_ID_UNIQUE refuses this insert and
	 * the write runs once more, finding that notification.
	 *
	 * @param createdBy the login that makes it, as its user id and login type;
	 *                  either may be null
	 */
	static String insertNotificationEventIfAbsent(String notificationId, String type, String scopeType, String scopeId,
			String audienceType, String audienceId, String audienceUserType, String title, String message,
			String priority, String displaySurface, String sourceType, String sourceId, String targetType,
			String targetId, String metadataJson, Pair<String, String> createdBy) {
		return insertNotificationEventRow(notificationId, true, type, scopeType, scopeId, audienceType, audienceId,
				audienceUserType, title, message, priority, displaySurface, sourceType, sourceId, targetType, targetId,
				metadataJson, createdBy);
	}

	/**
	 * Says whether a notification has the id, read inside the caller's transaction.
	 */
	private static boolean notificationExists(Connection connection, String notificationId) throws Exception {
		return Boolean.TRUE.equals(
				QueryExecutionUtility.queryOne(connection, "SELECT 1 FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID = ?",
						ps -> ps.setString(1, notificationId), rs -> true));
	}

	/**
	 * Inserts a notification under the given id in one write. When onlyIfAbsent is
	 * true, the id is looked up in the same write first, and a notification that
	 * already has it is kept with nothing inserted; an insert the unique key
	 * refuses runs the write once more, so the lookup finds the notification
	 * another send saved first.
	 *
	 * @return the notification's id
	 * @throws IllegalStateException when the lookup or the insert fails; nothing is
	 *                               saved
	 */
	private static String insertNotificationEventRow(String notificationId, boolean onlyIfAbsent, String type,
			String scopeType, String scopeId, String audienceType, String audienceId, String audienceUserType,
			String title, String message, String priority, String displaySurface, String sourceType, String sourceId,
			String targetType, String targetId, String metadataJson, Pair<String, String> createdBy) {
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		String query = "INSERT INTO NOTIFICATION_EVENT (NOTIFICATION_ID,TYPE,SCOPE_TYPE,SCOPE_ID,AUDIENCE_TYPE,AUDIENCE_ID,AUDIENCE_USER_TYPE,TITLE,MESSAGE,PRIORITY,DISPLAY_SURFACE,SOURCE_TYPE,SOURCE_ID,TARGET_TYPE,TARGET_ID,METADATA_JSON,CREATED_BY,CREATED_BY_TYPE,CREATED_AT) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
		JdbcWork<Integer> insert = connection -> {
			if (onlyIfAbsent && notificationExists(connection, notificationId)) {
				return null;
			}
			return QueryExecutionUtility.executeUpdate(connection, query, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, notificationId);
				ps.setString(parameterIndex++, type);
				ps.setString(parameterIndex++, scopeType);
				ps.setString(parameterIndex++, scopeId);
				ps.setString(parameterIndex++, audienceType);
				ps.setString(parameterIndex++, audienceId);
				ps.setString(parameterIndex++, audienceUserType);
				ps.setString(parameterIndex++, title);
				ps.setString(parameterIndex++, message);
				ps.setString(parameterIndex++, priority);
				ps.setString(parameterIndex++, normalizeDisplaySurface(displaySurface));
				ps.setString(parameterIndex++, sourceType);
				ps.setString(parameterIndex++, sourceId);
				ps.setString(parameterIndex++, targetType);
				ps.setString(parameterIndex++, targetId);
				ps.setString(parameterIndex++, metadataJson);
				ps.setString(parameterIndex++, createdBy == null ? null : createdBy.getValue0());
				ps.setString(parameterIndex++, createdBy == null ? null : createdBy.getValue1());
				ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
			});
		};
		try {
			if (onlyIfAbsent) {
				QueryExecutionUtility.writeRetryingOnDuplicateKey(notificationDb, insert);
			} else {
				QueryExecutionUtility.write(notificationDb, insert);
			}
			return notificationId;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to insert notification event [type={}, scopeType={}, scopeId={}]", type,
					scopeType, scopeId, e);
			throw new IllegalStateException("Unable to create notification", e);
		}
	}

	public static List<Map<String, Object>> fetchAllNotifications(User user, String limit, String offset) {
		return fetchNotifications(user, NotificationConstants.FetchScope.ALL, null, limit, offset);
	}

	public static List<Map<String, Object>> fetchNotifications(User user, String scopeType, String scopeId,
			String limit, String offset) {
		List<Pair<String, String>> userIdAndTypeList = User.getUserIdAndType(user);
		if (userIdAndTypeList.isEmpty()) {
			return new ArrayList<>();
		}
		List<String> accessibleProjectIds = getAccessibleProjectIds(user);
		List<Object> audienceParameters = new ArrayList<>();
		List<Object> scopeParameters = new ArrayList<>();
		List<Object> dismissedParameters = new ArrayList<>();
		List<Object> readParameters = new ArrayList<>();
		String audienceCondition = buildVisibleAudienceSqlCondition(userIdAndTypeList, accessibleProjectIds,
				audienceParameters);
		String scopeCondition = buildVisibleScopeSqlCondition(scopeType, scopeId, accessibleProjectIds,
				scopeParameters);
		String dismissedCondition = buildStateExistsSqlCondition("us", userIdAndTypeList, dismissedParameters,
				"us.IS_DISMISSED = TRUE");
		String readCondition = buildStateExistsSqlCondition("urs", userIdAndTypeList, readParameters,
				"urs.IS_READ = TRUE");

		StringBuilder query = new StringBuilder();
		query.append("SELECT n.NOTIFICATION_ID, n.TYPE, n.SCOPE_TYPE, n.SCOPE_ID, n.AUDIENCE_TYPE, ").append(
				"n.AUDIENCE_ID, n.AUDIENCE_USER_TYPE, n.TITLE, n.MESSAGE, n.PRIORITY, n.DISPLAY_SURFACE, n.SOURCE_TYPE, ")
				.append("n.SOURCE_ID, n.TARGET_TYPE, n.TARGET_ID, n.METADATA_JSON, n.CREATED_BY, n.CREATED_BY_TYPE, ")
				.append("n.CREATED_AT, ")
				.append("CASE WHEN EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE urs WHERE urs.NOTIFICATION_ID = n.NOTIFICATION_ID AND ")
				.append(readCondition).append(") THEN TRUE ELSE FALSE END AS IS_READ ")
				.append("FROM NOTIFICATION_EVENT n WHERE (").append(audienceCondition).append(") ").append("AND (")
				.append(scopeCondition).append(") ")
				.append("AND NOT EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE us WHERE us.NOTIFICATION_ID = n.NOTIFICATION_ID AND ")
				.append(dismissedCondition).append(") ").append("ORDER BY n.CREATED_AT DESC");
		List<Object> parameters = new ArrayList<>();
		parameters.addAll(readParameters);
		parameters.addAll(audienceParameters);
		parameters.addAll(scopeParameters);
		parameters.addAll(dismissedParameters);

		Long longLimit = parseLong(limit);
		Long longOffset = parseLong(offset);
		if (longLimit != null && longLimit >= 0) {
			query.append(" LIMIT ?");
			parameters.add(longLimit);
		}
		if (longOffset != null && longOffset >= 0) {
			query.append(" OFFSET ?");
			parameters.add(longOffset);
		}

		List<Map<String, Object>> notificationList = executeNotificationFetch(query.toString(), parameters);
		hydrateLegacyDisplayFields(notificationList);
		return notificationList;
	}

	public static int deleteNotification(String recipientId, String recipientType, String notificationId) {
		List<Pair<String, String>> recipientPairs = new ArrayList<>();
		if (recipientId != null && recipientType != null) {
			recipientPairs.add(Pair.with(recipientId, recipientType));
		}
		return deleteNotification(recipientPairs, notificationId);
	}

	public static int deleteNotification(User user, String notificationId) {
		return deleteNotification(user, notificationId, NotificationConstants.FetchScope.ALL, null);
	}

	/**
	 * Dismisses one notification, or every visible notification in the scope when
	 * notificationId is null.
	 */
	public static int deleteNotification(User user, String notificationId, String scopeType, String scopeId) {
		return deleteNotification(User.getUserIdAndType(user), getAccessibleProjectIds(user), notificationId, scopeType,
				scopeId);
	}

	public static int deleteNotification(List<Pair<String, String>> recipientPairs, String notificationId) {
		return deleteNotification(recipientPairs, new ArrayList<>(), notificationId,
				NotificationConstants.FetchScope.ALL, null);
	}

	private static int deleteNotification(List<Pair<String, String>> recipientPairs, List<String> accessibleProjectIds,
			String notificationId, String scopeType, String scopeId) {
		if (recipientPairs == null || recipientPairs.isEmpty()) {
			return 0;
		}
		List<String> notificationIds = new ArrayList<>();
		if (notificationId != null) {
			if (isNotificationVisibleToUser(notificationId, recipientPairs, accessibleProjectIds)) {
				notificationIds.add(notificationId);
			}
		} else {
			notificationIds.addAll(
					fetchVisibleNotificationIds(recipientPairs, accessibleProjectIds, scopeType, scopeId, false));
		}
		Timestamp dismissedAt = Utility.getCurrentSqlTimestampUTC();
		Pair<String, String> statePair = firstValidPair(recipientPairs);
		if (statePair == null) {
			return 0;
		}
		return upsertNotificationStates(notificationIds, statePair, true, dismissedAt, true, dismissedAt);
	}

	public static void resetNotificationActionType(User user) {
		markAllNotificationsRead(user, NotificationConstants.FetchScope.ALL, null);
	}

	public static void resetNotificationActionType(User user, String scopeType, String scopeId) {
		markAllNotificationsRead(user, scopeType, scopeId);
	}

	/**
	 * Marks every unread notification the user can see in the scope as read, in one
	 * write. Already-read notifications keep their original read time.
	 *
	 * @return the number of notifications marked
	 */
	public static int markAllNotificationsRead(User user, String scopeType, String scopeId) {
		List<Pair<String, String>> userIdAndTypeList = User.getUserIdAndType(user);
		Pair<String, String> statePair = firstValidPair(userIdAndTypeList);
		if (statePair == null) {
			return 0;
		}
		Timestamp readAt = Utility.getCurrentSqlTimestampUTC();
		List<String> notificationIds = fetchVisibleNotificationIds(userIdAndTypeList, getAccessibleProjectIds(user),
				scopeType, scopeId, true);
		return upsertNotificationStates(notificationIds, statePair, true, readAt, null, null);
	}

	public static void markNotificationRead(String notificationId, Timestamp readDate) {
		markNotificationRead(notificationId, readDate, null);
	}

	public static int markNotificationRead(String notificationId, Timestamp readDate,
			List<Pair<String, String>> recipientPairs) {
		return markNotificationRead(notificationId, readDate, recipientPairs, new ArrayList<>());
	}

	public static int markNotificationRead(User user, String notificationId, Timestamp readDate) {
		return markNotificationRead(notificationId, readDate, User.getUserIdAndType(user),
				getAccessibleProjectIds(user));
	}

	private static int markNotificationRead(String notificationId, Timestamp readDate,
			List<Pair<String, String>> recipientPairs, List<String> accessibleProjectIds) {
		if (notificationId == null || recipientPairs == null || recipientPairs.isEmpty()
				|| !isNotificationVisibleToUser(notificationId, recipientPairs, accessibleProjectIds)) {
			return 0;
		}
		Pair<String, String> statePair = firstValidPair(recipientPairs);
		if (statePair == null) {
			return 0;
		}
		return upsertNotificationStates(List.of(notificationId), statePair, true, readDate, null, null);
	}

	public static int fetchNewNotificationCount(String recipientId, String recipientType) {
		List<Pair<String, String>> recipientPairs = new ArrayList<>();
		if (recipientId != null && recipientType != null) {
			recipientPairs.add(Pair.with(recipientId, recipientType));
		}
		return fetchNewNotificationCount(recipientPairs);
	}

	public static int fetchNewNotificationCount(User user, String scopeType, String scopeId) {
		return fetchNewNotificationCount(User.getUserIdAndType(user), getAccessibleProjectIds(user), scopeType,
				scopeId);
	}

	public static int fetchNewNotificationCount(List<Pair<String, String>> recipientPairs) {
		return fetchNewNotificationCount(recipientPairs, new ArrayList<>(), NotificationConstants.FetchScope.ALL, null);
	}

	private static int fetchNewNotificationCount(List<Pair<String, String>> recipientPairs,
			List<String> accessibleProjectIds, String scopeType, String scopeId) {
		if (recipientPairs == null || recipientPairs.isEmpty()) {
			return 0;
		}
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		List<Object> audienceParameters = new ArrayList<>();
		List<Object> scopeParameters = new ArrayList<>();
		List<Object> dismissedParameters = new ArrayList<>();
		List<Object> readParameters = new ArrayList<>();
		String audienceCondition = buildVisibleAudienceSqlCondition(recipientPairs, accessibleProjectIds,
				audienceParameters);
		String scopeCondition = buildVisibleScopeSqlCondition(scopeType, scopeId, accessibleProjectIds,
				scopeParameters);
		String dismissedCondition = buildStateExistsSqlCondition("us", recipientPairs, dismissedParameters,
				"us.IS_DISMISSED = TRUE");
		String readCondition = buildStateExistsSqlCondition("urs", recipientPairs, readParameters,
				"urs.IS_READ = TRUE");
		List<Object> parameters = new ArrayList<>();
		parameters.addAll(audienceParameters);
		parameters.addAll(scopeParameters);
		parameters.addAll(dismissedParameters);
		parameters.addAll(readParameters);
		String query = "SELECT COUNT(n.NOTIFICATION_ID) FROM NOTIFICATION_EVENT n WHERE (" + audienceCondition + ") "
				+ "AND (" + scopeCondition + ") "
				+ "AND NOT EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE us WHERE us.NOTIFICATION_ID = n.NOTIFICATION_ID AND "
				+ dismissedCondition + ") "
				+ "AND NOT EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE urs WHERE urs.NOTIFICATION_ID = n.NOTIFICATION_ID AND "
				+ readCondition + ")";

		try {
			return java.util.Objects.requireNonNullElse(QueryExecutionUtility.queryOne(notificationDb, query, ps -> {
				setParameters(ps, parameters);
			}, rs -> rs.getInt(1)), 0);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to fetch new notification count for recipient pairs {}", recipientPairs, e);
		}
		return 0;
	}

	private static List<Map<String, Object>> executeNotificationFetch(String query, List<Object> parameters) {
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		List<Map<String, Object>> rows = new ArrayList<>();
		try {
			QueryExecutionUtility.queryList(notificationDb, query, ps -> {
				setParameters(ps, parameters);
			}, rs -> mapNotificationRow(rs), rows);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to fetch notifications", e);
		}
		return rows;
	}

	private static Map<String, Object> mapNotificationRow(ResultSet rs) throws SQLException {
		Map<String, Object> row = new HashMap<>();
		JsonObject metadata = parseMetadata(getString(rs, "METADATA_JSON"));
		String legacyType = getMetadataString(metadata, "legacyNotificationType");
		String sourceType = getString(rs, "SOURCE_TYPE");
		String sourceId = getString(rs, "SOURCE_ID");
		String targetId = getString(rs, "TARGET_ID");
		String catalogId = targetId != null ? targetId : sourceId;
		Timestamp createdAt = rs.getTimestamp("CREATED_AT");

		row.put("notification_id", getString(rs, "NOTIFICATION_ID"));
		row.put("recipient_id", getString(rs, "AUDIENCE_ID"));
		row.put("recipient_type", getString(rs, "AUDIENCE_USER_TYPE"));
		row.put("notification_title", getString(rs, "TITLE"));
		row.put("notification_message", getString(rs, "MESSAGE"));
		row.put("notification_actiontype", Boolean.TRUE.equals(rs.getObject("IS_READ")) ? "NONE" : "NEW");
		row.put("notification_actiontarget", null);
		row.put("notification_isread", rs.getBoolean("IS_READ"));
		row.put("notification_priority", getString(rs, "PRIORITY"));
		row.put("display_surface", normalizeDisplaySurface(getString(rs, "DISPLAY_SURFACE")));
		row.put("notification_type", legacyType == null ? getString(rs, "TYPE") : legacyType);
		row.put("catalog_id", catalogId);
		row.put("notification_createddate", createdAt);
		row.put("notification_readdate", null);
		row.put("notification_source", deriveLegacyNotificationSource(sourceType, getString(rs, "SCOPE_TYPE")));
		row.put("recipient_user_id", getMetadataString(metadata, "affectedUserId"));
		row.put("notification_usertype", getMetadataString(metadata, "affectedUserType"));
		row.put("user_existingrole", getMetadataString(metadata, "affectedUserPreviousRole"));
		row.put("user_newrole", getMetadataString(metadata, "affectedUserNewRole"));
		// blank when the change removed the end date
		row.put("user_enddate", getMetadataString(metadata, "affectedUserEndDate"));
		row.put("notification_createdby", getString(rs, "CREATED_BY"));
		row.put("notification_createdby_type", getString(rs, "CREATED_BY_TYPE"));
		row.put("type", getString(rs, "TYPE"));
		row.put("scope_type", getString(rs, "SCOPE_TYPE"));
		row.put("scope_id", getString(rs, "SCOPE_ID"));
		row.put("target_type", getString(rs, "TARGET_TYPE"));
		row.put("target_id", targetId);
		// For clients that route by type: an unambiguous timestamp and the producer's
		// metadata (e.g. the delegation a Collaboration notification is about).
		row.put("created_at", toIsoUtc(createdAt));
		row.put("metadata", GSON.fromJson(metadata, Map.class));
		return row;
	}

	// CREATED_AT holds UTC wall-clock time; see Utility.getCurrentSqlTimestampUTC.
	private static String toIsoUtc(Timestamp timestamp) {
		return timestamp == null ? null
				: timestamp.toLocalDateTime().atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
	}

	private static void hydrateLegacyDisplayFields(List<Map<String, Object>> notificationList) {
		if (notificationList == null || notificationList.isEmpty()) {
			return;
		}
		Set<Pair<String, String>> affectedUsers = new HashSet<>();
		Set<String> catalogIds = new HashSet<>();
		for (Map<String, Object> row : notificationList) {
			Pair<String, String> affectedUser = affectedUserOf(row);
			if (affectedUser != null) {
				affectedUsers.add(affectedUser);
			}
			if (row.get("catalog_id") != null) {
				catalogIds.add(String.valueOf(row.get("catalog_id")));
			}
		}
		// the names are for display, so a failed lookup shows each person as unknown
		Map<Pair<String, String>, String[]> affectedUserNames = new HashMap<>();
		try {
			affectedUserNames = SecurityUserUtils.getNamesAndEmails(affectedUsers);
		} catch (RuntimeException e) {
			classLogger.warn("Could not read the names of the people the notifications are about", e);
		}
		Map<String, String> projectIdToNameMap = SecurityProjectUtils.getProjectNamesByIds(catalogIds);
		Map<String, String> engineIdToNameMap = SecurityEngineUtils.getEngineNamesByIds(catalogIds);

		for (Map<String, Object> row : notificationList) {
			String catalogId = row.get("catalog_id") == null ? null : String.valueOf(row.get("catalog_id"));
			String notificationSource = row.get("notification_source") == null ? null
					: String.valueOf(row.get("notification_source"));
			String[] affectedUserName = affectedUserNames.get(affectedUserOf(row));
			row.put("recipient_user_name",
					affectedUserName == null || affectedUserName[0] == null ? "Unknown User" : affectedUserName[0]);

			String projectName = catalogId == null ? null : projectIdToNameMap.get(catalogId);
			String engineName = catalogId == null ? null : engineIdToNameMap.get(catalogId);
			if (NotificationConstants.APP_CATALOG.equalsIgnoreCase(notificationSource)) {
				row.put("catalog_name", projectName != null && !projectName.isEmpty() ? projectName : engineName);
			} else {
				row.put("catalog_name", engineName != null && !engineName.isEmpty() ? engineName : projectName);
			}
		}
	}

	/**
	 * The person a notification row is about, as their user id and login type.
	 *
	 * @param row the notification row
	 * @return the person, the type null when the row has none; null when the row
	 *         names no one
	 */
	private static Pair<String, String> affectedUserOf(Map<String, Object> row) {
		String id = ValueUtils.trimToNull(row.get("recipient_user_id"));
		return id == null ? null : Pair.with(id, ValueUtils.trimToNull(row.get("notification_usertype")));
	}

	private static List<String> fetchVisibleNotificationIds(List<Pair<String, String>> recipientPairs,
			List<String> accessibleProjectIds, String scopeType, String scopeId, boolean unreadOnly) {
		List<Object> audienceParameters = new ArrayList<>();
		List<Object> scopeParameters = new ArrayList<>();
		List<Object> dismissedParameters = new ArrayList<>();
		List<Object> readParameters = new ArrayList<>();
		String audienceCondition = buildVisibleAudienceSqlCondition(recipientPairs, accessibleProjectIds,
				audienceParameters);
		String scopeCondition = buildVisibleScopeSqlCondition(scopeType, scopeId, accessibleProjectIds,
				scopeParameters);
		String dismissedCondition = buildStateExistsSqlCondition("us", recipientPairs, dismissedParameters,
				"us.IS_DISMISSED = TRUE");
		List<Object> parameters = new ArrayList<>();
		parameters.addAll(audienceParameters);
		parameters.addAll(scopeParameters);
		parameters.addAll(dismissedParameters);
		String query = "SELECT n.NOTIFICATION_ID FROM NOTIFICATION_EVENT n WHERE (" + audienceCondition + ") " + "AND ("
				+ scopeCondition + ") "
				+ "AND NOT EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE us WHERE us.NOTIFICATION_ID = n.NOTIFICATION_ID AND "
				+ dismissedCondition + ")";
		if (unreadOnly) {
			String readCondition = buildStateExistsSqlCondition("urs", recipientPairs, readParameters,
					"urs.IS_READ = TRUE");
			parameters.addAll(readParameters);
			query += " AND NOT EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE urs WHERE urs.NOTIFICATION_ID = n.NOTIFICATION_ID AND "
					+ readCondition + ")";
		}
		List<String> ids = new ArrayList<>();
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		String notificationQuery = query;
		try {
			QueryExecutionUtility.queryList(notificationDb, notificationQuery, ps -> {
				setParameters(ps, parameters);
			}, rs -> rs.getString(1), ids);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to fetch visible notification ids for recipient pairs {}", recipientPairs, e);
		}
		return ids;
	}

	private static boolean isNotificationVisibleToUser(String notificationId, List<Pair<String, String>> recipientPairs,
			List<String> accessibleProjectIds) {
		List<Object> audienceParameters = new ArrayList<>();
		List<Object> scopeParameters = new ArrayList<>();
		List<Object> dismissedParameters = new ArrayList<>();
		String audienceCondition = buildVisibleAudienceSqlCondition(recipientPairs, accessibleProjectIds,
				audienceParameters);
		String scopeCondition = buildVisibleScopeSqlCondition(NotificationConstants.FetchScope.ALL, null,
				accessibleProjectIds, scopeParameters);
		String dismissedCondition = buildStateExistsSqlCondition("us", recipientPairs, dismissedParameters,
				"us.IS_DISMISSED = TRUE");
		List<Object> parameters = new ArrayList<>();
		parameters.addAll(audienceParameters);
		parameters.addAll(scopeParameters);
		parameters.add(notificationId);
		parameters.addAll(dismissedParameters);
		String query = "SELECT 1 FROM NOTIFICATION_EVENT n WHERE (" + audienceCondition + ") " + "AND ("
				+ scopeCondition + ") " + "AND n.NOTIFICATION_ID = ? "
				+ "AND NOT EXISTS (SELECT 1 FROM NOTIFICATION_USER_STATE us WHERE us.NOTIFICATION_ID = n.NOTIFICATION_ID AND "
				+ dismissedCondition + ")";
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		try {
			return Boolean.TRUE.equals(QueryExecutionUtility.queryOne(notificationDb, query, ps -> {
				setParameters(ps, parameters);
			}, rs -> true));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to check notification visibility [notificationId={}, recipientPairs={}]",
					notificationId, recipientPairs, e);
		}
		return false;
	}

	/**
	 * Saves one login's read or dismissed state of each notification in one write:
	 * a notification the login has a state row for is updated, and one it has none
	 * for gets a row. When another save inserts that row first,
	 * NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE refuses this insert and the
	 * write runs once more, updating it. A failure is logged and saves no state.
	 *
	 * @param notificationIds the notifications
	 * @param userPair        the login's user id and login type
	 * @param isRead          the read state to save, or null to leave it
	 * @param readAt          when it was read
	 * @param isDismissed     the dismissed state to save, or null to leave it
	 * @param dismissedAt     when it was dismissed
	 * @return how many notifications' states were saved
	 */
	private static int upsertNotificationStates(List<String> notificationIds, Pair<String, String> userPair,
			Boolean isRead, Timestamp readAt, Boolean isDismissed, Timestamp dismissedAt) {
		if (notificationIds.isEmpty()) {
			return 0;
		}
		IRDBMSEngine notificationDb = SystemEngineRegistry.getNotificationDb();
		try {
			return QueryExecutionUtility.writeRetryingOnDuplicateKey(notificationDb, connection -> {
				int count = 0;
				for (String notificationId : notificationIds) {
					count += upsertNotificationState(connection, notificationId, userPair, isRead, readAt, isDismissed,
							dismissedAt);
				}
				return count;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to upsert notification states [notificationIds={}, userPair={}]", notificationIds,
					userPair, e);
		}
		return 0;
	}

	/**
	 * Saves one login's read or dismissed state of a notification inside the
	 * caller's transaction: its state row is updated, or a row is inserted when it
	 * has none.
	 *
	 * @return 1 when the state was saved, or 0 when there is nothing to save
	 */
	private static int upsertNotificationState(Connection connection, String notificationId,
			Pair<String, String> userPair, Boolean isRead, Timestamp readAt, Boolean isDismissed, Timestamp dismissedAt)
			throws Exception {
		List<String> sets = new ArrayList<>();
		List<Object> parameters = new ArrayList<>();
		if (isRead != null) {
			sets.add("IS_READ = ?");
			parameters.add(isRead);
			sets.add("READ_AT = ?");
			parameters.add(readAt);
		}
		if (isDismissed != null) {
			sets.add("IS_DISMISSED = ?");
			parameters.add(isDismissed);
			sets.add("DISMISSED_AT = ?");
			parameters.add(dismissedAt);
		}
		if (sets.isEmpty()) {
			return 0;
		}
		parameters.add(notificationId);
		parameters.add(userPair.getValue0());
		parameters.add(userPair.getValue1());
		String update = "UPDATE NOTIFICATION_USER_STATE SET " + String.join(", ", sets)
				+ " WHERE NOTIFICATION_ID = ? AND USER_ID = ? AND USER_TYPE = ?";
		try (PreparedStatement updatePs = connection.prepareStatement(update)) {
			setParameters(updatePs, parameters);
			if (updatePs.executeUpdate() == 0) {
				QueryExecutionUtility.executeUpdate(connection,
						"INSERT INTO NOTIFICATION_USER_STATE (NOTIFICATION_ID,USER_ID,USER_TYPE,IS_READ,READ_AT,IS_DISMISSED,DISMISSED_AT) VALUES (?,?,?,?,?,?,?)",
						insertPs -> {
							insertPs.setString(1, notificationId);
							insertPs.setString(2, userPair.getValue0());
							insertPs.setString(3, userPair.getValue1());
							insertPs.setBoolean(4, isRead != null && isRead.booleanValue());
							insertPs.setTimestamp(5, readAt);
							insertPs.setBoolean(6, isDismissed != null && isDismissed.booleanValue());
							insertPs.setTimestamp(7, dismissedAt);
						});
			}
		}
		return 1;
	}

	private static String buildVisibleAudienceSqlCondition(List<Pair<String, String>> recipientPairs,
			List<String> accessibleProjectIds, List<Object> parameters) {
		List<String> conditions = new ArrayList<>();
		for (Pair<String, String> pair : recipientPairs) {
			if (pair == null || pair.getValue0() == null) {
				continue;
			}
			conditions.add(
					"(n.AUDIENCE_TYPE = ? AND n.AUDIENCE_ID = ? AND (n.AUDIENCE_USER_TYPE = ? OR n.AUDIENCE_USER_TYPE IS NULL))");
			parameters.add(NotificationConstants.Audience.USER);
			parameters.add(pair.getValue0());
			parameters.add(pair.getValue1());
		}
		List<String> projectIds = withSystemAppScopes(accessibleProjectIds);
		conditions.add("(n.AUDIENCE_TYPE = ? AND n.SCOPE_TYPE = ? AND n.SCOPE_ID IN ("
				+ String.join(",", java.util.Collections.nCopies(projectIds.size(), "?")) + "))");
		parameters.add(NotificationConstants.Audience.APP_MEMBERS);
		parameters.add(NotificationConstants.Scope.APP);
		parameters.addAll(projectIds);
		conditions.add("(n.AUDIENCE_TYPE = ?)");
		parameters.add(NotificationConstants.Audience.GLOBAL);
		return String.join(" OR ", conditions);
	}

	private static String buildVisibleScopeSqlCondition(String scopeType, String scopeId,
			List<String> accessibleProjectIds, List<Object> parameters) {
		String normalizedScopeType = scopeType == null ? NotificationConstants.FetchScope.ALL
				: scopeType.trim().toUpperCase();
		if (!NotificationConstants.FetchScope.isValid(normalizedScopeType)) {
			throw new IllegalArgumentException("Notification scopeType must be ALL, SYSTEM, or APP");
		}
		if (NotificationConstants.FetchScope.SYSTEM.equals(normalizedScopeType)) {
			parameters.add(NotificationConstants.Scope.SYSTEM);
			return "n.SCOPE_TYPE = ?";
		}
		if (NotificationConstants.FetchScope.APP.equals(normalizedScopeType)) {
			if (scopeId == null || scopeId.trim().isEmpty()) {
				throw new IllegalArgumentException("Notification scopeId is required when scopeType is APP");
			}
			parameters.add(NotificationConstants.Scope.APP);
			parameters.add(scopeId.trim());
			return "n.SCOPE_TYPE = ? AND n.SCOPE_ID = ?";
		}
		List<String> projectIds = withSystemAppScopes(accessibleProjectIds);
		parameters.add(NotificationConstants.Scope.SYSTEM);
		parameters.add(NotificationConstants.Scope.APP);
		parameters.addAll(projectIds);
		return "n.SCOPE_TYPE = ? OR (n.SCOPE_TYPE = ? AND n.SCOPE_ID IN ("
				+ String.join(",", java.util.Collections.nCopies(projectIds.size(), "?")) + "))";
	}

	// Every recipient can read system app notifications, including server-side
	// callers that only know the recipient's id.
	private static List<String> withSystemAppScopes(List<String> accessibleProjectIds) {
		List<String> projectIds = accessibleProjectIds == null ? new ArrayList<>()
				: new ArrayList<>(accessibleProjectIds);
		for (String id : SYSTEM_APP_SCOPE_IDS) {
			if (!projectIds.contains(id)) {
				projectIds.add(id);
			}
		}
		return projectIds;
	}

	private static List<String> getAccessibleProjectIds(User user) {
		if (user == null) {
			return new ArrayList<>();
		}
		return SecurityProjectUtils.getUserProjectIdList(user, null, true, false, true).stream().distinct()
				.collect(java.util.stream.Collectors.toList());
	}

	private static String buildStateExistsSqlCondition(String alias, List<Pair<String, String>> recipientPairs,
			List<Object> parameters, String statePredicate) {
		List<String> pairConditions = new ArrayList<>();
		for (Pair<String, String> pair : recipientPairs) {
			if (pair == null || pair.getValue0() == null || pair.getValue1() == null) {
				continue;
			}
			pairConditions.add("(" + alias + ".USER_ID = ? AND " + alias + ".USER_TYPE = ?)");
			parameters.add(pair.getValue0());
			parameters.add(pair.getValue1());
		}
		if (pairConditions.isEmpty()) {
			pairConditions.add("1 = 0");
		}
		return "(" + String.join(" OR ", pairConditions) + ") AND " + statePredicate;
	}

	private static Pair<String, String> firstValidPair(List<Pair<String, String>> recipientPairs) {
		for (Pair<String, String> pair : recipientPairs) {
			if (pair != null && pair.getValue0() != null && pair.getValue1() != null) {
				return pair;
			}
		}
		return null;
	}

	private static void setParameters(PreparedStatement ps, List<Object> parameters) throws SQLException {
		for (int i = 0; i < parameters.size(); i++) {
			ps.setObject(i + 1, parameters.get(i));
		}
	}

	private static Long parseLong(String value) {
		if (value == null || value.trim().isEmpty()) {
			return null;
		}
		return ((Number) Double.parseDouble(value)).longValue();
	}

	private static String deriveType(String notificationType) {
		if (NotificationConstants.Type.USER_REQUEST.equalsIgnoreCase(notificationType)) {
			return NotificationConstants.Type.ACCESS_REQUEST;
		}
		return notificationType;
	}

	private static String deriveScopeType(String notificationSource) {
		if (NotificationConstants.APP_CATALOG.equalsIgnoreCase(notificationSource)) {
			return NotificationConstants.Scope.APP;
		}
		return NotificationConstants.Scope.SYSTEM;
	}

	private static String deriveSourceType(String notificationSource) {
		if (NotificationConstants.APP_CATALOG.equalsIgnoreCase(notificationSource)) {
			return NotificationConstants.Source.PROJECT;
		}
		if (notificationSource == null || notificationSource.trim().isEmpty()) {
			return NotificationConstants.Source.SYSTEM;
		}
		return NotificationConstants.Source.ENGINE;
	}

	private static String deriveLegacyNotificationSource(String sourceType, String scopeType) {
		if (NotificationConstants.Scope.APP.equalsIgnoreCase(scopeType)
				|| NotificationConstants.Source.PROJECT.equalsIgnoreCase(sourceType)) {
			return NotificationConstants.APP_CATALOG;
		}
		return sourceType;
	}

	private static String normalizePriority(String priority) {
		if (priority == null || priority.trim().isEmpty()) {
			return NotificationConstants.Priority.NORMAL;
		}
		if (NotificationConstants.Priority.MEDIUM.equalsIgnoreCase(priority)) {
			return NotificationConstants.Priority.NORMAL;
		}
		return priority.toUpperCase();
	}

	private static String normalizeDisplaySurface(String displaySurface) {
		if (displaySurface == null || displaySurface.trim().isEmpty()) {
			return NotificationConstants.DisplaySurface.BELL;
		}
		String normalized = displaySurface.trim().toUpperCase();
		if (NotificationConstants.DisplaySurface.isValid(normalized)) {
			return normalized;
		}
		return NotificationConstants.DisplaySurface.BELL;
	}

	private static String buildLegacyMetadata(String affectedUserId, String affectedUserType,
			String affectedUserPreviousRole, String affectedUserNewRole, String affectedUserEndDate,
			String legacyNotificationType, String legacyNotificationSource) {
		JsonObject metadata = new JsonObject();
		addJsonProperty(metadata, "affectedUserId", affectedUserId);
		addJsonProperty(metadata, "affectedUserType", affectedUserType);
		addJsonProperty(metadata, "affectedUserPreviousRole", affectedUserPreviousRole);
		addJsonProperty(metadata, "affectedUserNewRole", affectedUserNewRole);
		addJsonProperty(metadata, "affectedUserEndDate", affectedUserEndDate);
		addJsonProperty(metadata, "legacyNotificationType", legacyNotificationType);
		addJsonProperty(metadata, "legacyNotificationSource", legacyNotificationSource);
		return metadata.toString();
	}

	private static void addJsonProperty(JsonObject metadata, String key, String value) {
		if (value == null) {
			return;
		}
		metadata.addProperty(key, value);
	}

	private static JsonObject parseMetadata(String metadataJson) {
		if (metadataJson == null || metadataJson.trim().isEmpty()) {
			return new JsonObject();
		}
		try {
			JsonElement element = JsonParser.parseString(metadataJson);
			return element != null && element.isJsonObject() ? element.getAsJsonObject() : new JsonObject();
		} catch (Exception e) {
			classLogger.warn("Failed to parse notification metadata json", e);
			return new JsonObject();
		}
	}

	private static String getMetadataString(JsonObject metadata, String key) {
		JsonElement element = metadata.get(key);
		if (element == null || element.isJsonNull()) {
			return null;
		}
		return element.getAsString();
	}

	private static String getString(ResultSet rs, String column) throws SQLException {
		Object value = rs.getObject(column);
		if (value == null) {
			return null;
		}
		if (value instanceof Clob) {
			Clob clob = (Clob) value;
			return clob.getSubString(1L, (int) clob.length());
		}
		return String.valueOf(value);
	}

}
