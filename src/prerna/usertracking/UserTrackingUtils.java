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
package prerna.usertracking;

import java.sql.Timestamp;
import java.util.Set;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.RowsWithNoLoginTypeMigration;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.security.SessionIds;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class UserTrackingUtils {

	private static Logger classLogger = LogManager.getLogger(UserTrackingUtils.class);

	/**
	 * Records that the given databases were queried within an insight. No-op when
	 * user tracking is disabled.
	 *
	 * @param queriedDatabaseIds the ids of the databases/engines that were queried
	 * @param insightId          the insight the queries ran in
	 * @param projectId          the project owning the insight
	 */
	public static void addEngineUsage(Set<String> queriedDatabaseIds, String insightId, String projectId) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		EngineUsageUtils.add(queriedDatabaseIds, insightId, projectId);
	}

	/**
	 * Reconciles the databases recorded as used by an insight: newly used ones are
	 * added, still-used ones are refreshed, and ones no longer used are removed.
	 * No-op when user tracking is disabled.
	 *
	 * @param queriedDatabaseIds the ids of the databases/engines currently in use
	 * @param insightId          the insight the queries ran in
	 * @param projectId          the project owning the insight
	 */
	public static void updateEngineUsage(Set<String> queriedDatabaseIds, String insightId, String projectId) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		EngineUsageUtils.update(queriedDatabaseIds, insightId, projectId);
	}

	/**
	 * Removes all user-tracking rows for an engine (usage, views, and votes). No-op
	 * when user tracking is disabled. The three tables are cleared in one write on
	 * the shared executor, so the rows are removed from all of them or from none; a
	 * failure is logged and not thrown.
	 *
	 * @param engineId the id of the engine being deleted
	 */
	public static void deleteEngine(String engineId) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		String[] queries = { "DELETE FROM ENGINE_USES where ENGINEID = ?",
				"DELETE FROM ENGINE_VIEWS where ENGINEID = ?", "DELETE FROM USER_CATALOG_VOTES WHERE ENGINEID = ?" };
		try {
			QueryExecutionUtility.write(userTrackingDb, connection -> {
				for (String query : queries) {
					QueryExecutionUtility.executeUpdate(connection, query, ps -> {
						int index = 1;
						ps.setString(index++, engineId);
					});
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to delete user-tracking rows for engine {}", engineId, e);
		}
	}

	/**
	 * Removes engine-usage rows recorded for a project. No-op when user tracking is
	 * disabled.
	 *
	 * @param projectId the id of the project being deleted
	 */
	public static void deleteProject(String projectId) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		String query = "DELETE FROM ENGINE_USES WHERE PROJECTID = ?";

		try {
			QueryExecutionUtility.executeUpdate(userTrackingDb, query, ps -> {
				int index = 1;
				ps.setString(index++, projectId);
			});
		} catch (Exception e) {
			classLogger.error("Failed to delete user-tracking engine usage for project {}", projectId, e);
		}
	}

	/**
	 * Removes engine-usage rows recorded for a specific insight within a project.
	 * No-op when user tracking is disabled.
	 *
	 * @param projectId the project owning the insight
	 * @param insightId the id of the insight being deleted
	 */
	public static void deleteInsight(String projectId, String insightId) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		String query = "DELETE FROM ENGINE_USES WHERE PROJECTID = ? AND INSIGHTID = ?";

		try {
			QueryExecutionUtility.executeUpdate(userTrackingDb, query, ps -> {
				int index = 1;
				ps.setString(index++, projectId);
				ps.setString(index++, insightId);
			});
		} catch (Exception e) {
			classLogger.error("Failed to delete user-tracking engine usage for project {} insight {}", projectId,
					insightId, e);
		}
	}

	/**
	 * Records an email send attempt in the email tracking table. No-op when user
	 * tracking is disabled.
	 *
	 * @param toRecipients  the primary recipients
	 * @param ccRecipients  the cc recipients
	 * @param bccRecipients the bcc recipients
	 * @param from          the sender address
	 * @param subject       the email subject
	 * @param emailMessage  the email body
	 * @param isHtml        whether the body is HTML
	 * @param attachments   the attachment names/paths
	 * @param successful    whether the send succeeded
	 */
	public static void trackEmail(String[] toRecipients, String[] ccRecipients, String[] bccRecipients, String from,
			String subject, String emailMessage, boolean isHtml, String[] attachments, boolean successful) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();

		String query = "INSERT INTO EMAIL_TRACKING (ID, SENT_TIME, SUCCESSFUL, E_FROM, E_TO, E_CC, E_BCC, E_SUBJECT, BODY, ATTACHMENTS, IS_HTML) "
				+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
		try {
			QueryExecutionUtility.executeUpdate(userTrackingDb, query, ps -> {
				int index = 1;
				ps.setString(index++, UUID.randomUUID().toString());
				ps.setTimestamp(index++, Utility.getCurrentSqlTimestampUTC());
				ps.setBoolean(index++, successful);
				ps.setString(index++, from);

				userTrackingDb.getQueryUtil().setNullableLargeText(ps, index++,
						toRecipients == null ? null : String.join(", ", toRecipients));
				userTrackingDb.getQueryUtil().setNullableLargeText(ps, index++,
						ccRecipients == null ? null : String.join(", ", ccRecipients));
				userTrackingDb.getQueryUtil().setNullableLargeText(ps, index++,
						bccRecipients == null ? null : String.join(", ", bccRecipients));
				userTrackingDb.getQueryUtil().setNullableString(ps, index++, subject);
				userTrackingDb.getQueryUtil().setNullableLargeText(ps, index++, emailMessage);
				userTrackingDb.getQueryUtil().setNullableLargeText(ps, index++,
						attachments == null ? null : String.join(", ", attachments));

				ps.setBoolean(index++, isHtml);
			});
		} catch (Exception e) {
			classLogger.error("Failed to track email from {} (subject {}, successful={})", from, subject, successful,
					e);
		}
	}

	/**
	 * Records that a user opened an insight. No-op when user tracking is disabled.
	 *
	 * @param insightId the id of the opened insight
	 * @param opener    the id and login type of the user who opened it; the type is
	 *                  null when it is not known
	 * @param origin    where the open originated from
	 */
	public static void trackInsightOpen(String insightId, Pair<String, String> opener, String origin) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		String query = "INSERT INTO INSIGHT_OPENS (INSIGHTID, USERID, TYPE, OPENED_ON, ORIGIN) VALUES (?, ?, ?, ?, ?)";
		try {
			QueryExecutionUtility.executeUpdate(userTrackingDb, query, ps -> {
				int index = 1;
				ps.setString(index++, insightId);
				ps.setString(index++, opener.getValue0());
				userTrackingDb.getQueryUtil().setNullableString(ps, index++, opener.getValue1());
				ps.setTimestamp(index++, Utility.getCurrentSqlTimestampUTC());
				ps.setString(index++, origin);

				// execute
			});
		} catch (Exception e) {
			classLogger.error("Failed to track insight open for insight {} by user {} of type {} (origin {})",
					insightId, opener.getValue0(), opener.getValue1(), origin, e);
		}
	}

	/**
	 * Records a single query execution against a database, including its timing and
	 * whether it failed. No-op when user tracking is disabled.
	 *
	 * @param user          the user who ran the query; may be {@code null}
	 * @param databaseId    the database the query ran against
	 * @param queryExecuted the executed query text
	 * @param startTime     when execution started
	 * @param endTime       when execution finished; may be {@code null}
	 * @param executionTime total execution time in milliseconds; may be
	 *                      {@code null}
	 * @param failed        whether the query failed
	 */
	public static void trackQueryExecution(User user, String databaseId, String queryExecuted, Timestamp startTime,
			Timestamp endTime, Long executionTime, boolean failed) {
		trackQueryExecution(UUID.randomUUID().toString(), user, databaseId, queryExecuted, startTime, endTime,
				executionTime, failed);
	}

	/**
	 * Same as above, with the id the row is stored under chosen by the caller, so the same id can be
	 * attached to the statement itself (for example as a Databricks query tag).
	 *
	 * @param trackingId the id of the tracking row
	 */
	public static void trackQueryExecution(String trackingId, User user, String databaseId, String queryExecuted,
			Timestamp startTime, Timestamp endTime, Long executionTime, boolean failed) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		String insertQuery = "INSERT INTO QUERY_TRACKING "
				+ "(ID, USERID, USERTYPE, DATABASEID, QUERY_EXECUTED, START_TIME, END_TIME, TOTAL_EXECUTION_TIME, FAILED_EXECUTION) "
				+ "VALUES(?,?,?,?,?,?,?,?,?)";

		String userId = null;
		String userType = null;
		String id = trackingId;
		if (user != null) {
			Pair<String, String> userIdType = User.getPrimaryUserIdAndTypePair(user);
			userId = userIdType.getValue0();
			userType = userIdType.getValue1();
		}
		String trackingUserId = userId;
		String trackingUserType = userType;
		try {
			QueryExecutionUtility.executeUpdate(userTrackingDb, insertQuery, ps -> {
				int index = 1;
				ps.setString(index++, id);
				ps.setString(index++, trackingUserId);
				ps.setString(index++, trackingUserType);
				ps.setString(index++, databaseId);
				userTrackingDb.getQueryUtil().setNullableLargeText(ps, index++, queryExecuted);
				ps.setTimestamp(index++, startTime);
				if (endTime == null) {
					ps.setNull(index++, java.sql.Types.TIMESTAMP);
				} else {
					ps.setTimestamp(index++, endTime);
				}
				if (executionTime == null) {
					ps.setNull(index++, java.sql.Types.BIGINT);
				} else {
					ps.setLong(index++, executionTime);
				}
				ps.setBoolean(index++, failed);
			});
		} catch (Exception e) {
			classLogger.error("Failed to track query execution against database {} for user {} (failed={})", databaseId,
					userId, failed, e);
		}
	}

	/**
	 * Records one call to a billed function engine (AWS Textract or Transcribe) with the quantity
	 * AWS bills by. No-op when user tracking is disabled. The file's name and text are never stored.
	 *
	 * @param user         the user who ran it; may be {@code null}
	 * @param engineId     the function engine
	 * @param functionKind {@code TEXTRACT} or {@code TRANSCRIBE}
	 * @param detail       the Textract operation and features; may be {@code null}
	 * @param region       the AWS region the call went to; may be {@code null}
	 * @param startTime    when the call started
	 * @param endTime      when it finished
	 * @param failed       whether it failed
	 * @param pages        the pages Textract processed; {@code null} when not known
	 * @param audioMillis  the milliseconds of audio Transcribe processed; {@code null} when not known
	 */
	public static void trackFunctionExecution(User user, String engineId, String functionKind, String detail,
			String region, Timestamp startTime, Timestamp endTime, boolean failed, Long pages, Long audioMillis) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		String insertQuery = "INSERT INTO FUNCTION_TRACKING "
				+ "(ID, USERID, USERTYPE, ENGINEID, FUNCTION_KIND, DETAIL, REGION, START_TIME, END_TIME, "
				+ "TOTAL_EXECUTION_TIME, FAILED_EXECUTION, PAGES, AUDIO_MS) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)";
		String userId = null;
		String userType = null;
		if (user != null) {
			Pair<String, String> userIdType = User.getPrimaryUserIdAndTypePair(user);
			userId = userIdType.getValue0();
			userType = userIdType.getValue1();
		}
		String trackingUserId = userId;
		String trackingUserType = userType;
		String id = UUID.randomUUID().toString();
		try {
			QueryExecutionUtility.executeUpdate(userTrackingDb, insertQuery, ps -> {
				int index = 1;
				ps.setString(index++, id);
				ps.setString(index++, trackingUserId);
				ps.setString(index++, trackingUserType);
				ps.setString(index++, engineId);
				ps.setString(index++, functionKind);
				ps.setString(index++, detail);
				ps.setString(index++, region);
				ps.setTimestamp(index++, startTime);
				ps.setTimestamp(index++, endTime);
				ps.setLong(index++, endTime.getTime() - startTime.getTime());
				ps.setBoolean(index++, failed);
				if (pages == null) {
					ps.setNull(index++, java.sql.Types.BIGINT);
				} else {
					ps.setLong(index++, pages);
				}
				if (audioMillis == null) {
					ps.setNull(index++, java.sql.Types.BIGINT);
				} else {
					ps.setLong(index++, audioMillis);
				}
			});
		} catch (Exception e) {
			classLogger.error("Failed to track {} call of function engine {} for user {} (failed={})", functionKind,
					engineId, userId, failed, e);
		}
	}

	/**
	 * Registers a user login/session with the configured user tracker, which keeps
	 * the session's hash ({@link SessionIds#hash(String)}), never the session id.
	 * No-op when user tracking is disabled; logs and skips if no tracker is
	 * available.
	 *
	 * @param sessionId the HTTP session id
	 * @param ip        the originating client IP
	 * @param user      the user logging in
	 * @param ap        the auth provider the login was performed against
	 */
	public static void registerLogin(String sessionId, String ip, User user, AuthProvider ap) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		long start = System.currentTimeMillis();
		IUserTracking ut = UserTrackingFactory.getUserTrackingConnector();

		if (ut == null) {
			classLogger.error("Could not find user tracker. User Session/IP Data will not be saved.");
		} else {
			String sessionHash = SessionIds.hash(sessionId);
			try {
				ut.registerLogin(sessionHash, ip, user, ap);
			} catch (Exception e) {
				classLogger.error("Failed to register login user tracking for session {}", sessionHash, e);
			}
		}

		long end = System.currentTimeMillis();
		classLogger.info("registerLogin user tracking took {} ms", (end - start));
	}

	/**
	 * Marks the given session as ended with the configured user tracker, found by
	 * the session's hash, as it was registered. No-op when user tracking is
	 * disabled.
	 *
	 * @param sessionId the HTTP session id that ended
	 */
	public static void registerLogout(String sessionId) {
		if (!Utility.isUserTrackingEnabled()) {
			return;
		}
		IUserTracking ut = UserTrackingFactory.getUserTrackingConnector();
		if (ut == null) {
			throw new IllegalArgumentException("Could not find user tracker.");
		}
		ut.registerLogout(SessionIds.hash(sessionId));
	}

	// End of User tracking methods

	// ENGINE STUFF BELOW

	/**
	 * Ensures the user-tracking database is initialized: remakes the OWL when
	 * needed and creates or alters the tracking tables to match the expected
	 * schema.
	 *
	 * @throws Exception if the schema cannot be created or updated
	 */
	public static void initUserTrackerDatabase() throws Exception {
		IRDBMSEngine userTrackingDb = SystemEngineRegistry.getUserTrackingDb();
		UserTrackingOwlCreator utoc = new UserTrackingOwlCreator(userTrackingDb.getQueryUtil());
		if (utoc.needsRemake(userTrackingDb)) {
			utoc.remakeOwl(userTrackingDb);
		}

		QueryExecutionUtility.writeInStages(userTrackingDb,
				new JdbcStage("tables", "Creating the user tracking tables and columns",
						conn -> AbstractOwlCreator.syncSchema(userTrackingDb, conn, utoc.getDBSchema())));
		syncIndexes(userTrackingDb, utoc);
		AuditChainStore.initialize(userTrackingDb);
	}

	/**
	 * Gives the INSIGHT_OPENS rows stored with no login type the type of their user
	 * id's oldest login, on a thread of its own so startup does not wait for it.
	 * Each server types the users in its own random order, one commit per user
	 * ({@link RowsWithNoLoginTypeMigration#fillInBackground}). Call it after
	 * {@link #initUserTrackerDatabase()}.
	 */
	public static void fillInsightOpenLoginTypesInBackground() {
		RowsWithNoLoginTypeMigration.fillInBackground(SystemEngineRegistry.getUserTrackingDb(), "INSIGHT_OPENS",
				"USERID", "TYPE", null, null);
	}

	/**
	 * Creates the indexes the OWL creator declares: the audit trail and insight
	 * open indexes, ENGINE_VIEWS_ENGINE_DATE_UNIQUE, which keeps one ENGINE_VIEWS
	 * row per engine and day, and USER_CATALOG_VOTES_USER_ENGINE_UNIQUE, which
	 * keeps one vote per login and engine. The stages run on one connection, each
	 * committed before the next: the plain indexes first, so nothing after them
	 * holds them back, then the rows the unique keys refuse are cleared, as
	 * {@link EngineViewsUniqueKeyMigration} and
	 * {@link CatalogVotesUniqueKeyMigration} describe, then the unique keys are
	 * created. A failure stops the stages after it, is logged and never blocks
	 * startup; the next start runs the stages again.
	 *
	 * @param userTrackingDb the user tracking database
	 * @param owlCreator     the creator that declares the indexes
	 */
	static void syncIndexes(IRDBMSEngine userTrackingDb, UserTrackingOwlCreator owlCreator) {
		try {
			QueryExecutionUtility.writeInStages(userTrackingDb,
					new JdbcStage("indexes", "Creating the user tracking indexes",
							conn -> owlCreator.syncPlainIndexes(userTrackingDb, conn)),
					EngineViewsUniqueKeyMigration.removeKeylessRows(),
					EngineViewsUniqueKeyMigration.mergeDuplicateDays(),
					CatalogVotesUniqueKeyMigration.removeKeylessRows(),
					CatalogVotesUniqueKeyMigration.removeDuplicates(),
					new JdbcStage("unique keys", "Creating the user tracking unique keys",
							conn -> owlCreator.syncUniqueIndexes(userTrackingDb, conn)));
		} catch (Exception e) {
			classLogger.warn("Unable to create the user tracking indexes", e);
		}
	}

}
