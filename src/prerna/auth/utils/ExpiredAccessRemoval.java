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
package prerna.auth.utils;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditStatus;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserAuditTrailUtils.AuditEvent;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * Removes access whose end date has passed, from every table that keeps one: a
 * person's, a team's, an app's and another engine's access to an engine, a
 * person's and a team's access to a project or an insight, and a person's place
 * in a custom team. A removal takes the grant's usage limit with it, and the
 * audit trail records it as ended, with SEMOSS as the actor.
 *
 * <p>
 * Every server sweeps the tables once a minute, starting at a random point in
 * its second minute so the servers of a cluster sweep at different times. A row
 * is deleted only while its end date is still past, so access given again in
 * the meantime stays, and a row two servers find at once is recorded only by
 * the server whose delete removed it.
 * </p>
 */
public final class ExpiredAccessRemoval {

	private static final Logger classLogger = LogManager.getLogger(ExpiredAccessRemoval.class);

	private static final String EXPIRED = "EXPIRED";
	private static final Duration TICK = Duration.ofMinutes(1);
	private static final AtomicBoolean SCHEDULED = new AtomicBoolean();
	private static final ScheduledExecutorService SCHEDULE = Executors.newSingleThreadScheduledExecutor(runnable -> {
		Thread thread = new Thread(runnable, "expired-access-removal");
		thread.setDaemon(true);
		return thread;
	});

	/**
	 * A table that keeps an end date, by the access it holds, with the columns that
	 * name one of its rows. The resource the access is on comes first.
	 */
	enum AccessTable {
		/** A person's access to an engine: engine id, user id, login type */
		USER_ON_ENGINE("ENGINEPERMISSION", true, true, "ENGINEID", "USERID", "TYPE"),
		/** A team's access to an engine: engine id, team id, team type */
		TEAM_ON_ENGINE("GROUPENGINEPERMISSION", true, false, "ENGINEID", "ID", "TYPE"),
		/**
		 * An app's or an engine's access to an engine or a project: the target's id,
		 * the grantee's id, its catalog type
		 */
		ENGINE_ON_ENGINE("ENGINE2ENGINEPERMISSION", true, false, "ENGINEID", "GRANTEEENGINEID", "GRANTEEENGINETYPE"),
		/** A person's access to a project: project id, user id, login type */
		USER_ON_PROJECT("PROJECTPERMISSION", true, true, "PROJECTID", "USERID", "TYPE"),
		/** A team's access to a project: project id, team id, team type */
		TEAM_ON_PROJECT("GROUPPROJECTPERMISSION", true, false, "PROJECTID", "ID", "TYPE"),
		/**
		 * A person's access to an insight: project id, insight id, user id, login type
		 */
		USER_ON_INSIGHT("USERINSIGHTPERMISSION", true, true, "PROJECTID", "INSIGHTID", "USERID", "TYPE"),
		/** A team's access to an insight: project id, insight id, team id, team type */
		TEAM_ON_INSIGHT("GROUPINSIGHTPERMISSION", true, false, "PROJECTID", "INSIGHTID", "ID", "TYPE"),
		/** A person's place in a custom team: team id, user id, login type */
		MEMBER_OF_TEAM("CUSTOMGROUPASSIGNMENT", false, false, "GROUPID", "USERID", "TYPE");

		private final String tableName;
		private final boolean hasLevel;
		/**
		 * Whether the last key column is a person's login type, which is empty on a
		 * grant kept with none
		 */
		private final boolean hasLoginType;
		private final List<String> keyColumns;

		/**
		 * Describes one permission table to the sweep.
		 *
		 * @param tableName    the table's name
		 * @param hasLevel     whether its rows keep an access level
		 * @param hasLoginType whether the last key column is a person's login type
		 * @param keyColumns   the columns that name a row, the resource the access is
		 *                     on first
		 */
		AccessTable(String tableName, boolean hasLevel, boolean hasLoginType, String... keyColumns) {
			this.tableName = tableName;
			this.hasLevel = hasLevel;
			this.hasLoginType = hasLoginType;
			this.keyColumns = List.of(keyColumns);
		}

		/**
		 * The table's name in the security database.
		 *
		 * @return the name
		 */
		String tableName() {
			return this.tableName;
		}

		/**
		 * The columns that name one of the table's rows, the resource the access is on
		 * first.
		 *
		 * @return the columns, in the order a row's key keeps their values
		 */
		List<String> keyColumns() {
			return this.keyColumns;
		}
	}

	/**
	 * One row whose end date has passed.
	 *
	 * @param table   the table it is in
	 * @param key     the values of the table's key columns, in their order
	 * @param level   the access level it gave, or null for a team membership
	 * @param endDate when it ended
	 */
	record EndedRow(AccessTable table, List<String> key, Integer level, Timestamp endDate) {

		/**
		 * Names the row for the log when it cannot be removed.
		 *
		 * @return the table and the row's key
		 */
		String describe() {
			return this.table.tableName + " " + this.key;
		}
	}

	private ExpiredAccessRemoval() {
	}

	/**
	 * Starts removing ended access once a minute on this server. The first sweep
	 * runs between one and two minutes from now, at a random point, so servers
	 * started together do not sweep together. Calling it again does nothing.
	 */
	public static void startSchedule() {
		if (SCHEDULED.compareAndSet(false, true)) {
			long first = TICK.toSeconds() + ThreadLocalRandom.current().nextLong(TICK.toSeconds() + 1);
			SCHEDULE.scheduleWithFixedDelay(ExpiredAccessRemoval::runScheduledSweep, first, TICK.toSeconds(),
					TimeUnit.SECONDS);
		}
	}

	/**
	 * Runs one sweep and logs how many rows it removed. A failure is logged and
	 * never thrown, since the schedule stops after a run that throws.
	 */
	private static void runScheduledSweep() {
		try {
			int removed = removeAllEndedAccess();
			if (removed > 0) {
				classLogger.info("Removed {} grants whose end date has passed", removed);
			}
		} catch (RuntimeException e) {
			classLogger.error("Failed to remove the access whose end date has passed", e);
		}
	}

	/**
	 * Removes every row whose end date has passed, in every table that keeps one. A
	 * table that cannot be read is logged and skipped, so the others are still
	 * swept.
	 *
	 * @return how many rows this call removed
	 */
	static int removeAllEndedAccess() {
		int removed = 0;
		// Each table with end dates in turn: what people, teams, apps, agents and
		// engines were given access to, and who is in a custom team
		for (AccessTable table : AccessTable.values()) {
			List<EndedRow> endedRows;
			try {
				endedRows = readEndedRows(table);
			} catch (Exception e) {
				classLogger.error("Failed to read the rows of {} whose end date has passed", table.tableName, e);
				continue;
			}
			for (EndedRow row : endedRows) {
				// removeEndedRow checks the end date again as it deletes, so access given again
				// since the read is left in place
				if (removeEndedRow(row)) {
					removed++;
				}
			}
		}
		return removed;
	}

	/**
	 * Reads the rows of one table whose end date has passed. A row with a key
	 * column left empty cannot be named for its removal and is left out, apart from
	 * a person's login type, which a grant kept with none leaves empty.
	 *
	 * @param table the table
	 * @return its ended rows
	 * @throws Exception when the security database cannot be read
	 */
	static List<EndedRow> readEndedRows(AccessTable table) throws Exception {
		// The key columns, then the level on a table that keeps one, then the end
		// date, in the order toEndedRow reads them
		String columns = String.join(", ", table.keyColumns) + (table.hasLevel ? ", PERMISSION" : "") + ", ENDDATE";
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		List<EndedRow> rows = QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
				"SELECT " + columns + " FROM " + table.tableName + " WHERE ENDDATE IS NOT NULL AND ENDDATE <= ?",
				ps -> ps.setTimestamp(1, now), result -> toEndedRow(table, result));
		List<EndedRow> named = new ArrayList<>();
		for (EndedRow row : rows) {
			List<String> required = table.hasLoginType ? row.key().subList(0, row.key().size() - 1) : row.key();
			if (!required.contains(null)) {
				named.add(row);
			}
		}
		return named;
	}

	/**
	 * Reads one ended row from the columns {@link #readEndedRows} selects: the key,
	 * then the level on a table that keeps one, then the end date.
	 *
	 * @param table  the table the row is in
	 * @param result the result, on the row
	 * @return the row
	 * @throws Exception when a column cannot be read
	 */
	private static EndedRow toEndedRow(AccessTable table, ResultSet result) throws Exception {
		List<String> key = new ArrayList<>();
		for (int column = 1; column <= table.keyColumns.size(); column++) {
			key.add(result.getString(column));
		}
		int next = table.keyColumns.size() + 1;
		Integer level = null;
		if (table.hasLevel) {
			int value = result.getInt(next++);
			level = result.wasNull() ? null : value;
		}
		return new EndedRow(table, key, level, result.getTimestamp(next));
	}

	/**
	 * Removes one ended row, with the usage limit on it, and records it in the
	 * audit trail. The row is deleted only while its end date is still past.
	 *
	 * @param row the ended row
	 * @return whether this call removed it; false when it was given again, already
	 *         removed, or could not be removed
	 */
	static boolean removeEndedRow(EndedRow row) {
		AccessTable table = row.table();
		// Read before the delete takes them away, so the audit trail can name them
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = readUsageLimits(table, row.key());
		// The row's key, and its end date checked again, so access given again
		// since the row was read is left in place. An empty key value, only ever a
		// person's login type, matches an empty column.
		StringBuilder where = new StringBuilder();
		for (int i = 0; i < table.keyColumns.size(); i++) {
			where.append(table.keyColumns.get(i)).append(row.key().get(i) == null ? " IS NULL AND " : " = ? AND ");
		}
		where.append("ENDDATE IS NOT NULL AND ENDDATE <= ?");
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		int deleted;
		try {
			deleted = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
				int count = QueryExecutionUtility.executeUpdate(connection,
						"DELETE FROM " + table.tableName + " WHERE " + where, ps -> {
							int index = 1;
							for (String value : row.key()) {
								if (value != null) {
									ps.setString(index++, value);
								}
							}
							ps.setTimestamp(index, now);
						});
				// Only the delete that removed the row removes its limit, in the same
				// transaction
				if (count > 0) {
					deleteUsageLimit(connection, table, row.key());
				}
				return count;
			});
		} catch (Exception e) {
			classLogger.error("Failed to remove the ended access {}", row.describe(), e);
			return false;
		}
		// Another server removed the row first, or it was given again; either way
		// this call records nothing
		if (deleted == 0) {
			return false;
		}
		// After the commit, so the access and limits cached on this server are read
		// again
		AccessChangeVersion.markChanged();
		recordRemoval(table, row.key(), row.level(), row.endDate(), UserAuditTrailUtils.PERMISSION_EXPIRED_ACTION,
				EXPIRED);
		if (!limits.isEmpty()) {
			ModelUsageLimitAudit.recordRemovedBySemoss(row.key().get(0), limits, EXPIRED, true);
		}
		return true;
	}

	/**
	 * Removes the usage limit on a grant to a model that is being removed, in the
	 * caller's transaction: a person's Direct Limits of the grant's login type, or
	 * of none for a grant kept with none, a team's Team Limit, or an app's or an
	 * engine's limit. A grant on a project or an insight, or a team membership, has
	 * none.
	 *
	 * @param connection the security database connection, in the caller's
	 *                   transaction
	 * @param table      the table the grant is in
	 * @param key        the grant's key, the engine id first
	 * @throws Exception when the limit cannot be removed
	 */
	static void deleteUsageLimit(Connection connection, AccessTable table, List<String> key) throws Exception {
		// A person's limit goes with the grant of its login. A person's or a team's
		// grant on a project or an insight, and a team membership, have no limit
		switch (table) {
		case USER_ON_ENGINE ->
			SecurityModelUsageLimitUtils.deleteDirectLimits(connection, key.get(0), key.get(1), key.get(2));
		case TEAM_ON_ENGINE -> SecurityModelUsageLimitUtils.setLimit(connection,
				ModelUsageLimitKey.team(key.get(0), key.get(1), key.get(2)), null, null);
		case ENGINE_ON_ENGINE -> SecurityModelUsageLimitUtils.setLimit(connection,
				ModelUsageLimitKey.grantee(key.get(0), key.get(1), key.get(2)), null, null);
		default -> {
		}
		}
	}

	/**
	 * Reads the usage limits on a grant to a model, before the grant is removed,
	 * for the audit trail: a person's Direct Limits, a team's Team Limit, or an
	 * app's App Limit or an engine's Engine Limit. A grant to a project or an
	 * insight has none, and a read that fails gives none, so it never stops the
	 * removal.
	 *
	 * @param table the table the grant is in
	 * @param key   the grant's key, the engine id first
	 * @return the limits on the grant, by key
	 */
	static Map<ModelUsageLimitKey, ModelUsageLimit> readUsageLimits(AccessTable table, List<String> key) {
		ModelUsageLimitKey.Type type = switch (table) {
		case USER_ON_ENGINE -> ModelUsageLimitKey.Type.USER;
		case TEAM_ON_ENGINE -> ModelUsageLimitKey.Type.TEAM;
		case ENGINE_ON_ENGINE -> ModelUsageLimitKey.Type.ENGINE;
		default -> null;
		};
		if (type == null) {
			return Map.of();
		}
		String engineId = key.get(0);
		String subjectId = key.get(1);
		// A person, a team or a grantee is matched on its type too: a person's grant
		// kept with no login type has the limit kept with none
		String subjectType = key.get(2);
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = new LinkedHashMap<>();
		try {
			SecurityModelUsageLimitUtils.getEngineLimits(engineId).forEach((limitKey, limit) -> {
				if (limitKey.type() == type && engineId.equals(limitKey.engineId())
						&& subjectId.equals(limitKey.subjectId())
						&& Objects.equals(subjectType, limitKey.subjectType())) {
					limits.put(limitKey, limit);
				}
			});
		} catch (RuntimeException e) {
			classLogger.warn("Unable to read the usage limits on the access {} {}", table.tableName, key, e);
			return Map.of();
		}
		return limits;
	}

	/**
	 * Records access SEMOSS removed itself, with SEMOSS as the actor, on the
	 * engine, project or insight, naming the person, team, app or engine that had
	 * it and the level it gave, or a team member removed for a place in a custom
	 * team. Access whose end date passed is recorded as Access Ended. A failure to
	 * record is logged, since the access is already removed.
	 *
	 * @param table   the table the access was in
	 * @param key     the values of the table's key columns, in their order
	 * @param level   the access level it gave, or null when it is not known or is a
	 *                team membership
	 * @param endDate when it ended, or null when it had no end date
	 * @param action  the action to record, such as
	 *                {@link UserAuditTrailUtils#PERMISSION_EXPIRED_ACTION}, or null
	 *                for the event type's name
	 * @param reason  why SEMOSS removed it, such as EXPIRED
	 */
	static void recordRemoval(AccessTable table, List<String> key, Integer level, Timestamp endDate, String action,
			String reason) {
		try {
			AuditEvent event = new AuditEvent()
					.eventType(table == AccessTable.MEMBER_OF_TEAM ? AuditEventType.GROUP_MEMBER_REMOVE
							: AuditEventType.PERMISSION_DELETE)
					.action(action).status(AuditStatus.SUCCESS).systemActor();
			Map<String, Object> details = new LinkedHashMap<>();
			switch (table) {
			case USER_ON_ENGINE, TEAM_ON_ENGINE ->
				event.target(SecurityEngineUtils.getAuditTargetType(key.get(0)), key.get(0), null).context(null,
						key.get(0), null, null);
			case ENGINE_ON_ENGINE -> {
				// ENGINE2ENGINEPERMISSION also holds the grants a project gives, so an id
				// that is no engine but is a project is recorded on the project
				if (!SecurityEngineUtils.engineExists(key.get(0)) && SecurityProjectUtils.projectExists(key.get(0))) {
					event.target(AuditTargetType.PROJECT, key.get(0), null).context(key.get(0), null, null, null);
				} else {
					event.target(SecurityEngineUtils.getAuditTargetType(key.get(0)), key.get(0), null).context(null,
							key.get(0), null, null);
				}
			}
			case USER_ON_PROJECT, TEAM_ON_PROJECT ->
				event.target(AuditTargetType.PROJECT, key.get(0), null).context(key.get(0), null, null, null);
			case USER_ON_INSIGHT, TEAM_ON_INSIGHT ->
				event.target(AuditTargetType.INSIGHT, key.get(1), null).context(key.get(0), null, key.get(1), null);
			case MEMBER_OF_TEAM -> event.target(AuditTargetType.GROUP, key.get(0), key.get(0));
			}
			// A person is named by their id and login type, which a grant kept with
			// none leaves empty
			switch (table) {
			case USER_ON_ENGINE, USER_ON_PROJECT -> {
				event.subject(key.get(1), key.get(2), null);
				details.put("granteeId", key.get(1));
			}
			case USER_ON_INSIGHT -> {
				event.subject(key.get(2), key.get(3), null);
				details.put("granteeId", key.get(2));
			}
			case TEAM_ON_ENGINE, TEAM_ON_PROJECT -> {
				details.put("groupId", key.get(1));
				details.put("groupType", key.get(2));
			}
			case TEAM_ON_INSIGHT -> {
				details.put("groupId", key.get(2));
				details.put("groupType", key.get(3));
			}
			case ENGINE_ON_ENGINE -> {
				details.put("granteeEngineId", key.get(1));
				details.put("granteeEngineType", key.get(2));
			}
			case MEMBER_OF_TEAM -> {
				event.subject(key.get(1), key.get(2), null);
				details.put("groupType", SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE);
			}
			}
			details.put("reason", reason);
			if (endDate != null) {
				details.put("endDate", endDate.toLocalDateTime().toString());
			}
			if (level != null) {
				event.oldValue(Map.of("permission", AccessPermissionEnum.getLevelNameByIdOrReadOnly(level)));
			}
			UserAuditTrailUtils.recordEvent(event.details(details));
		} catch (RuntimeException e) {
			classLogger.warn("Unable to audit the removed access {} {}", table.tableName, key, e);
		}
	}
}
