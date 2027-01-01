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

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.utils.ExpiredAccessRemoval.AccessTable;
import prerna.auth.utils.SecurityUserUtils.Account;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * Gives each person's grant kept with no login type, on an engine, a project or
 * an insight, the login type of its user id, and its usage limit with it. A
 * grant whose id has a login of one type takes that type. A grant whose id has
 * logins of several types, or no account at all, cannot say whose it is and is
 * removed, with its usage limit, a log line and an audit event that give the
 * reason. A grant whose id has only an account kept with no login type, as the
 * first admin's is, waits for that person's first sign in, which gives the
 * account and its grants the type of that login.
 *
 * <p>
 * Runs at startup on every server, in two calls.
 * {@link #fillDirectLimitLoginTypes} types the usage limits when the security
 * database is loaded. {@link #typeOrRemoveUntypedGrants()} types or removes the
 * grants after the user tracking database is loaded, so the audit events are
 * kept. A grant two servers type together gets the same type, and a grant two
 * servers remove together is recorded only by the server whose delete removed
 * it.
 * </p>
 *
 * @deprecated 2026-12-09. Serves security databases started on releases from
 *             before grants stored a login type beside each user id. Every
 *             grant is saved with the type, so no new grant needs it. Remove
 *             it, with its two calls at startup, once no such database is left.
 */
@Deprecated
public final class PermissionTablesLoginTypeMigration {

	private static final Logger classLogger = LogManager.getLogger(PermissionTablesLoginTypeMigration.class);

	/** The reason recorded for a grant whose id has logins of several types */
	@Deprecated
	static final String SEVERAL_LOGIN_TYPES = "SEVERAL_LOGIN_TYPES";
	/** The reason recorded for a grant whose id has no account */
	@Deprecated
	static final String NO_ACCOUNT = "NO_ACCOUNT";

	/** The tables of a person's grants, whose last key column is the login type */
	private static final List<AccessTable> PERSON_GRANT_TABLES = List.of(AccessTable.USER_ON_ENGINE,
			AccessTable.USER_ON_PROJECT, AccessTable.USER_ON_INSIGHT);

	/**
	 * Gives each Direct Limit kept with no login type the login type of its user
	 * id, when the id has logins of exactly one type in SMSS_USER
	 */
	private static final String FILL_DIRECT_LOGIN_TYPES = "UPDATE MODELUSAGELIMIT SET SUBJECTTYPE = "
			+ "(SELECT MIN(U.TYPE) FROM SMSS_USER U WHERE U.ID = MODELUSAGELIMIT.SUBJECTID "
			+ "AND U.TYPE IS NOT NULL AND U.TYPE <> '') "
			+ "WHERE LIMITTYPE = ? AND ENGINEID IS NOT NULL AND SUBJECTTYPE IS NULL "
			+ "AND (SELECT COUNT(DISTINCT U.TYPE) FROM SMSS_USER U WHERE U.ID = MODELUSAGELIMIT.SUBJECTID "
			+ "AND U.TYPE IS NOT NULL AND U.TYPE <> '') = 1";

	/**
	 * A person's grant kept with no login type.
	 *
	 * @param table   the table it is in
	 * @param key     the values of the table's key columns, in their order, the
	 *                login type last and empty
	 * @param level   the access level it gives
	 * @param endDate when it ends, or null when it does not
	 */
	record UntypedGrant(AccessTable table, List<String> key, Integer level, Timestamp endDate) {

		/**
		 * The user id the grant is for, which is the key column before the login type.
		 *
		 * @return the user id
		 */
		String userId() {
			return this.key.get(this.key.size() - 2);
		}

		/**
		 * Names the grant in a log line.
		 *
		 * @return its table, and its key values other than the login type
		 */
		String describe() {
			return this.table.tableName() + " " + this.key.subList(0, this.key.size() - 1);
		}
	}

	/**
	 * What a fill did.
	 *
	 * @param typed   the grants given a login type
	 * @param removed the grants removed, since their ids have logins of several
	 *                types or no account
	 * @param waiting the grants left with no type until their person first signs in
	 */
	public record Result(int typed, int removed, int waiting) {
	}

	/**
	 * A Direct Limit kept with no login type: the limit on a person's grant on a
	 * model.
	 *
	 * @param engineId the model
	 * @param userId   the person's user id
	 */
	record UntypedDirectLimit(String engineId, String userId) {
	}

	/**
	 * The login types of an id's accounts.
	 *
	 * @param types the types of its accounts that have one: empty when it has only
	 *              accounts kept with no login type, null when it has no account
	 */
	private record Logins(Set<String> types) {

		/** An id with no account */
		static final Logins NONE = new Logins(null);

		/**
		 * The type of its only login, or null
		 *
		 * @return the login type, or null when the id has no account, no account with a
		 *         login type, or logins of several types
		 */
		String soleType() {
			return this.types != null && this.types.size() == 1 ? this.types.iterator().next() : null;
		}

		/**
		 * Why its rows with no login type are removed, or null when they are kept
		 *
		 * @return {@link #NO_ACCOUNT} or {@link #SEVERAL_LOGIN_TYPES}, or null
		 */
		String reasonToRemove() {
			if (this.types == null) {
				return NO_ACCOUNT;
			}
			return this.types.size() > 1 ? SEVERAL_LOGIN_TYPES : null;
		}
	}

	private PermissionTablesLoginTypeMigration() {

	}

	/**
	 * Gives each Direct Limit kept with no login type the login type of its user
	 * id, where the id has logins of exactly one type, in one write. Runs when
	 * startup loads the security database, before the grants are typed. A limit
	 * whose id has logins of several types or no account keeps no type until
	 * {@link #typeOrRemoveUntypedGrants()} removes it, and one whose id has only an
	 * account kept with no login type, as the first admin's is, waits for that
	 * person's first sign in. A failure is logged, and the next start tries again.
	 *
	 * @param securityDb the security database
	 */
	@Deprecated
	static void fillDirectLimitLoginTypes(IRDBMSEngine securityDb) {
		try {
			int filled = QueryExecutionUtility.write(securityDb,
					connection -> QueryExecutionUtility.executeUpdate(connection, FILL_DIRECT_LOGIN_TYPES,
							ps -> ps.setString(1, ModelUsageLimitKey.Type.USER.name())));
			if (filled > 0) {
				classLogger.info("Gave {} usage limits on people's grants their login type", filled);
				// The limits cached on this server are read again
				AccessChangeVersion.markChanged();
			}
		} catch (Exception e) {
			classLogger.warn("Unable to give the usage limits on people's grants their login type", e);
		}
	}

	/**
	 * Gives each person's grant kept with no login type the type of its id's login,
	 * or removes it when its id has logins of several types or no account, then
	 * removes the Direct Limits kept with no login type whose ids have logins of
	 * several types or no account. A table that cannot be read is logged and
	 * skipped, so the others are still filled.
	 *
	 * @return what it did
	 */
	@Deprecated
	public static Result typeOrRemoveUntypedGrants() {
		List<UntypedGrant> grants = new ArrayList<>();
		for (AccessTable table : PERSON_GRANT_TABLES) {
			try {
				grants.addAll(readUntypedGrants(table));
			} catch (Exception e) {
				classLogger.error("Failed to read the grants in {} kept with no login type", table.tableName(), e);
			}
		}
		Set<String> userIds = new HashSet<>();
		grants.forEach(grant -> userIds.add(grant.userId()));
		List<UntypedDirectLimit> limits = readUntypedDirectLimits();
		limits.forEach(limit -> userIds.add(limit.userId()));
		if (userIds.isEmpty()) {
			return new Result(0, 0, 0);
		}

		Map<String, Logins> loginsById;
		try {
			loginsById = readLogins(userIds);
		} catch (RuntimeException e) {
			classLogger.error("Failed to read the logins of the grants kept with no login type", e);
			return new Result(0, 0, 0);
		}

		int typed = 0;
		int removed = 0;
		int waiting = 0;
		for (UntypedGrant grant : grants) {
			Logins logins = loginsById.getOrDefault(grant.userId(), Logins.NONE);
			String reason = logins.reasonToRemove();
			if (reason != null) {
				if (removeGrant(grant, reason)) {
					removed++;
				}
			} else if (logins.soleType() != null) {
				if (typeGrant(grant, logins.soleType())) {
					typed++;
				}
			} else {
				waiting++;
			}
		}
		int removedLimits = 0;
		for (UntypedDirectLimit limit : limits) {
			String reason = loginsById.getOrDefault(limit.userId(), Logins.NONE).reasonToRemove();
			if (reason != null && removeDirectLimit(limit, reason)) {
				removedLimits++;
			}
		}
		if (removed > 0 || removedLimits > 0 || typed > 0) {
			// The grants decide who can use what and which limit applies, so the access
			// and limits cached on this server are read again
			AccessChangeVersion.markChanged();
		}

		Result result = new Result(typed, removed, waiting);
		if (typed > 0 || removed > 0 || waiting > 0 || removedLimits > 0) {
			classLogger.info(
					"Gave {} grants kept with no login type their user's login type, removed {} whose user ids have "
							+ "logins of several types or no account, and removed {} usage limits of such ids; {} wait "
							+ "for their user's first sign in",
					typed, removed, removedLimits, waiting);
		}
		return result;
	}

	/**
	 * Reads the grants of one table kept with no login type that name a user id.
	 *
	 * @param table the table
	 * @return its grants with no login type
	 * @throws Exception when the security database cannot be read
	 */
	@Deprecated
	static List<UntypedGrant> readUntypedGrants(AccessTable table) throws Exception {
		List<String> keyColumns = table.keyColumns();
		// The key columns, the level and the end date, as toUntypedGrant reads them
		String columns = String.join(", ", keyColumns) + ", PERMISSION, ENDDATE";
		return QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
				"SELECT " + columns + " FROM " + table.tableName() + " WHERE TYPE IS NULL AND USERID IS NOT NULL",
				QueryExecutionUtility.NO_PARAMETERS, result -> toUntypedGrant(table, result));
	}

	/**
	 * Reads one grant from a row of the query in {@link #readUntypedGrants}: the
	 * table's key columns, then the level, then the end date.
	 *
	 * @param table  the table the grant is in
	 * @param result the query's result, on the grant's row
	 * @return the grant
	 * @throws Exception when the row cannot be read
	 */
	private static UntypedGrant toUntypedGrant(AccessTable table, ResultSet result) throws Exception {
		int keySize = table.keyColumns().size();
		List<String> key = new ArrayList<>();
		for (int column = 1; column <= keySize; column++) {
			key.add(result.getString(column));
		}
		int value = result.getInt(keySize + 1);
		Integer level = result.wasNull() ? null : value;
		return new UntypedGrant(table, key, level, result.getTimestamp(keySize + 2));
	}

	/**
	 * Gives one grant the login type of its id. Only a grant that still has no type
	 * changes.
	 *
	 * @param grant the grant
	 * @param type  the login type to give it
	 * @return whether this call typed it; false when it was typed or removed since
	 *         it was read, or could not be typed
	 */
	private static boolean typeGrant(UntypedGrant grant, String type) {
		try {
			int count = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(),
					connection -> QueryExecutionUtility.executeUpdate(connection,
							"UPDATE " + grant.table().tableName() + " SET TYPE = ? WHERE " + untypedGrantMatches(grant),
							ps -> {
								int index = 1;
								ps.setString(index++, type);
								bindKey(ps, grant, index);
							}));
			return count > 0;
		} catch (Exception e) {
			classLogger.error("Failed to give the grant {} its login type", grant.describe(), e);
			return false;
		}
	}

	/**
	 * Removes one grant with no login type and its usage limit in one transaction,
	 * then logs and records the removal with its reason.
	 *
	 * @param grant  the grant
	 * @param reason why it is removed, {@link #NO_ACCOUNT} or
	 *               {@link #SEVERAL_LOGIN_TYPES}
	 * @return whether this call removed it; false when it was typed or removed
	 *         since it was read, or could not be removed
	 */
	private static boolean removeGrant(UntypedGrant grant, String reason) {
		AccessTable table = grant.table();
		// Read before the delete takes them away, so the audit trail can name them
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = ExpiredAccessRemoval.readUsageLimits(table, grant.key());
		int deleted;
		try {
			deleted = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
				int count = QueryExecutionUtility.executeUpdate(connection,
						"DELETE FROM " + table.tableName() + " WHERE " + untypedGrantMatches(grant),
						ps -> bindKey(ps, grant, 1));
				// Only the delete that removed the grant removes its limit, in its transaction
				if (count > 0) {
					ExpiredAccessRemoval.deleteUsageLimit(connection, table, grant.key());
				}
				return count;
			});
		} catch (Exception e) {
			classLogger.error("Failed to remove the grant {} kept with no login type", grant.describe(), e);
			return false;
		}
		if (deleted == 0) {
			return false;
		}
		classLogger.warn("Removed the grant {} kept with no login type: {}", grant.describe(), describe(reason));
		ExpiredAccessRemoval.recordRemoval(table, grant.key(), grant.level(), grant.endDate(), null, reason);
		if (!limits.isEmpty()) {
			ModelUsageLimitAudit.recordRemovedBySemoss(grant.key().get(0), limits, reason, true);
		}
		return true;
	}

	/**
	 * The condition that a row is the grant, still with no login type: its key
	 * columns other than the login type equal to the grant's.
	 *
	 * @param grant the grant
	 * @return the text of the condition, with a parameter for each value
	 *         {@link #bindKey} binds
	 */
	private static String untypedGrantMatches(UntypedGrant grant) {
		List<String> keyColumns = grant.table().keyColumns();
		StringBuilder where = new StringBuilder();
		for (String column : keyColumns.subList(0, keyColumns.size() - 1)) {
			where.append(column).append(" = ? AND ");
		}
		return where.append("TYPE IS NULL").toString();
	}

	/**
	 * Binds the grant's key values, other than the login type, from the given
	 * index.
	 *
	 * @param ps    the statement
	 * @param grant the grant
	 * @param first the index of the statement's first parameter for the key
	 * @throws Exception when a value cannot be bound
	 */
	private static void bindKey(PreparedStatement ps, UntypedGrant grant, int first) throws Exception {
		int index = first;
		for (String value : grant.key().subList(0, grant.key().size() - 1)) {
			ps.setString(index++, value);
		}
	}

	/**
	 * Reads the Direct Limits kept with no login type. A read that fails is logged
	 * and gives none, so the grants are still filled.
	 *
	 * @return the limits, each model and user id once
	 */
	private static List<UntypedDirectLimit> readUntypedDirectLimits() {
		try {
			return QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
					"SELECT DISTINCT ENGINEID, SUBJECTID FROM MODELUSAGELIMIT WHERE LIMITTYPE = ? "
							+ "AND ENGINEID IS NOT NULL AND SUBJECTID IS NOT NULL AND SUBJECTTYPE IS NULL",
					ps -> ps.setString(1, ModelUsageLimitKey.Type.USER.name()),
					rs -> new UntypedDirectLimit(rs.getString(1), rs.getString(2)));
		} catch (Exception e) {
			classLogger.error("Failed to read the usage limits kept with no login type", e);
			return List.of();
		}
	}

	/**
	 * Removes a Direct Limit kept with no login type, then logs and records the
	 * removal with its reason.
	 *
	 * @param limit  the limit
	 * @param reason why it is removed, {@link #NO_ACCOUNT} or
	 *               {@link #SEVERAL_LOGIN_TYPES}
	 * @return whether this call removed it; false when it was already removed or
	 *         could not be removed
	 */
	private static boolean removeDirectLimit(UntypedDirectLimit limit, String reason) {
		ModelUsageLimitKey key = ModelUsageLimitKey.direct(limit.engineId(), limit.userId(), null);
		ModelUsageLimit before;
		int deleted;
		try {
			// Read before the delete takes it away, so the audit trail can name it
			before = SecurityModelUsageLimitUtils.getEngineLimits(limit.engineId()).get(key);
			deleted = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(),
					connection -> SecurityModelUsageLimitUtils.deleteUntypedDirectLimit(connection, limit.engineId(),
							limit.userId()));
		} catch (Exception e) {
			classLogger.error("Failed to remove the usage limit of {} on model {} kept with no login type",
					limit.userId(), limit.engineId(), e);
			return false;
		}
		// Another server removed it first, or it went with its grant
		if (deleted == 0) {
			return false;
		}
		classLogger.warn("Removed the usage limit of {} on model {} kept with no login type: {}", limit.userId(),
				limit.engineId(), describe(reason));
		if (before != null) {
			ModelUsageLimitAudit.recordRemovedBySemoss(limit.engineId(), Map.of(key, before), reason, false);
		}
		return true;
	}

	/**
	 * Puts a removal's reason in words for a log line.
	 *
	 * @param reason {@link #NO_ACCOUNT} or {@link #SEVERAL_LOGIN_TYPES}
	 * @return the reason in words
	 */
	private static String describe(String reason) {
		return SEVERAL_LOGIN_TYPES.equals(reason) ? "its user id has logins of several types"
				: "its user id has no account";
	}

	/**
	 * Reads the logins of each id.
	 *
	 * @param userIds the user ids
	 * @return the logins by user id; an id with no account is not in the map
	 * @throws IllegalStateException when the security database cannot be read
	 */
	private static Map<String, Logins> readLogins(Set<String> userIds) {
		Map<String, Logins> loginsById = new HashMap<>();
		for (Account account : SecurityUserUtils.readAccounts(userIds)) {
			Logins logins = loginsById.computeIfAbsent(account.id(), id -> new Logins(new LinkedHashSet<>()));
			// an account kept with no login type is an account with no login yet
			if (account.hasLoginType()) {
				logins.types().add(account.type());
			}
		}
		return loginsById;
	}
}
