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

import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityUserUtils.Account;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;

/**
 * Fills the login type on rows that store a user id without one. A user is an
 * id and a login type, and rows written before a table stored the type keep
 * only the id. Each id takes the type of its oldest login in SMSS_USER
 * ({@link #oldestLoginTypes(Collection)}), which is its only login when it has
 * one. An id with no login keeps no type.
 *
 * <p>
 * The caller picks the fill by whether the server serves requests while it
 * runs. {@link #fillBeforeServing} types a table startup fills before the first
 * request, in one commit. {@link #fillWhileServing} types a table that requests
 * use while it runs, one user at a time in commits of a few hundred rows, so a
 * request waits for one commit at most.
 * </p>
 *
 * <p>
 * Only rows with no type change, and every server gives a row the same type, so
 * a fill can run on every startup and on several servers at once: a row two
 * servers reach together is typed once, the same way.
 * </p>
 *
 * @deprecated 2026-12-09. Serves databases started on releases from before
 *             their tables stored a login type beside each user id. Every write
 *             stores the type with the id, so no new row needs it. Remove it,
 *             with its calls at startup, once no such database is left.
 */
@Deprecated
public final class RowsWithNoLoginTypeMigration {

	private static final Logger classLogger = LogManager.getLogger(RowsWithNoLoginTypeMigration.class);

	/**
	 * The most rows a background fill types in one commit; also within the 1000
	 * values some databases allow in an IN list
	 */
	private static final int ROWS_PER_COMMIT = 500;

	// the oldest account first, by when it was made, then by login type, so every
	// server picks the same one; an account with no creation time comes last
	private static final Comparator<Account> OLDEST_FIRST = Comparator
			.comparing(Account::created, Comparator.nullsLast(Comparator.naturalOrder())).thenComparing(Account::type);

	/**
	 * What a fill did.
	 *
	 * @param filled  the rows given a login type
	 * @param untyped the rows that still have none, since their ids have no login
	 */
	public record Result(int filled, int untyped) {
	}

	private RowsWithNoLoginTypeMigration() {

	}

	/**
	 * Gives each row of a table whose login type is empty the type of its id's
	 * oldest login, in one commit, for a table startup fills before the server
	 * serves requests. Every row it types stays locked until that commit, so a
	 * table that requests use while it runs takes {@link #fillWhileServing}
	 * instead. A failure is logged and the rows keep no type.
	 *
	 * @param engine     the database that holds the table
	 * @param table      the table, such as ROOM
	 * @param idColumn   the user id column, such as USER_ID
	 * @param typeColumn the login type column, such as USER_TYPE
	 * @return the rows filled and the rows still without a type; both are 0 when
	 *         the fill failed
	 */
	@Deprecated
	public static Result fillBeforeServing(IRDBMSEngine engine, String table, String idColumn, String typeColumn) {
		String untypedRows = untypedRows(table, idColumn, typeColumn);
		try {
			List<String> ids = QueryExecutionUtility.queryList(engine, "SELECT DISTINCT " + idColumn + untypedRows,
					ps -> {
					}, rs -> rs.getString(1));
			if (ids.isEmpty()) {
				return new Result(0, 0);
			}

			int filled = 0;
			Map<String, String> oldestTypes = oldestLoginTypes(ids);
			if (!oldestTypes.isEmpty()) {
				int[] counts = QueryExecutionUtility
						.executeBatch(
								engine, "UPDATE " + table + " SET " + typeColumn + " = ? WHERE " + idColumn
										+ " = ? AND " + typeColumn + " IS NULL",
								oldestTypes.entrySet(), (ps, login) -> {
									ps.setString(1, login.getValue());
									ps.setString(2, login.getKey());
								});
				for (int count : counts) {
					filled += Math.max(count, 0);
				}
			}

			Integer untyped = QueryExecutionUtility.queryOne(engine, "SELECT COUNT(*)" + untypedRows, ps -> {
			}, rs -> rs.getInt(1));
			Result result = new Result(filled, untyped == null ? 0 : untyped);
			if (result.filled() > 0 || result.untyped() > 0) {
				classLogger.info("Gave {} {} rows their login type; {} rows keep none, since their ids have no login",
						result.filled(), table, result.untyped());
			}
			return result;
		} catch (Exception e) {
			classLogger.warn("Unable to fill the login type on {} rows", table, e);
			return new Result(0, 0);
		}
	}

	/**
	 * Gives the rows of a large table whose login type is empty the type of their
	 * id's oldest login ({@link #fillWhileServing}), on a thread of its own, so
	 * startup does not wait for it. Rows wait for their type until the thread
	 * reaches their user.
	 *
	 * @param engine     the database that holds the table
	 * @param table      the table, such as MESSAGE
	 * @param idColumn   the user id column, such as USER_ID
	 * @param typeColumn the login type column, such as USER_TYPE
	 * @param keyColumn  a column that names one row, such as MESSAGE_ID, so a
	 *                   user's rows are typed a part at a time; null when the table
	 *                   has none, and each user's rows are typed at once
	 * @param markColumn a boolean column set to true on each row typed, in the same
	 *                   update, so readers can still tell the rows logged with no
	 *                   login type, such as LOGGED_BEFORE_COST; null for none
	 */
	@Deprecated
	public static void fillInBackground(IRDBMSEngine engine, String table, String idColumn, String typeColumn,
			String keyColumn, String markColumn) {
		Thread thread = new Thread(() -> fillWhileServing(engine, table, idColumn, typeColumn, keyColumn, markColumn),
				"rows-with-no-login-type-backfill-" + table.toLowerCase());
		thread.setDaemon(true);
		thread.start();
	}

	/**
	 * Gives each row of a table whose login type is empty the type of its id's
	 * oldest login, one user at a time on the caller's thread, for a table that
	 * requests use while it runs. A user's rows are typed in commits of at most
	 * {@value #ROWS_PER_COMMIT} rows when the table has a key column, so a request
	 * waits for one commit at most, and a stop keeps every commit made. The ids
	 * with rows to type are read once and shuffled, so servers that start together
	 * mostly work on different users; a user two servers reach together is typed
	 * once, since only rows with no type change. A user whose rows cannot be typed
	 * is logged and skipped, and the next startup tries again.
	 *
	 * @param engine     the database that holds the table
	 * @param table      the table, such as MESSAGE
	 * @param idColumn   the user id column, such as USER_ID
	 * @param typeColumn the login type column, such as USER_TYPE
	 * @param keyColumn  a column that names one row, or null
	 * @param markColumn a boolean column set to true on each row typed, or null
	 * @return the rows typed
	 */
	@Deprecated
	public static int fillWhileServing(IRDBMSEngine engine, String table, String idColumn, String typeColumn,
			String keyColumn, String markColumn) {
		List<String> ids;
		Map<String, String> oldestTypes;
		try {
			ids = QueryExecutionUtility.queryList(engine,
					"SELECT DISTINCT " + idColumn + untypedRows(table, idColumn, typeColumn), ps -> {
					}, rs -> rs.getString(1));
			oldestTypes = oldestLoginTypes(ids);
		} catch (Exception e) {
			classLogger.warn("Unable to read the users of the {} rows with no login type", table, e);
			return 0;
		}
		Collections.shuffle(ids);
		int filled = 0;
		int usersWithoutLogin = 0;
		for (String id : ids) {
			String type = oldestTypes.get(id);
			if (type == null) {
				usersWithoutLogin++;
				continue;
			}
			try {
				filled += fillUser(engine, table, idColumn, typeColumn, keyColumn, markColumn, id, type);
			} catch (Exception e) {
				classLogger.warn("Unable to give the {} rows of user {} their login type", table, id, e);
			}
		}
		if (filled > 0 || usersWithoutLogin > 0) {
			classLogger.info("Gave {} {} rows their login type; the rows of {} users keep none, since their ids "
					+ "have no login", filled, table, usersWithoutLogin);
		}
		return filled;
	}

	/**
	 * The login type of each id's oldest account in SMSS_USER, by when the account
	 * was made: the type of its only login when it has one. Accounts kept with no
	 * login type are passed over, so a row of an id two providers issued goes to
	 * the login the id had first.
	 *
	 * @param userIds the ids to look up
	 * @return each id that has a login, with the type of its oldest; an id with no
	 *         login is left out
	 * @throws IllegalStateException when the security database cannot be read
	 */
	@Deprecated
	static Map<String, String> oldestLoginTypes(Collection<String> userIds) {
		Map<String, Account> oldest = new HashMap<>();
		for (Account account : SecurityUserUtils.readAccounts(userIds)) {
			if (account.hasLoginType()) {
				oldest.merge(account.id(), account,
						(kept, other) -> OLDEST_FIRST.compare(kept, other) <= 0 ? kept : other);
			}
		}
		Map<String, String> types = new HashMap<>();
		oldest.forEach((id, account) -> types.put(id, account.type()));
		return types;
	}

	/**
	 * Types one user's rows that have no login type, and marks them when the table
	 * has a mark column: a part at a time when the table has a key column, else all
	 * at once.
	 *
	 * @return the rows typed
	 * @throws Exception when a query fails
	 */
	private static int fillUser(IRDBMSEngine engine, String table, String idColumn, String typeColumn, String keyColumn,
			String markColumn, String id, String type) throws Exception {
		String mark = markColumn == null ? "" : ", " + markColumn + " = TRUE";
		String typeUntypedRows = "UPDATE " + table + " SET " + typeColumn + " = ?" + mark + " WHERE " + idColumn
				+ " = ? AND " + typeColumn + " IS NULL";
		if (keyColumn == null) {
			return QueryExecutionUtility.executeUpdate(engine, typeUntypedRows, ps -> {
				ps.setString(1, type);
				ps.setString(2, id);
			});
		}
		int filled = 0;
		while (true) {
			List<String> keys = QueryExecutionUtility.queryList(engine, "SELECT " + keyColumn + " FROM " + table
					+ " WHERE " + idColumn + " = ? AND " + typeColumn + " IS NULL", ps -> {
						ps.setString(1, id);
						ps.setMaxRows(ROWS_PER_COMMIT);
					}, rs -> rs.getString(1));
			// a row with no key cannot be named, and keeps no type
			keys.removeIf(Objects::isNull);
			if (keys.isEmpty()) {
				return filled;
			}
			String placeholders = String.join(", ", Collections.nCopies(keys.size(), "?"));
			int count = QueryExecutionUtility.executeUpdate(engine,
					typeUntypedRows + " AND " + keyColumn + " IN (" + placeholders + ")", ps -> {
						int index = 1;
						ps.setString(index++, type);
						ps.setString(index++, id);
						for (String key : keys) {
							ps.setString(index++, key);
						}
					});
			filled += count;
			// Fewer rows than a part are the user's last. None typed means another
			// server is typing this user's rows, and it finishes them
			if (keys.size() < ROWS_PER_COMMIT || count == 0) {
				return filled;
			}
		}
	}

	private static String untypedRows(String table, String idColumn, String typeColumn) {
		return " FROM " + table + " WHERE " + typeColumn + " IS NULL AND " + idColumn + " IS NOT NULL";
	}
}
