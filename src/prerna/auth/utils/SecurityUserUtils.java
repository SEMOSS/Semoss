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
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.google.common.collect.Lists;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

public class SecurityUserUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityUserUtils.class);

	// ids looked up per query when reading login types
	private static final int LOGIN_TYPE_BATCH_SIZE = 500;

	// the oldest account first, by when it was made, then by login type, so every
	// server picks the same one; an account with no record of when it was made
	// comes last
	private static final Comparator<Account> OLDEST_FIRST = Comparator
			.comparing(Account::created, Comparator.nullsLast(Comparator.naturalOrder())).thenComparing(Account::type);

	/**
	 * One account in SMSS_USER.
	 *
	 * @param id      the user id
	 * @param type    the login type, such as NATIVE; empty or null for an account
	 *                kept with none, such as the initial admin's before they first
	 *                sign in
	 * @param created when the account was made, or null when it is not recorded
	 */
	record Account(String id, String type, Timestamp created) {

		/**
		 * Whether the account has a login type.
		 *
		 * @return true when its type is not empty
		 */
		boolean hasLoginType() {
			return !ValueUtils.isBlank(this.type);
		}
	}

	/**
	 * Get the metadata for a specific user
	 * 
	 * @param userId
	 * @param userType
	 * @param metaKeys
	 * @param ignoreMarkdown
	 * @return
	 */
	public static Map<String, Collection<String>> getAggregateUserMetadata(String userId, AuthProvider userType,
			List<String> metaKeys, boolean ignoreMarkdown) {
		Map<String, Collection<String>> retMap = new HashMap<String, Collection<String>>();
		try (IRawSelectWrapper wrapper = getUserMetadataWrapper(Lists.newArrayList(userId),
				Lists.newArrayList(userType), metaKeys, ignoreMarkdown)) {
			while (wrapper.hasNext()) {
				Object[] data = wrapper.next().getValues();
				String metaKey = (String) data[2];
				String metaValue = (String) data[3];

				if (retMap.containsKey(metaKey)) {
					retMap.get(metaKey).add(metaValue);
				} else {
					retMap.put(metaKey, Lists.newArrayList(metaValue));
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve aggregate user metadata.", e);
		}

		return retMap;
	}

	/**
	 * 
	 * @param metakey
	 * @return
	 */
	public static List<Map<String, Object>> getMetakeyOptions(Collection<String> metakeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERMETAKEYS__METAKEY", "metakey"));
		qs.addSelector(new QueryColumnSelector("USERMETAKEYS__SINGLEMULTI", "single_multi"));
		qs.addSelector(new QueryColumnSelector("USERMETAKEYS__DISPLAYORDER", "display_order"));
		qs.addSelector(new QueryColumnSelector("USERMETAKEYS__DISPLAYOPTIONS", "display_options"));
		qs.addSelector(new QueryColumnSelector("USERMETAKEYS__DEFAULTVALUES", "display_values"));
		if (metakeys != null && !metakeys.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETAKEYS__METAKEY", "==", metakeys));
		}
		qs.addOrderBy("USERMETAKEYS__DISPLAYORDER");
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get the wrapper for additional user metadata
	 * 
	 * @param userIds
	 * @param userTypes
	 * @param metaKeys
	 * @param ignoreMarkdown
	 * @return
	 * @throws Exception
	 */
	public static IRawSelectWrapper getUserMetadataWrapper(Collection<String> userIds,
			Collection<AuthProvider> userTypes, List<String> metaKeys, boolean ignoreMarkdown) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("USERMETA__USERID"));
		qs.addSelector(new QueryColumnSelector("USERMETA__TYPE"));
		qs.addSelector(new QueryColumnSelector("USERMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("USERMETA__METAVALUE"));
		qs.addSelector(new QueryColumnSelector("USERMETA__METAORDER"));
		// filters
		if (userIds != null && !userIds.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETA__USERID", "==", userIds));
		}
		if (userTypes != null && !userTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETA__TYPE", "==", userTypes));
		}
		if (metaKeys != null && !metaKeys.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETA__METAKEY", "==", metaKeys));
		}
		// exclude markdown metadata due to potential large data size
		if (ignoreMarkdown) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETA__METAKEY", "!=", Constants.MARKDOWN));
		}
		// order
		qs.addOrderBy("USERMETA__METAORDER");
		IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		return wrapper;
	}

	/**
	 * Update user information.
	 * 
	 * @param user
	 * @param userInfo
	 * @return
	 * @throws IllegalArgumentException
	 */
	public static boolean editUser(User user, Map<String, Object> userInfo) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Pair<String, String> loggedInUser = User.getPrimaryUserIdAndTypePair(user);

		String userId = loggedInUser.getValue0();
		String userType = loggedInUser.getValue1();

		// input fields
		String name = userInfo.get("name") != null ? userInfo.get("name").toString().trim() : "";
		String email = userInfo.get("newEmail") != null ? userInfo.get("newEmail").toString().trim().toLowerCase() : "";

		if (email != null && !email.isEmpty()) {
			try {
				validEmail(email, false);
			} catch (Exception e) {
				classLogger.error("Unable to update user.", e);
				throw new IllegalArgumentException("Email " + email + " is not valid");
			}
		}

		// Both columns are written, so a name or email left out of userInfo is
		// saved as an empty string
		String[] whereCol = { "ID", "TYPE" };
		String[] columnsToUpdate = new String[] { "EMAIL", "NAME" };
		String editUserQuery = securityDb.getQueryUtil().createUpdatePreparedStatementString("SMSS_USER",
				columnsToUpdate, whereCol);
		int updateCount = 0;

		try {
			updateCount = QueryExecutionUtility.write(securityDb, connection -> {
				return QueryExecutionUtility.executeUpdate(connection, editUserQuery, editUserPs -> {
					int i = 1;
					editUserPs.setString(i++, email);
					editUserPs.setString(i++, name);
					// Where
					editUserPs.setString(i++, userId);
					editUserPs.setString(i++, userType);
				});
			});
		} catch (Exception e) {
			classLogger.error("Unable to update user.", e);
			throw new IllegalArgumentException(e.getMessage());
		}
		if (updateCount > 0) {
			return true;
		}
		return false;
	}

	/**
	 * 
	 * @return
	 */
	public static List<String> getAllMetakeys() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERMETAKEYS__METAKEY"));
		List<String> metakeys = QueryExecutionUtility.flushToListString(securityDb, qs);
		return metakeys;
	}

	/**
	 * 
	 * @param metaoptions
	 * @return
	 */
	public static boolean updateMetakeyOptions(List<Map<String, Object>> metaoptions) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			return QueryExecutionUtility.write(securityDb, connection -> {
				// first truncate table clean
				String truncateSql = "DELETE FROM USERMETAKEYS WHERE 1=1";
				QueryExecutionUtility.executeUpdate(connection, truncateSql, QueryExecutionUtility.NO_PARAMETERS);
				try (PreparedStatement insertPs = connection
						.prepareStatement(securityDb.getQueryUtil().createInsertPreparedStatementString("USERMETAKEYS",
								new String[] { Constants.METAKEY, Constants.SINGLE_MULTI, Constants.DISPLAY_ORDER,
										Constants.DISPLAY_OPTIONS, Constants.DEFAULT_VALUES }))) {
					// then insert latest options
					for (int i = 0; i < metaoptions.size(); i++) {
						Map<String, Object> m = metaoptions.get(i);
						insertPs.setString(1, (String) m.get("metakey"));
						insertPs.setString(2, (String) m.get("single_multi"));
						Number n = ((Number) m.get("display_order"));
						if (n == null) {
							insertPs.setNull(3, java.sql.Types.INTEGER);
						} else {
							insertPs.setInt(3, n.intValue());
						}
						insertPs.setString(4, (String) m.get("display_options"));
						insertPs.setString(5, (String) m.get("display_values"));
						insertPs.addBatch();
					}
					insertPs.executeBatch();

					return true;
				}
			});
		} catch (Exception e) {
			classLogger.error("Unable to update metakey options.", e);
		}
		return false;
	}

	/**
	 * Update the current user's metadata
	 * 
	 * @param user
	 * @param metaKey
	 * @param val
	 */
	public static void updateUserMetadata(User user, String metaKey, Object val) {
		AccessToken token = user.getPrimaryLoginToken();
		updateUserMetadata(token, metaKey, val);
		loadUserMetadata(token);
	}

	/**
	 * Update the current user's metadata
	 * 
	 * @param user
	 * @param metaKey
	 * @param val
	 */
	public static void updateUserMetadata(AccessToken token, String metaKey, Object val) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				String userId = token.getId();
				String userType = token.getProvider().getLabel();
				// Replace the key's values in one transaction: delete the login's rows
				// for the key, then insert each value with its position as METAORDER
				String deleteQ = "DELETE FROM USERMETA WHERE USERID=? AND TYPE=? AND METAKEY=?";

				QueryExecutionUtility.executeUpdate(connection, deleteQ, ps -> {
					ps.setString(1, userId);
					ps.setString(2, userType);
					ps.setString(3, metaKey);
				});

				// now we do the new insert with the order of the tags
				String query = securityDb.getQueryUtil().createInsertPreparedStatementString("USERMETA",
						new String[] { "USERID", "TYPE", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					// A collection saves one row per value, and any other value one row
					List<Object> values = new ArrayList<>();
					if (val instanceof Collection) {
						values.addAll((Collection<Object>) val);
					} else {
						values.add(val);
					}

					for (int i = 0; i < values.size(); i++) {
						int parameterIndex = 1;
						Object fieldVal = values.get(i);

						ps.setString(parameterIndex++, userId);
						ps.setString(parameterIndex++, userType);
						ps.setString(parameterIndex++, metaKey);
						ps.setString(parameterIndex++, fieldVal + "");
						ps.setInt(parameterIndex++, i);
						ps.addBatch();
					}
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Unable to update user metadata.", e);
		}
	}

	/**
	 * Load the user metadata from the db and set into the User object
	 * 
	 * @param user
	 */
	public static void loadUserMetadata(AccessToken token) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String userId = token.getId();
		String userType = token.getProvider().getLabel();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("USERMETA__METAVALUE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETA__USERID", "==", userId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERMETA__TYPE", "==", userType));
		qs.addOrderBy("USERMETA__METAORDER");

		Map<String, Collection<String>> metadata = new HashMap<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object[] data = wrapper.next().getValues();
				String metaKey = (String) data[0];
				String metaValue = (String) data[1];
				if (metaValue == null) {
					continue;
				}

				if (metadata.containsKey(metaKey)) {
					Collection<String> array = metadata.get(metaKey);
					array.add(metaValue);
				} else {
					List<String> array = new ArrayList<>();
					array.add(metaValue);
					metadata.put(metaKey, array);
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to load user metadata.", e);
		}

		token.setMeta(metadata);
	}

	/**
	 * Update the current user's metadata
	 * 
	 * @param user
	 * @param metadata
	 */
	public static void updateUserMetadata(User user, Map<String, Collection<String>> metadata) {
		AccessToken token = user.getPrimaryLoginToken();
		updateUserMetadata(token, metadata);
		loadUserMetadata(token);
	}

	/**
	 * Update the current user's metadata
	 * 
	 * @param user
	 * @param metaKey
	 * @param val
	 */
	public static void updateUserMetadata(AccessToken token, Map<String, Collection<String>> metadata) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				String userId = token.getId();
				String userType = token.getProvider().getLabel();
				// Replace the values of every key given, in one transaction; keys not
				// in the map keep their values
				String deleteQ = "DELETE FROM USERMETA WHERE USERID=? AND TYPE=? AND METAKEY=?";

				QueryExecutionUtility.executeBatch(connection, deleteQ, metadata.keySet(), (ps, metaKey) -> {
					ps.setString(1, userId);
					ps.setString(2, userType);
					ps.setString(3, metaKey);
				});

				// now we do the new insert with the order of the tags
				String query = securityDb.getQueryUtil().createInsertPreparedStatementString("USERMETA",
						new String[] { "USERID", "TYPE", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					for (String metaKey : metadata.keySet()) {
						Collection<String> values = metadata.get(metaKey);

						int counter = 0;
						Iterator<String> it = values.iterator();
						while (it.hasNext()) {
							int parameterIndex = 1;
							Object fieldVal = it.next();
							ps.setString(parameterIndex++, userId);
							ps.setString(parameterIndex++, userType);
							ps.setString(parameterIndex++, metaKey);
							ps.setString(parameterIndex++, fieldVal + "");
							ps.setInt(parameterIndex++, counter++);
							ps.addBatch();
						}
					}
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Unable to update user metadata.", e);
		}
	}

	/**
	 * The name and email of each user, by id and login type. A user's name falls
	 * back to their username when they have none. A user with a login type is the
	 * account with that id and type, or else the account with the id and no login
	 * type. A user with no login type is the account with the id, the first one
	 * read when the id has several.
	 *
	 * @param users each user's id and login type, the type null when not known
	 * @return each user's name and email, in that order, keyed by the user as
	 *         given; a user with no account is left out
	 */
	public static Map<Pair<String, String>, String[]> getNamesAndEmails(Collection<Pair<String, String>> users) {
		Map<Pair<String, String>, String[]> found = new HashMap<>();
		if (users == null || users.isEmpty()) {
			return found;
		}
		Set<Pair<String, String>> wanted = new HashSet<>(users);
		Set<String> ids = new LinkedHashSet<>();
		for (Pair<String, String> user : wanted) {
			ids.add(user.getValue0());
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// Look the ids up 500 at a time, then match each row to the users asked for,
		// since one id can have rows for several login types
		for (List<String> batch : Lists.partition(new ArrayList<>(ids), 500)) {
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", batch));
			try {
				for (String[] row : QueryExecutionUtility.queryList(securityDb, qs,
						rs -> new String[] { rs.getString("ID"), rs.getString("TYPE"), rs.getString("NAME"),
								rs.getString("USERNAME"), rs.getString("EMAIL") })) {
					String id = row[0];
					String type = ValueUtils.trimToNull(row[1]);
					String name = row[2] != null && !row[2].isBlank() ? row[2] : row[3];
					String[] nameAndEmail = new String[] { name, row[4] };
					if (type == null) {
						// an account with no login type stands for its id under any login type,
						// unless the id's account with that type is read
						for (Pair<String, String> user : wanted) {
							if (id.equals(user.getValue0())) {
								found.putIfAbsent(user, nameAndEmail);
							}
						}
						continue;
					}
					Pair<String, String> exact = Pair.with(id, type);
					if (wanted.contains(exact)) {
						found.put(exact, nameAndEmail);
					}
					Pair<String, String> untyped = Pair.with(id, null);
					if (wanted.contains(untyped)) {
						found.putIfAbsent(untyped, nameAndEmail);
					}
				}
			} catch (Exception e) {
				throw new IllegalStateException("Failed to read the names of the users", e);
			}
		}
		return found;
	}

	/**
	 * The login types each id has in SMSS_USER, such as NATIVE and MICROSOFT for an
	 * id two providers issued.
	 *
	 * @param userIds the ids to look up
	 * @return each id that has a login, with its login types; an id with no login
	 *         is left out
	 */
	public static Map<String, Set<String>> getLoginTypes(Collection<String> userIds) {
		Map<String, Set<String>> typesById = new HashMap<>();
		for (Account account : readAccounts(userIds)) {
			if (account.hasLoginType()) {
				typesById.computeIfAbsent(account.id(), id -> new HashSet<>()).add(account.type());
			}
		}
		return typesById;
	}

	/**
	 * The login type of each id's oldest account, by when the account was made: the
	 * type of its only login when it has one. Accounts kept with no login type are
	 * passed over. Rows that store a user id with no login type take this type, so
	 * a row of an id two providers issued goes to the login the id had first.
	 *
	 * @param userIds the ids to look up
	 * @return each id that has a login, with the type of its oldest; an id with no
	 *         login is left out
	 */
	public static Map<String, String> getOldestLoginTypes(Collection<String> userIds) {
		Map<String, Account> oldest = new HashMap<>();
		for (Account account : readAccounts(userIds)) {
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
	 * Reads the accounts of each id in SMSS_USER, those kept with no login type
	 * included.
	 *
	 * @param userIds the ids to look up
	 * @return their accounts, in no set order; an id with no account has none
	 * @throws IllegalStateException when the security database cannot be read
	 */
	static List<Account> readAccounts(Collection<String> userIds) {
		List<Account> accounts = new ArrayList<>();
		if (userIds == null || userIds.isEmpty()) {
			return accounts;
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		for (List<String> batch : Lists.partition(new ArrayList<>(new LinkedHashSet<>(userIds)),
				LOGIN_TYPE_BATCH_SIZE)) {
			String placeholders = String.join(", ", Collections.nCopies(batch.size(), "?"));
			try {
				QueryExecutionUtility.queryList(securityDb,
						"SELECT ID, TYPE, DATECREATED FROM SMSS_USER WHERE ID IN (" + placeholders + ")", ps -> {
							int index = 1;
							for (String id : batch) {
								ps.setString(index++, id);
							}
						}, rs -> new Account(rs.getString(1), rs.getString(2), rs.getTimestamp(3)), accounts);
			} catch (Exception e) {
				throw new IllegalStateException("Failed to read the login types of the users", e);
			}
		}
		return accounts;
	}

	/**
	 * The login type of each id that has exactly one login. An id with no login, or
	 * with logins of several types, is left out, since the id alone does not say
	 * which login it is.
	 *
	 * @param userIds the ids to look up
	 * @return each id with one login, with that login's type, such as NATIVE
	 */
	public static Map<String, String> getSoleLoginTypes(Collection<String> userIds) {
		Map<String, String> soleTypes = new HashMap<>();
		getLoginTypes(userIds).forEach((id, types) -> {
			if (types.size() == 1) {
				soleTypes.put(id, types.iterator().next());
			}
		});
		return soleTypes;
	}

	/**
	 * The login types of one id in SMSS_USER, together with one more the caller
	 * names, such as the login a change is for. A grant or a limit kept with no
	 * login type holds on each of them, so it is split into one for each.
	 *
	 * @param userId    the id
	 * @param loginType a login type to include whether or not SMSS_USER has it;
	 *                  null adds none
	 * @return the login types, the id's own first
	 */
	public static Set<String> getLoginTypesWith(String userId, String loginType) {
		Set<String> types = new LinkedHashSet<>(getLoginTypes(List.of(userId)).getOrDefault(userId, Set.of()));
		if (loginType != null) {
			types.add(loginType);
		}
		return types;
	}

}
