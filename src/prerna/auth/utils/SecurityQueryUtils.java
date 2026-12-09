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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

public class SecurityQueryUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityQueryUtils.class);

	/**
	 * Get the insight alias for a id
	 * 
	 * @return
	 */
	public static String getInsightNameForId(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));
		List<String> results = QueryExecutionUtility.flushToListString(securityDb, qs);
		if (results.isEmpty()) {
			return null;
		}
		return results.get(0);
	}

	/**
	 * Get the total number of users
	 * 
	 * @return
	 */
	public static int getApplicationUserCount() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		int userCount = 0;

		SelectQueryStruct qs = new SelectQueryStruct();
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.addInnerSelector(new QueryColumnSelector("SMSS_USER__ID"));
		fun.setFunction(QueryFunctionHelper.COUNT);
		qs.addSelector(fun);

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				userCount = ((Number) wrapper.next().getValues()[0]).intValue();
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve application user count.", e);
		}

		return userCount;
	}

	/**
	 * Determine if the user has publisher rights
	 * 
	 * @param user
	 * @return
	 */
	public static boolean userIsPublisher(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__PUBLISHER", "==", "TRUE"));
		qs.addExplicitFilter(getUserAccountsFilter(user));
		boolean publisher = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			publisher = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user has publisher access.", e);
		}

		return publisher;
	}

	/**
	 * Determine if the user has exporting rights
	 * 
	 * @param user
	 * @return
	 */
	public static boolean userIsExporter(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__EXPORTER", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(getUserAccountsFilter(user));

		boolean exporter = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exporter = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user has exporter access.", e);
		}

		return exporter;
	}

	/**
	 * Search if there's users containing 'searchTerm' in their email or name
	 * 
	 * @param searchTerm
	 * @return
	 */
	public static List<Map<String, Object>> searchForUser(String searchTerm) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME", "username"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));

		OrQueryFilter orFilter = new OrQueryFilter();
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchTerm));
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchTerm));
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "?like", searchTerm));
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchTerm));
		qs.addExplicitFilter(orFilter);
		// a stable order, so the pages callers cut from the list do not overlap
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__NAME"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/*
	 * Check properties of user
	 */

	/**
	 * Whether the security database has an account for a login: one with its id and
	 * login type, or one with its id and no login type, as
	 * {@link AbstractSecurityUtils#getLoginAccountFilter(String, String)} matches
	 * it.
	 *
	 * @param userId   the login's user id
	 * @param userType the login type, such as {@code NATIVE}; null or blank matches
	 *                 the id under any login type
	 * @return true when the login has an account
	 */
	public static boolean loginExists(String userId, String userType) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addExplicitFilter(getLoginAccountFilter(userId, ValueUtils.trimToNull(userType)));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user exists.", e);
		}

		return exists;
	}

	/**
	 * Check if a user (user name or email) exist in the security database
	 * 
	 * @param username
	 * @param email
	 * @return true if user is found otherwise false.
	 */
	public static boolean checkUserExist(String username, String email) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "==", username));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "==", email));

		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user exists.", e);
		}

		return exists;
	}

	/**
	 * Find which of the given people already have an account for a login type, so
	 * adding them with that login type adds no account. An account counts when it
	 * has their id and that login type, or when it awaits its first sign in under
	 * their id or their email as its id, with that login type or none, since their
	 * first sign in with that login type claims it.
	 * 
	 * @param ids       user ids
	 * @param emails    lower case email addresses
	 * @param loginType the login type, such as {@code MICROSOFT}
	 * @return the matched account ids, as stored and in lower case
	 */
	public static Set<String> findExistingUserIdsAndEmails(Collection<String> ids, Collection<String> emails,
			String loginType) {
		Set<String> found = new HashSet<>();
		Set<String> idsAndEmails = new HashSet<>(ids);
		idsAndEmails.addAll(emails);
		if (idsAndEmails.isEmpty()) {
			return found;
		}

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		OrQueryFilter accounts = new OrQueryFilter();
		// The account of their own login: their id with this login type
		if (!ids.isEmpty()) {
			AndQueryFilter ownAccount = new AndQueryFilter();
			ownAccount.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", new ArrayList<>(ids)));
			ownAccount.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", loginType));
			accounts.addFilter(ownAccount);
		}
		// An account awaiting its first sign in, under their id or email, with this
		// login type or none, which their first sign in claims
		OrQueryFilter typeOrNone = new OrQueryFilter();
		typeOrNone.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", loginType));
		typeOrNone.addFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", null, PixelDataType.NULL_VALUE));
		typeOrNone.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", ""));
		AndQueryFilter awaitingAccount = new AndQueryFilter();
		awaitingAccount.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__AWAITINGFIRSTLOGIN", "==", true,
				PixelDataType.BOOLEAN));
		awaitingAccount.addFilter(typeOrNone);
		awaitingAccount
				.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", new ArrayList<>(idsAndEmails)));
		accounts.addFilter(awaitingAccount);
		qs.addExplicitFilter(accounts);

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object value = wrapper.next().getValues()[0];
				if (value != null) {
					String id = value.toString();
					found.add(id);
					found.add(id.toLowerCase(Locale.ROOT));
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to look up which users already exist.", e);
		}

		return found;
	}

	/**
	 * 
	 * @param email
	 * @return
	 */
	public static boolean checkUserEmailExist(String email) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "==", email));

		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user email exists.", e);
		}

		return exists;
	}

	/**
	 * Unlocked accounts whose name, email, username, or id contains the term
	 * (case-insensitive).
	 */
	public static List<Map<String, Object>> searchUnlockedUsers(String term, int limit) {
		SelectQueryStruct qs = unlockedUserQuery();
		OrQueryFilter orFilter = new OrQueryFilter();
		for (String column : List.of("SMSS_USER__NAME", "SMSS_USER__EMAIL", "SMSS_USER__USERNAME", "SMSS_USER__ID")) {
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter(column, "?like", term));
		}
		qs.addExplicitFilter(orFilter);
		qs.addOrderBy("SMSS_USER__NAME");
		qs.setLimit(limit);
		return QueryExecutionUtility.flushRsToMap(SystemEngineRegistry.getSecurityDb(), qs);
	}

	/**
	 * The unlocked account with exactly this id and provider type; null when none.
	 */
	public static Map<String, Object> getUnlockedUser(String id, String type) {
		SelectQueryStruct qs = unlockedUserQuery();
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", id));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", type));
		List<Map<String, Object>> rows = QueryExecutionUtility.flushRsToMap(SystemEngineRegistry.getSecurityDb(), qs);
		return rows.isEmpty() ? null : rows.getFirst();
	}

	/**
	 * 
	 * @return
	 */
	private static SelectQueryStruct unlockedUserQuery() {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME", "username"));
		// LOCKED false or null both count as unlocked
		List<Boolean> unlocked = new ArrayList<>();
		unlocked.add(false);
		unlocked.add(null);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__LOCKED", "==", unlocked));
		return qs;
	}

	/**
	 * 
	 * @param username
	 * @return
	 */
	public static boolean checkUsernameExist(String username) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "==", username));

		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the username exists.", e);
		}

		return exists;
	}

	/**
	 * Check if the user is of the type requested
	 * 
	 * @param userId String representing the id of the user to check
	 * @param type
	 */
	public static Boolean isUserType(String userId, AuthProvider type) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", userId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", type.toString()));

		List<String[]> ret = QueryExecutionUtility.flushRsToListOfStrArray(securityDb, qs);
		if (!ret.isEmpty()) {
			return true;
		}
		return false;
	}

	/**
	 * Get an array containing a boolean for is locked, a semossdate for last login,
	 * a semossdate for last password change
	 * 
	 * @param userId
	 * @param type
	 * @return
	 */
	public static Object[] getUserLockAndLastLoginAndLastPassReset(String userId, AuthProvider type) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__LOCKED"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__LASTLOGIN"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__LASTPASSWORDRESET"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", userId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", type.toString()));

		List<Object[]> ret = QueryExecutionUtility.flushRsToListOfObjArray(securityDb, qs);
		if (!ret.isEmpty()) {
			return ret.get(0);
		}
		// No such account: one null for each selected column
		return new Object[qs.getSelectors().size()];
	}

}
