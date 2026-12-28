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
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.PasswordRequirements;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.PermissionBatch;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.access.UserAccess;
import prerna.date.SemossDate;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.InsightAdministrator;
import prerna.project.api.IProject;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.joins.IRelation;
import prerna.query.querystruct.joins.SubqueryRelationship;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditSeverity;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.ParameterizedQuery;
import prerna.util.SandboxedClassLoading;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.gson.GsonUtility;

public final class SecurityAdminUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityAdminUtils.class);

	/** The most people whose all-models defaults are read in one query */
	private static final int LIMIT_READ_CHUNK = 500;
	/** The key of {@link #editUser} for the all-models default */
	private static final String MODEL_USAGE_LIMIT_KEY = "model_usage_limit";
	/** The key of {@link #getAllUsers} for the id of who made the account */
	private static final String CREATED_BY_KEY = "created_by";
	/** The key of {@link #getAllUsers} for that person's login type */
	private static final String CREATED_BY_TYPE_KEY = "created_by_type";
	/** The key of {@link #getAllUsers} for that person's name */
	private static final String CREATED_BY_NAME_KEY = "created_by_name";
	/** The key of {@link #getAllUsers} for that person's email */
	private static final String CREATED_BY_EMAIL_KEY = "created_by_email";

	private static SecurityAdminUtils instance = new SecurityAdminUtils();

	private SecurityAdminUtils() {

	}

	/**
	 * Every method on this class is only reachable by an admin (see
	 * {@link #getInstance(User)}), so admin audit events mark the actor as an
	 * admin.
	 *
	 * @param actor     the admin making the change, or null to take them from the
	 *                  request's logging context
	 * @param eventType what happened
	 * @return an audit event with its type and its actor set, for the caller to
	 *         complete and record
	 */
	private static UserAuditTrailUtils.AuditEvent adminAudit(User actor, AuditEventType eventType) {
		return new UserAuditTrailUtils.AuditEvent().eventType(eventType).actorUser(actor).actorIsAdmin(true);
	}

	/**
	 * Records an admin's change to an engine in the audit trail, under the engine's
	 * type, id and display name.
	 *
	 * @param eventType what was changed
	 * @param engineId  the engine
	 * @param details   the field changed and its value
	 */
	private static void auditEngineChange(AuditEventType eventType, String engineId, Map<String, Object> details) {
		UserAuditTrailUtils.recordEvent(adminAudit(null, eventType)
				.target(SecurityEngineUtils.getAuditTargetType(engineId), engineId,
						SecurityEngineUtils.getEngineDisplayNameForId(engineId))
				.context(null, engineId, null, null).details(details));
	}

	/**
	 * Records an admin's change to a project in the audit trail, under the
	 * project's id.
	 *
	 * @param eventType what was changed
	 * @param projectId the project
	 * @param details   the field changed and its value
	 */
	private static void auditProjectChange(AuditEventType eventType, String projectId, Map<String, Object> details) {
		UserAuditTrailUtils.recordEvent(adminAudit(null, eventType).target(AuditTargetType.PROJECT, projectId, null)
				.context(projectId, null, null, null).details(details));
	}

	/**
	 * Records in the audit trail that accounts were locked by how long ago they
	 * last signed in. It is one event for all of them, with no user named.
	 *
	 * @param action                which update ran, such as
	 *                              {@code LOCK_INACTIVE_ACCOUNTS}
	 * @param numDaysSinceLastLogin the days without a sign in after which an
	 *                              account is locked
	 * @param accountsUpdated       the number of accounts the update reported
	 */
	private static void auditAccountLock(String action, int numDaysSinceLastLogin, int accountsUpdated) {
		UserAuditTrailUtils.recordEvent(adminAudit(null, AuditEventType.USER_DEACTIVATE).action(action)
				.target(AuditTargetType.USER, null, null)
				.details(Map.of("daysSinceLastLogin", numDaysSinceLastLogin, "accountsUpdated", accountsUpdated)));
	}

	/**
	 * Records an admin's change to a user account in the audit trail, with the user
	 * as the one changed.
	 *
	 * @param actor     the admin making the change, or null to take them from the
	 *                  request's logging context
	 * @param eventType what was changed
	 * @param userId    the changed user's id
	 * @param userType  the changed user's login type
	 * @param oldValue  the values before the change, or null when they are not
	 *                  recorded
	 * @param newValue  the values after the change, or null when they are not
	 *                  recorded
	 * @param details   anything else to record, or null
	 */
	private static void auditUserAdmin(User actor, AuditEventType eventType, String userId, String userType,
			Object oldValue, Object newValue, Object details) {
		UserAuditTrailUtils.recordUserAdmin(actor, true, eventType, userId, userType, null, oldValue, newValue,
				details);
	}

	/**
	 * Gives the admin methods of this class to a user who acts as an admin now, as
	 * {@link #userIsAdmin(User)} decides. The methods check nothing themselves, so
	 * this is where a caller is found to be an admin.
	 *
	 * @param user the signed in user, or null
	 * @return the instance, or null when the user is null or does not act as an
	 *         admin
	 */
	public static SecurityAdminUtils getInstance(User user) {
		if (user == null) {
			return null;
		}
		// Only admins get the instance, so holding one shows the caller is an admin
		if (userIsAdmin(user)) {
			return instance;
		}
		return null;
	}

	/**
	 * Whether the user acts as an admin now. An admin acts as one in the platform's
	 * own reactors and endpoints. While a project's custom code is on the call
	 * stack the answer is no, so a custom reactor an admin runs, and every pixel it
	 * runs through its insight, has the admin's own permissions only.
	 *
	 * @param user the signed in user
	 * @return true when the user is an admin and no project's custom code is acting
	 */
	public static Boolean userIsAdmin(User user) {
		return storedAsAdmin(user) && !SandboxedClassLoading.projectCodeIsOnTheStack();
	}

	/**
	 * Whether the security database records the user as an admin, whoever is acting
	 * on the thread.
	 *
	 * @param user the signed in user
	 * @return true when the user is an admin
	 */
	static boolean storedAsAdmin(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		// An admin row counts when it is the account of one of the user's logins
		qs.addExplicitFilter(getUserAccountsFilter(user));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__ADMIN", "==", true, PixelDataType.BOOLEAN));
		boolean isAdmin = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			isAdmin = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to verify whether the user has admin access", e);
		}

		return isAdmin;
	}

	/**
	 * Whether the security database records one login as an admin, whoever is
	 * asking.
	 *
	 * @param userId the login's id
	 * @param type   the login's type, such as {@code NATIVE}
	 * @return true when the login is an admin; false when it is not or the check
	 *         fails, which is logged
	 */
	public boolean userIsAdmin(String userId, String type) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", userId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", type));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__ADMIN", "==", true, PixelDataType.BOOLEAN));
		boolean isAdmin = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			isAdmin = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to verify whether the user has admin access", e);
		}

		return isAdmin;
	}

	/**
	 * Whether anyone but this login is an admin, so the last admin account is not
	 * deleted.
	 *
	 * @param userId the login's id
	 * @param type   the login's type, such as {@code NATIVE}
	 * @return true when another login is an admin; false when none is or the check
	 *         fails, which is logged
	 */
	public boolean otherAdminsExist(String userId, String type) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__ADMIN", "==", true, PixelDataType.BOOLEAN));
		boolean otherAdminExists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object[] row = wrapper.next().getValues();
				// Any admin row other than this id and type means another admin exists
				if ((row[0] + "").equals(userId) && (row[1] + "").equals(type)) {
					continue;
				} else {
					otherAdminExists = true;
					break;
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to check whether another admin exists", e);
		}

		return otherAdminExists;
	}

	/*
	 * all other methods should be on the instance so that we cannot bypass security
	 * easily
	 */

	/**
	 * Get all users. Each row has the person's all-models default as
	 * {@code model_usage_limit}, or null for no limit defined, who made the account
	 * for them as {@code created_by} and {@code created_by_type}, or null when they
	 * made it themselves, that person's name and email as {@code created_by_name}
	 * and {@code created_by_email}, whether it awaits their first sign in as
	 * {@code awaiting_first_login}, and when they first signed in as
	 * {@code first_login}.
	 *
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank for no search
	 * @param limit      the most users to return, or 0 or less for all
	 * @param offset     the users to skip, or 0 or less for none
	 * @return a row for each user, sorted by name and then login type; empty when
	 *         none match
	 * @throws IllegalArgumentException declared for callers; a user query that
	 *                                  fails is logged and returns the rows read so
	 *                                  far
	 */
	public List<Map<String, Object>> getAllUsers(String searchTerm, long limit, long offset)
			throws IllegalArgumentException {
		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		final String SMSS_USER_PREFIX = "SMSS_USER__";
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "ID", "id"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "TYPE", "type"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "NAME", "name"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "USERNAME", "username"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "EMAIL", "email"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "ADMIN", "admin"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "PUBLISHER", "publisher"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "EXPORTER", "exporter"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "PHONE", "phone"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "PHONEEXTENSION", "phoneextension"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "COUNTRYCODE", "countrycode"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "LOCKED", "locked"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "CREATEDBY", CREATED_BY_KEY));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "CREATEDBYTYPE", CREATED_BY_TYPE_KEY));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "AWAITINGFIRSTLOGIN", "awaiting_first_login"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "FIRSTLOGIN", "first_login"));
		qs.addOrderBy(new QueryColumnOrderBySelector(SMSS_USER_PREFIX + "NAME"));
		qs.addOrderBy(new QueryColumnOrderBySelector(SMSS_USER_PREFIX + "TYPE"));
		if (hasSearchTerm) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return addCreators(addAllModelsDefaults(getSimpleQuery(qs)));
	}

	/**
	 * Get all API users, each with their all-models default as {@link #getAllUsers}
	 * returns it
	 *
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank for no search
	 * @param limit      the most users to return, or 0 or less for all
	 * @param offset     the users to skip, or 0 or less for none
	 * @return a row for each API user, sorted by name, with when it was made as
	 *         {@code date_created}; empty when none match
	 * @throws IllegalArgumentException declared for callers; a user query that
	 *                                  fails is logged and returns the rows read so
	 *                                  far
	 */
	public List<Map<String, Object>> getAllAPIUsers(String searchTerm, long limit, long offset)
			throws IllegalArgumentException {
		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		final String SMSS_USER_PREFIX = "SMSS_USER__";
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "ID", "id"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "TYPE", "type"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "NAME", "name"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "USERNAME", "username"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "EMAIL", "email"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "ADMIN", "admin"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "PUBLISHER", "publisher"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "EXPORTER", "exporter"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "PHONE", "phone"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "PHONEEXTENSION", "phoneextension"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "COUNTRYCODE", "countrycode"));
		qs.addSelector(new QueryColumnSelector(SMSS_USER_PREFIX + "DATECREATED", "date_created"));
		qs.addOrderBy(new QueryColumnOrderBySelector(SMSS_USER_PREFIX + "NAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "TYPE", "==",
				AuthProvider.API_USER.toString()));
		if (hasSearchTerm) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return addAllModelsDefaults(getSimpleQuery(qs));
	}

	/**
	 * Adds each person's all-models default to their row, as
	 * {@code model_usage_limit}.
	 *
	 * @param users the rows, each with the person's {@code id} and {@code type}
	 * @return the rows
	 */
	private static List<Map<String, Object>> addAllModelsDefaults(List<Map<String, Object>> users) {
		List<ModelUsageLimitKey> keys = new ArrayList<>(users.size());
		for (Map<String, Object> row : users) {
			keys.add(ModelUsageLimitKey.allModels(Objects.toString(row.get("id"), null),
					Objects.toString(row.get("type"), null)));
		}
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = new HashMap<>();
		for (int start = 0; start < keys.size(); start += LIMIT_READ_CHUNK) {
			limits.putAll(SecurityModelUsageLimitUtils
					.getLimits(keys.subList(start, Math.min(keys.size(), start + LIMIT_READ_CHUNK))));
		}
		for (int i = 0; i < users.size(); i++) {
			users.get(i).put(MODEL_USAGE_LIMIT_KEY, limits.get(keys.get(i)));
		}
		return users;
	}

	/**
	 * Adds the name and email of the person who made each account to its row, as
	 * {@code created_by_name} and {@code created_by_email}. Both are null when the
	 * person made the account themselves or the login that made it is gone.
	 *
	 * @param users the rows, each with {@code created_by} and
	 *              {@code created_by_type}
	 * @return the rows
	 */
	private static List<Map<String, Object>> addCreators(List<Map<String, Object>> users) {
		List<Pair<String, String>> creators = new ArrayList<>(users.size());
		for (Map<String, Object> row : users) {
			String creatorId = Objects.toString(row.get(CREATED_BY_KEY), null);
			creators.add(creatorId == null ? null
					: Pair.with(creatorId, Objects.toString(row.get(CREATED_BY_TYPE_KEY), null)));
		}
		Set<Pair<String, String>> wanted = new HashSet<>(creators);
		wanted.remove(null);
		Map<Pair<String, String>, String[]> namesAndEmails = SecurityUserUtils.getNamesAndEmails(wanted);
		for (int i = 0; i < users.size(); i++) {
			String[] nameAndEmail = creators.get(i) == null ? null : namesAndEmails.get(creators.get(i));
			users.get(i).put(CREATED_BY_NAME_KEY, nameAndEmail == null ? null : nameAndEmail[0]);
			users.get(i).put(CREATED_BY_EMAIL_KEY, nameAndEmail == null ? null : nameAndEmail[1]);
		}
		return users;
	}

	/**
	 * Lists the engines one login holds a grant on, with the level of each.
	 *
	 * @param userId      the login's id
	 * @param userType    the login's type, such as {@code NATIVE}; null lists the
	 *                    grants of every login of the id
	 * @param engineTypes optional list of engine types to constrain to
	 * @param searchTerm  optional search across engine id/name/display name
	 * @param limit       the most rows to return, or 0 or less for all
	 * @param offset      the rows to skip
	 * @return a row for each grant
	 * @throws IllegalArgumentException when the query fails
	 */
	public List<Map<String, Object>> getAllUserEngines(String userId, String userType, List<String> engineTypes,
			String searchTerm, long limit, long offset) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__USERID", "user_id"));
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION", "app_permission"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "app_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "app_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "app_display_name"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "app_permission"));
		// Additive engine_* keys (keep app_* above so legacy BI keeps working) +
		// type/subtype
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "engine_permission"));
		qs.addExplicitFilter(getLoginGrantsFilter("ENGINEPERMISSION", userId, userType));
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
		}
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINENAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEDISPLAYNAME", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		qs.addRelation("ENGINEPERMISSION", "ENGINE", "inner.join");
		qs.addRelation("ENGINEPERMISSION", "PERMISSION", "inner.join");
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				"ENGINE__ENGINEDISPLAYNAME", "low_engine_name"));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get the engines a given login does NOT have access to (the inverse of
	 * getAllUserEngines). Used by admins to grant a login new engine access.
	 *
	 * @param userId      the login's id
	 * @param userType    the login's type, such as {@code NATIVE}; null leaves out
	 *                    the engines any login of the id has access to
	 * @param engineTypes optional list of engine types to constrain to
	 * @param searchTerm  optional search across engine id/name/display name
	 * @param limit       the most engines to return, or 0 or less for all
	 * @param offset      the engines to skip, or 0 or less for none
	 * @return a row for each engine the login has no access to, with its id, name,
	 *         display name, type and subtype, sorted by display name
	 */
	public List<Map<String, Object>> getUserEnginesNoCredentials(String userId, String userType,
			List<String> engineTypes, String searchTerm, long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		// Anti-join: exclude engines this login already has an ENGINEPERMISSION for
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "!=", subQs));
			subQs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
			subQs.addExplicitFilter(getLoginGrantsFilter("ENGINEPERMISSION", userId, userType));
			// A row with no level is no access, so its engine stays in the list
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "!=", null,
					PixelDataType.NULL_VALUE));
		}
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
		}
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINENAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEDISPLAYNAME", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				"ENGINE__ENGINEDISPLAYNAME", "low_engine_name"));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the projects one login holds a grant on, with the level of each.
	 *
	 * @param userId       the login's id
	 * @param userType     the login's type, such as {@code NATIVE}; null lists the
	 *                     grants of every login of the id
	 * @param projectTypes optional list of project types to constrain to
	 * @param searchTerm   optional search across project id/name/display name
	 * @param limit        the most rows to return, or 0 or less for all
	 * @param offset       the rows to skip
	 * @return a row for each grant
	 * @throws IllegalArgumentException when the query fails
	 */
	public List<Map<String, Object>> getAllUserProjects(String userId, String userType, List<String> projectTypes,
			String searchTerm, long limit, long offset) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__USERID", "user_id"));
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PERMISSION", "project_permission"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME", "project_display_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "project_permission"));
		qs.addExplicitFilter(getLoginGrantsFilter("PROJECTPERMISSION", userId, userType));
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__TYPE", "==", projectTypes));
		}
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTDISPLAYNAME", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		qs.addRelation("PROJECTPERMISSION", "PROJECT", "inner.join");
		qs.addRelation("PROJECTPERMISSION", "PERMISSION", "inner.join");
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				"PROJECT__PROJECTDISPLAYNAME", "low_project_name"));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get the projects a given login does NOT have access to (the inverse of
	 * getAllUserProjects). Used by admins to grant a login new project access.
	 *
	 * @param userId       the login's id
	 * @param userType     the login's type, such as {@code NATIVE}; null leaves out
	 *                     the projects any login of the id has access to
	 * @param projectTypes optional list of project types to constrain to
	 * @param searchTerm   optional search across project id/name/display name
	 * @param limit        the most projects to return, or 0 or less for all
	 * @param offset       the projects to skip, or 0 or less for none
	 * @return a row for each project the login has no access to, with its id, name,
	 *         display name and type, sorted by display name
	 */
	public List<Map<String, Object>> getUserProjectsNoCredentials(String userId, String userType,
			List<String> projectTypes, String searchTerm, long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME", "project_display_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		// Anti-join: exclude projects this login already has a PROJECTPERMISSION for
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "!=", subQs));
			subQs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID"));
			subQs.addExplicitFilter(getLoginGrantsFilter("PROJECTPERMISSION", userId, userType));
			// A row with no level is no access, so its project stays in the list
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "!=", null,
					PixelDataType.NULL_VALUE));
		}
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__TYPE", "==", projectTypes));
		}
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTDISPLAYNAME", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				"PROJECT__PROJECTDISPLAYNAME", "low_project_name"));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the insights the user can open, sorted by insight name, each with its
	 * project, the levels the user and their teams have on both, and whether it is
	 * a favorite. These are the insights the user or their teams have access to,
	 * the public insights of projects that are public or given to the user
	 * directly, and every insight of the projects the user or their teams own.
	 * Projects and insights the user has hidden are left out.
	 *
	 * @param user          the signed in user, whose access decides what is listed
	 * @param projectFilter the ids of the projects to list insights from, or null
	 *                      or empty for every project
	 * @param searchTerm    text to find in the insight's name or id; null or blank
	 *                      for no search
	 * @param limit         the most insights to return, or 0 or less for all
	 * @param offset        the insights to skip, or 0 or less for none
	 * @return a row for each insight, with the highest level that applies as
	 *         {@code permission}
	 * @throws IllegalArgumentException when the query fails
	 */
	public List<Map<String, Object>> getAllUserInsights(User user, List<String> projectFilter, String searchTerm,
			long limit, long offset) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();
		boolean hasProjectFilters = projectFilter != null && !projectFilter.isEmpty();

		String insightPrefix = "INSIGHT__";
		String projectPrefix = "PROJECT__";
		String userInsightPrefix = "USERINSIGHTPERMISSION__";
		String userProjectPrefix = "PROJECTPERMISSION__";
		String groupProjectPermission = "GROUPPROJECTPERMISSION__";
		String groupInsightPermission = "GROUPINSIGHTPERMISSION__";

		SelectQueryStruct qs = new SelectQueryStruct();
		// TODO: delete the below 3 in the future once FE moves to project_
		qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "app_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "app_name"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "app_insight_id"));
		// base selectors
		qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__GLOBAL", "project_global"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "project_insight_id"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT", "view_count"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__LAYOUT", "layout"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON", "last_modified_on"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEMINUTES", "cacheMinutes"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHECRON", "cacheCron"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEDON", "cachedOn"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEENCRYPT", "cacheEncrypt"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
		// lower name for sorting
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				insightPrefix + "INSIGHTNAME", "low_name"));
		// add the USER PERMISSIONS subquery returns
		qs.addSelector(new QueryColumnSelector("INSIGHT_USER_PERMISSIONS__PERMISSION", "insight_permission"));
		qs.addSelector(new QueryColumnSelector("PROJECT_USER_PERMISSIONS__PERMISSION", "project_permission"));
		qs.addSelector(new QueryColumnSelector("INSIGHT_GROUP_PERMISSIONS__PERMISSION", "insight_group_permission"));
		qs.addSelector(new QueryColumnSelector("PROJECT_GROUP_PERMISSIONS__PERMISSION", "project_group_permission"));
		qs.addSelector(
				QueryFunctionSelector.makeCol2ValCoalesceSelector("USER_PREFERENCES__FAVORITE", 0, "insight_favorite"));

		// if user project owner - return owner
		// if group project owner - return owner
		// if user and group null - return User (which will be null, but that is
		// desired)
		// if user or group null - return non null permission level
		// if both non null - return max permissions
		{
			// setup
			AndQueryFilter and = new AndQueryFilter();
			and.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT_GROUP_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));
			and.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT_USER_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));

			AndQueryFilter and1 = new AndQueryFilter();
			and1.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT_GROUP_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			and1.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT_USER_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));

			AndQueryFilter and2 = new AndQueryFilter();
			and2.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT_GROUP_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));
			and2.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT_USER_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));

			// Both levels are set here: a lower id is a higher level, so the smaller
			// id is kept
			SimpleQueryFilter maxPermFilter = SimpleQueryFilter.makeColToColFilter(
					"INSIGHT_USER_PERMISSIONS__PERMISSION", "<", "INSIGHT_GROUP_PERMISSIONS__PERMISSION");
			SimpleQueryFilter userOwnerFilter = SimpleQueryFilter.makeColToValFilter(
					"PROJECT_USER_PERMISSIONS__PERMISSION", "==", AccessPermissionEnum.OWNER.getId(),
					PixelDataType.CONST_INT);
			SimpleQueryFilter groupOwnerFilter = SimpleQueryFilter.makeColToValFilter(
					"PROJECT_GROUP_PERMISSIONS__PERMISSION", "==", AccessPermissionEnum.OWNER.getId(),
					PixelDataType.CONST_INT);

			// logic
			QueryIfSelector qis5 = QueryIfSelector.makeQueryIfSelector(maxPermFilter,
					new QueryColumnSelector("INSIGHT_USER_PERMISSIONS__PERMISSION"),
					new QueryColumnSelector("INSIGHT_GROUP_PERMISSIONS__PERMISSION"), "permission");

			QueryIfSelector qis4 = QueryIfSelector.makeQueryIfSelector(and2,
					new QueryColumnSelector("INSIGHT_USER_PERMISSIONS__PERMISSION"), qis5, "permission");

			QueryIfSelector qis3 = QueryIfSelector.makeQueryIfSelector(and1,
					new QueryColumnSelector("INSIGHT_GROUP_PERMISSIONS__PERMISSION"), qis4, "permission");

			QueryIfSelector qis2 = QueryIfSelector.makeQueryIfSelector(and,
					new QueryColumnSelector("INSIGHT_USER_PERMISSIONS__PERMISSION"), qis3, "permission");

			QueryIfSelector qis1 = QueryIfSelector.makeQueryIfSelector(groupOwnerFilter,
					new QueryConstantSelector(AccessPermissionEnum.OWNER.getId()), qis2, "permission");

			QueryIfSelector qis = QueryIfSelector.makeQueryIfSelector(userOwnerFilter,
					new QueryConstantSelector(AccessPermissionEnum.OWNER.getId()), qis1, "permission");

			qs.addSelector(qis);
		}

		// add PROJECT relation
		qs.addRelation("PROJECT", "INSIGHT", "inner.join");
		// add a join to get the user permission level
		{
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector(userInsightPrefix + "INSIGHTID", "INSIGHTID"));
			// The lowest id across the user's logins is their highest level on each
			// insight
			qs2.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					userInsightPrefix + "PERMISSION", "PERMISSION"));
			qs2.addGroupBy(new QueryColumnSelector(userInsightPrefix + "INSIGHTID", "INSIGHTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
			IRelation subQuery = null;
			subQuery = new SubqueryRelationship(qs2, "INSIGHT_USER_PERMISSIONS", "left.outer.join",
					new String[] { "INSIGHT_USER_PERMISSIONS__INSIGHTID", insightPrefix + "INSIGHTID", "=" });
			qs.addRelation(subQuery);
		}
		// add a join to get if favorite
		qs.addRelation(SecurityInsightUtils.getUserInsightPreferencesSubquery(securityDb, user));
		// add a join to get the user project permission
		{
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector(userProjectPrefix + "PROJECTID", "PROJECTID"));
			qs2.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					userProjectPrefix + "PERMISSION", "PERMISSION"));
			qs2.addGroupBy(new QueryColumnSelector(userProjectPrefix + "PROJECTID", "PROJECTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			IRelation subQuery = new SubqueryRelationship(qs2, "PROJECT_USER_PERMISSIONS", "left.outer.join",
					new String[] { "PROJECT_USER_PERMISSIONS__PROJECTID", insightPrefix + "PROJECTID", "=" });
			qs.addRelation(subQuery);
		}

		// add a join to get the group insight permission level
		{
			SelectQueryStruct qs3 = new SelectQueryStruct();
			qs3.addSelector(new QueryColumnSelector(groupInsightPermission + "INSIGHTID", "INSIGHTID"));
			qs3.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					groupInsightPermission + "PERMISSION", "PERMISSION"));
			qs3.addGroupBy(new QueryColumnSelector(groupInsightPermission + "INSIGHTID", "INSIGHTID"));

			// filter on groups
			OrQueryFilter groupInsightOrFilters = new OrQueryFilter();
			OrQueryFilter groupProjectOrFilters = new OrQueryFilter();
			List<AuthProvider> logins = user.getLogins();
			for (AuthProvider login : logins) {
				if (user.getAccessToken(login).getUserGroups().isEmpty()) {
					continue;
				}
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermission + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermission + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupInsightOrFilters.addFilter(andFilter1);

				AndQueryFilter andFilter2 = new AndQueryFilter();
				andFilter2.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter2.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupProjectOrFilters.addFilter(andFilter2);
			}

			if (!groupInsightOrFilters.isEmpty()) {
				qs3.addExplicitFilter(groupInsightOrFilters);
			} else {
				// The user has no groups, so the subquery keeps only rows whose group id
				// and type are null
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermission + "TYPE", "==", null));
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermission + "ID", "==", null));
				qs3.addExplicitFilter(andFilter1);
			}

			IRelation subQuery = new SubqueryRelationship(qs3, "INSIGHT_GROUP_PERMISSIONS", "left.outer.join",
					new String[] { "INSIGHT_GROUP_PERMISSIONS__INSIGHTID", "INSIGHT__INSIGHTID", "=" });
			qs.addRelation(subQuery);
		}

		// add a join to get the group project permission level
		{
			SelectQueryStruct qs4 = new SelectQueryStruct();
			qs4.addSelector(new QueryColumnSelector(groupProjectPermission + "PROJECTID", "PROJECTID"));
			qs4.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					groupProjectPermission + "PERMISSION", "PERMISSION"));
			qs4.addGroupBy(new QueryColumnSelector(groupProjectPermission + "PROJECTID", "PROJECTID"));

			// filter on groups
			OrQueryFilter groupProjectOrFilters = new OrQueryFilter();
			List<AuthProvider> logins = user.getLogins();
			for (AuthProvider login : logins) {
				if (user.getAccessToken(login).getUserGroups().isEmpty()) {
					continue;
				}

				AndQueryFilter andFilter = new AndQueryFilter();
				andFilter.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupProjectOrFilters.addFilter(andFilter);
			}

			if (!groupProjectOrFilters.isEmpty()) {
				qs4.addExplicitFilter(groupProjectOrFilters);
			} else {
				// The user has no groups, so the subquery keeps only rows whose group id
				// and type are null
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==", null));
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==", null));
				qs4.addExplicitFilter(andFilter1);
			}

			IRelation subQuery = new SubqueryRelationship(qs4, "PROJECT_GROUP_PERMISSIONS", "left.outer.join",
					new String[] { "PROJECT_GROUP_PERMISSIONS__PROJECTID", insightPrefix + "PROJECTID", "=" });
			qs.addRelation(subQuery);
		}

		// remove hidden projects and insights
		qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(projectPrefix + "PROJECTID", "!=",
				getHiddenIdsQs(user, "USERPROJECTPREFERENCE", "PROJECTID")));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", "!=",
				getHiddenIdsQs(user, "USERINSIGHTPREFERENCE", "INSIGHTID")));

		// filter the insight ids based on
		OrQueryFilter orFilter = new OrQueryFilter();
		qs.addExplicitFilter(orFilter);
		// 1 - insights i have access to
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			// store first and fill in sub query after
			orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", "==", subQs));

			// fill in the sub query with the single return + filters
			subQs.addSelector(new QueryColumnSelector(userInsightPrefix + "INSIGHTID"));
			subQs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
		}
		// 2 - insight that are global within projects i have access to
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			// store first and fill in sub query after
			orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", "==", subQs));

			// fill in the sub query with the single return + filters
			subQs.addSelector(new QueryColumnSelector(insightPrefix + "INSIGHTID"));
			subQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(insightPrefix + "GLOBAL", "==", true, PixelDataType.BOOLEAN));
			SelectQueryStruct subQs2 = new SelectQueryStruct();
			// store the subquery
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "PROJECTID", "==", subQs2));

			subQs2.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID"));
			// joins
			subQs2.addRelation("PROJECT", "PROJECTPERMISSION", "left.outer.join");
			// project and insight must be global must be global
			OrQueryFilter projectSubset = new OrQueryFilter();
			projectSubset.addFilter(
					SimpleQueryFilter.makeColToValFilter(projectPrefix + "GLOBAL", "==", true, PixelDataType.BOOLEAN));
			projectSubset.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			subQs2.addExplicitFilter(projectSubset);
		}
		// 3 insights where i am the owner of the project
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			// store first and fill in sub query after
			orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "PROJECTID", "==", subQs));

			// fill in the sub query with the single return + filters
			subQs.addSelector(new QueryColumnSelector(userProjectPrefix + "PROJECTID"));
			subQs.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(userProjectPrefix + "PERMISSION", "==",
					AccessPermissionEnum.OWNER.getId(), PixelDataType.CONST_INT));
		}
		// 4 insights i have access to from group permissions
		{
			// first lets make sure we have any groups
			OrQueryFilter groupInsightOrFilters = new OrQueryFilter();
			OrQueryFilter groupProjectOrFilters = new OrQueryFilter();
			List<AuthProvider> logins = user.getLogins();
			for (AuthProvider login : logins) {
				if (user.getAccessToken(login).getUserGroups().isEmpty()) {
					continue;
				}
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermission + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermission + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupInsightOrFilters.addFilter(andFilter1);

				AndQueryFilter andFilter2 = new AndQueryFilter();
				andFilter2.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter2.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupProjectOrFilters.addFilter(andFilter2);
			}
			// 4.a does the group have explicit access
			if (!groupInsightOrFilters.isEmpty()) {
				SelectQueryStruct subQs = new SelectQueryStruct();
				// store first and fill in sub query after
				orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", "==", subQs));

				// we need to have the insight filters
				subQs.addSelector(new QueryColumnSelector(groupInsightPermission + "INSIGHTID"));
				subQs.addExplicitFilter(groupInsightOrFilters);
			}
			// 4.b does the group have project owner access
			if (!groupProjectOrFilters.isEmpty()) {
				SelectQueryStruct subQs = new SelectQueryStruct();
				// store first and fill in sub query after
				orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery(projectPrefix + "PROJECTID", "==", subQs));

				// we need to have the insight filters
				subQs.addSelector(new QueryColumnSelector(groupProjectPermission + "PROJECTID"));
				subQs.addExplicitFilter(groupProjectOrFilters);
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "PERMISSION",
						"==", AccessPermissionEnum.OWNER.getId(), PixelDataType.CONST_INT));
			}
		}
		// optional filters
		// on the project
		if (hasProjectFilters) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(insightPrefix + "PROJECTID", "==", projectFilter));
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(projectPrefix + "PROJECTID", "==", projectFilter));
		}
		// optional word filter on the engine name
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(insightPrefix + "INSIGHTNAME", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(insightPrefix + "INSIGHTID", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		qs.addOrderBy("low_name");
		;
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	// TODO >>> Kunal: update below method
	/**
	 * Lists every insight of a project with the level a login holds on each. An
	 * insight the login holds no level on comes back with a null
	 * {@code insight_permission} and {@code user_id}.
	 *
	 * @param projectId the project
	 * @param userId    the login's id
	 * @param userType  the login's type, such as {@code NATIVE}; null reads the
	 *                  grants of every login of the id
	 * @return a row per insight, ordered by insight name
	 * @throws IllegalArgumentException when the query fails
	 */
	public List<Map<String, Object>> getAllUserInsightAccess(String projectId, String userId, String userType)
			throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// Every insight of the project, with the login's level on it when it holds
		// one, from a left join on its insight permission rows with its login type
		String loginCondition = userType == null ? "" : " AND USERINSIGHTPERMISSION.TYPE = ?";
		String query = "SELECT DISTINCT " + "INSIGHT.INSIGHTID AS \"insight_id\", "
				+ "INSIGHT.INSIGHTNAME AS \"insight_name\", " + "INSIGHT.GLOBAL AS \"insight_public\", "
				+ "INSIGHT.PROJECTID AS \"project_id\", " + "SUB_Q.NAME AS \"insight_permission\", "
				+ "SUB_Q.USERID AS \"user_id\" " + "FROM INSIGHT LEFT OUTER JOIN ( "
				+ "SELECT USERINSIGHTPERMISSION.INSIGHTID, " + "PERMISSION.NAME, " + "USERINSIGHTPERMISSION.USERID "
				+ "FROM USERINSIGHTPERMISSION "
				+ "INNER JOIN PERMISSION on USERINSIGHTPERMISSION.PERMISSION=PERMISSION.ID "
				+ "WHERE USERINSIGHTPERMISSION.PROJECTID = ? AND USERINSIGHTPERMISSION.USERID = ?" + loginCondition
				+ ") AS SUB_Q ON SUB_Q.INSIGHTID = INSIGHT.INSIGHTID " + "WHERE INSIGHT.PROJECTID = ? "
				+ "ORDER BY INSIGHT.INSIGHTNAME";
		List<Object> parameters = new ArrayList<>(List.of(projectId, userId));
		if (userType != null) {
			parameters.add(userType);
		}
		parameters.add(projectId);
		// The ids are bound as parameters, so their text never becomes part of the
		// SQL; a row limit and query timeout of 0 set neither
		return QueryExecutionUtility.flushRsToMap(securityDb, new ParameterizedQuery(query, parameters, 0), 0);
	}

	/**
	 * Update user information. The person's all-models default is
	 * {@code model_usage_limit}, as a map or as JSON text, and null or blank for no
	 * limit defined. Without the key, the default is kept as it is. The user row,
	 * the default and a new password's entry in the password history are saved in
	 * one write.
	 * 
	 * @param userInfo the person's {@code id}, {@code type} and the values to save
	 * @return true
	 * @throws IllegalArgumentException when a value is not valid, or when the write
	 *                                  fails and nothing is saved
	 */
	public boolean editUser(Map<String, Object> userInfo) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// input fields
		String userId = userInfo.get("id") != null ? userInfo.get("id").toString() : "";
		if (userId == null || userId.isEmpty()) {
			throw new NullPointerException("Must provide a unique and non-empty user id");
		}
		String type = userInfo.get("type") != null ? userInfo.get("type").toString() : "";
		if (type == null || type.isEmpty()) {
			throw new NullPointerException("Must provide the user type");
		}
		// only relevant for native type
		String password = userInfo.get("password") != null ? userInfo.get("password").toString() : "";
		// other values
		String name = userInfo.get("name") != null ? userInfo.get("name").toString() : "";
		String email = userInfo.get("email") != null ? userInfo.get("email").toString().trim().toLowerCase() : "";
		String username = userInfo.get("username") != null ? userInfo.get("username").toString() : "";
		// no one uses these... oh well
		String phone = userInfo.get("phone") != null ? userInfo.get("phone").toString() : "";
		String phoneExtension = userInfo.get("phoneextension") != null ? userInfo.get("phoneextension").toString() : "";
		String countryCode = userInfo.get("countrycode") != null ? userInfo.get("countrycode").toString() : "";
		// the all-models default
		ModelUsageLimitKey allModelsKey = ModelUsageLimitKey.allModels(userId, type);
		final boolean changeAllModelsDefault = userInfo.containsKey(MODEL_USAGE_LIMIT_KEY);
		final ModelUsageLimit allModelsDefault = changeAllModelsDefault
				? SecurityModelUsageLimitUtils.requireValid(readModelUsageLimit(userInfo.get(MODEL_USAGE_LIMIT_KEY)),
						allModelsKey, true)
				: null;
		// the boolean values
		Boolean adminValue = Boolean.FALSE;
		if (userInfo.containsKey("admin")) {
			if (userInfo.get("admin") instanceof Number) {
				adminValue = ((Number) userInfo.get("admin")).intValue() == 1;
			} else {
				adminValue = Boolean.parseBoolean(userInfo.get("admin") + "");
			}
		}
		Boolean publisherValue = Boolean.FALSE;
		if (userInfo.containsKey("publisher")) {
			if (userInfo.get("publisher") instanceof Number) {
				publisherValue = ((Number) userInfo.get("publisher")).intValue() == 1;
			} else {
				publisherValue = Boolean.parseBoolean(userInfo.get("publisher") + "");
			}
		}
		Boolean exporterValue = Boolean.FALSE;
		if (userInfo.containsKey("exporter")) {
			if (userInfo.get("exporter") instanceof Number) {
				exporterValue = ((Number) userInfo.get("exporter")).intValue() == 1;
			} else {
				exporterValue = Boolean.parseBoolean(userInfo.get("exporter") + "");
			}
		}

		String newSalt = null;
		String newHashPass = null;

		// cannot edit a user to match another user when native... would cause some
		// serious issues :/
		// so we will check if you are switching to a native
		boolean isNative = false;
		if (type != null && !type.isEmpty()) {
			isNative = type.equalsIgnoreCase("NATIVE");
		} else {
			isNative = SecurityQueryUtils.isUserType(userId, AuthProvider.NATIVE);
		}
		if (isNative) {
			// username cannot be changed and must match the userid
			if (!userId.equals(username)) {
				throw new IllegalArgumentException(
						"For native users, the id and the username must match and cannot be updated");
			}
		} else {
			// Only native logins keep a password here, so one sent for another type is
			// ignored
			password = null;
		}

		boolean updatePassword = isNative && password != null && !password.isEmpty();

		// grab and validate all these errors together...
		// TODO: should combine with the above errors as well
		String error = "";
		if (email != null && !email.isEmpty()) {
			try {
				validEmail(email, false);
			} catch (Exception e) {
				classLogger.error("The new email of user {} was not accepted", Utility.cleanLogString(userId), e);
				error += e.getMessage();
			}
		}
		if (updatePassword) {
			try {
				validPassword(userId, AuthProvider.NATIVE, password);
			} catch (Exception e) {
				classLogger.error("The new password of user {} was not accepted", Utility.cleanLogString(userId), e);
				error += e.getMessage();
			}
			if (error.isEmpty()) {
				newSalt = AbstractSecurityUtils.generateSalt();
				newHashPass = AbstractSecurityUtils.hash(password, newSalt);
			}
		}
		if (phone != null && !phone.isEmpty()) {
			try {
				phone = formatPhone(phone);
			} catch (Exception e) {
				classLogger.error("The new phone number of user {} was not accepted", Utility.cleanLogString(userId),
						e);
				error += e.getMessage();
			}
		}

		if (error != null && !error.isEmpty()) {
			throw new IllegalArgumentException(error);
		}

		/**
		 * Create ps and add updated rows to ps and values
		 */

		String[] whereCol = { "ID", "TYPE" };
		// a role changes only when the edit names it, so an edit that leaves one out
		// (for example, renaming the last admin) keeps the role as it is
		final boolean updateAdmin = userInfo.containsKey("admin");
		final boolean updatePublisher = userInfo.containsKey("publisher");
		final boolean updateExporter = userInfo.containsKey("exporter");
		List<String> columnsToUpdate = new ArrayList<>(List.of("EMAIL", "USERNAME", "NAME"));
		if (updateAdmin) {
			columnsToUpdate.add("ADMIN");
		}
		if (updatePublisher) {
			columnsToUpdate.add("PUBLISHER");
		}
		if (updateExporter) {
			columnsToUpdate.add("EXPORTER");
		}
		columnsToUpdate.addAll(List.of("PHONE", "PHONEEXTENSION", "COUNTRYCODE"));
		if (updatePassword) {
			columnsToUpdate.addAll(List.of("PASSWORD", "SALT"));
		}

		String editUserQuery = securityDb.getQueryUtil().createUpdatePreparedStatementString("SMSS_USER",
				columnsToUpdate.toArray(new String[0]), whereCol);
		Map<String, Object> auditBefore = getUserAuditSnapshot(userId, type);
		// read before the write, so the audit trail records the limit it replaces
		ModelUsageLimit allModelsBefore = changeAllModelsDefault ? SecurityModelUsageLimitUtils.getLimit(allModelsKey)
				: null;
		try {
			// read before the write, since the password rules can be loaded from the
			// database
			int passReuseCount = updatePassword ? PasswordRequirements.getInstance().getPassReuseCount() : 0;
			Boolean boundAdminValue = adminValue;
			Boolean boundPublisherValue = publisherValue;
			Boolean boundExporterValue = exporterValue;
			String boundPhone = phone;
			String boundNewSalt = newSalt;
			String boundNewHashPass = newHashPass;
			QueryExecutionUtility.write(securityDb, connection -> {
				int updated = QueryExecutionUtility.executeUpdate(connection, editUserQuery, editUserPs -> {
					int i = 1;
					editUserPs.setString(i++, email);
					editUserPs.setString(i++, username);
					editUserPs.setString(i++, name);
					if (updateAdmin) {
						editUserPs.setBoolean(i++, boundAdminValue);
					}
					if (updatePublisher) {
						editUserPs.setBoolean(i++, boundPublisherValue);
					}
					if (updateExporter) {
						editUserPs.setBoolean(i++, boundExporterValue);
					}
					editUserPs.setString(i++, boundPhone);
					editUserPs.setString(i++, phoneExtension);
					editUserPs.setString(i++, countryCode);
					// we have these to update as well for native
					if (updatePassword) {
						editUserPs.setString(i++, boundNewHashPass);
						editUserPs.setString(i++, boundNewSalt);
					}
					// Where
					editUserPs.setString(i++, userId);
					editUserPs.setString(i++, type);
				});
				// The default and the new password's history entry, which the reuse rule
				// checks, are saved in the same transaction, and only when a user row with
				// this id and type was updated
				if (updated > 0 && changeAllModelsDefault) {
					SecurityModelUsageLimitUtils.setLimit(connection, allModelsKey, allModelsDefault, null);
				}
				if (updated > 0 && updatePassword) {
					SecurityNativeUserUtils.storeUserPassword(connection, userId, type, boundNewHashPass, boundNewSalt,
							Utility.getCurrentSqlTimestampUTC(), passReuseCount);
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to update user account information in the security database", e);
			throw new IllegalArgumentException(e.getMessage());
		}
		// Who is an admin is cached with the access, and the default with the limits
		if (updateAdmin || changeAllModelsDefault) {
			AccessChangeVersion.markChanged();
		}
		if (changeAllModelsDefault) {
			// the limit as saved: it is written only when the user's row is updated
			ModelUsageLimitAudit.recordAdminChange(null, allModelsKey, allModelsBefore,
					SecurityModelUsageLimitUtils.getLimit(allModelsKey));
		}

		auditEditUser(userId, type, auditBefore, getUserAuditSnapshot(userId, type), updatePassword);
		return true;
	}

	/**
	 * Non-sensitive user fields compared before and after an admin edit.
	 *
	 * @param userId the user's id
	 * @param type   the user's login type
	 * @return the name, email, username and roles as saved now; empty when there is
	 *         no such user or the read fails
	 */
	private static Map<String, Object> getUserAuditSnapshot(String userId, String type) {
		Map<String, Object> snapshot = new LinkedHashMap<>();
		try {
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME", "username"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__ADMIN", "admin"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__PUBLISHER", "publisher"));
			qs.addSelector(new QueryColumnSelector("SMSS_USER__EXPORTER", "exporter"));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", userId));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", type));
			List<Map<String, Object>> rows = QueryExecutionUtility.flushRsToMap(SystemEngineRegistry.getSecurityDb(),
					qs);
			if (rows != null && !rows.isEmpty()) {
				snapshot.putAll(rows.get(0));
			}
		} catch (Exception e) {
			classLogger.debug("Unable to read the user before/after values for the audit trail", e);
		}
		return snapshot;
	}

	/**
	 * Records an admin's edit of a user account in the audit trail. One event holds
	 * the name, email and username that changed. Changed roles (admin, publisher,
	 * exporter) are an event of their own, critical when the user becomes an admin,
	 * and so is a password reset.
	 *
	 * @param userId        the edited user's id
	 * @param type          the edited user's login type
	 * @param before        the account from {@link #getUserAuditSnapshot} before
	 *                      the edit
	 * @param after         the account from {@link #getUserAuditSnapshot} after the
	 *                      edit
	 * @param passwordReset whether the edit set a new password
	 */
	private static void auditEditUser(String userId, String type, Map<String, Object> before, Map<String, Object> after,
			boolean passwordReset) {
		Set<String> roleFields = Set.of("admin", "publisher", "exporter");
		Map<String, Object> oldProfile = new LinkedHashMap<>();
		Map<String, Object> newProfile = new LinkedHashMap<>();
		Map<String, Object> oldRoles = new LinkedHashMap<>();
		Map<String, Object> newRoles = new LinkedHashMap<>();
		Set<String> keys = new HashSet<>(before.keySet());
		keys.addAll(after.keySet());
		// Only the fields whose value changed are recorded, with the roles kept
		// apart from the profile fields
		for (String key : keys) {
			Object oldValue = normalizeAuditValue(before.get(key));
			Object newValue = normalizeAuditValue(after.get(key));
			if (Objects.equals(oldValue, newValue)) {
				continue;
			}
			if (roleFields.contains(key)) {
				oldRoles.put(key, oldValue);
				newRoles.put(key, newValue);
			} else {
				oldProfile.put(key, oldValue);
				newProfile.put(key, newValue);
			}
		}
		auditUserAdmin(null, AuditEventType.USER_UPDATE, userId, type, oldProfile, newProfile,
				Map.of("changedFields", new ArrayList<>(newProfile.keySet())));
		if (!newRoles.isEmpty()) {
			boolean grantedAdmin = Boolean.TRUE.equals(newRoles.get("admin"));
			UserAuditTrailUtils.recordEvent(adminAudit(null, AuditEventType.USER_ROLE_UPDATE)
					.severity(grantedAdmin ? AuditSeverity.CRITICAL : null).subject(userId, type, null)
					.target(AuditTargetType.USER, userId, null).oldValue(oldRoles).newValue(newRoles));
		}
		if (passwordReset) {
			auditUserAdmin(null, AuditEventType.USER_PASSWORD_RESET, userId, type, null, null, null);
		}
	}

	/**
	 * Puts a value in one form, so two reads of a field that did not change compare
	 * as equal: whole numbers become a long, and empty text becomes null.
	 *
	 * @param value the value read, or null
	 * @return the value to compare and record, or null
	 */
	private static Object normalizeAuditValue(Object value) {
		if (value instanceof Number number && !(value instanceof Double || value instanceof Float)) {
			return number.longValue();
		}
		if (value instanceof String text && text.isEmpty()) {
			return null;
		}
		return value;
	}

	/**
	 * Reads the all-models default usage limit sent in a user account update, which
	 * may arrive as a map or as JSON text.
	 *
	 * @param value a model usage limit sent as a map, as JSON text, or null
	 * @return the limit, or null for no limit defined
	 * @throws IllegalArgumentException when the value is not a limit
	 */
	private static ModelUsageLimit readModelUsageLimit(Object value) {
		if (value == null || value instanceof ModelUsageLimit) {
			return (ModelUsageLimit) value;
		}
		if (value instanceof String) {
			return SecurityModelUsageLimitUtils.readJson((String) value);
		}
		if (value instanceof Map) {
			return SecurityModelUsageLimitUtils.readJson(GsonUtility.getDefaultGson().toJson(value));
		}
		throw new IllegalArgumentException("The model usage limit must be an object or JSON text");
	}

	/**
	 * Delete a user, an id and a login type, and all its relationships, including
	 * their model usage limits: the ones on their grants and their all-models
	 * default. The login's own engine, project and insight permissions go with it.
	 * Every table's rows and the limits are deleted in one write, so a failure
	 * deletes none of them, and the delete is audited only once it is saved.
	 *
	 * @param userIdToDelete   the user's id
	 * @param userTypeToDelete the user's login type
	 * @return true once the user is deleted; false when the write failed (error
	 *         logged) and nothing was deleted
	 * @throws IllegalArgumentException when the id or the type is missing
	 */
	public boolean deleteUser(String userIdToDelete, String userTypeToDelete) {
		if (userIdToDelete == null || userIdToDelete.isBlank()) {
			throw new IllegalArgumentException("The user id cannot be null or empty");
		}
		if (userTypeToDelete == null || userTypeToDelete.isBlank()) {
			throw new IllegalArgumentException("The login type cannot be null or empty");
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String[] deleteQueries = new String[] { "DELETE FROM ENGINEPERMISSION WHERE USERID=? AND TYPE=?",
				"DELETE FROM PROJECTPERMISSION WHERE USERID=? AND TYPE=?",
				"DELETE FROM USERINSIGHTPERMISSION WHERE USERID=? AND TYPE=?",
				"DELETE FROM SMSS_USER_ACCESS_KEYS WHERE USERID=? AND TYPE=?",
				"DELETE FROM USERMETA WHERE USERID=? AND TYPE=?", "DELETE FROM SMSS_USER WHERE ID=? AND TYPE=?",
				"DELETE FROM CUSTOMGROUPASSIGNMENT WHERE USERID=? AND TYPE=?",
				"DELETE FROM GROUPMANAGERS WHERE USERID=? AND TYPE=?",
				"DELETE FROM USERENGINEPREFERENCE WHERE USERID=? AND TYPE=?",
				"DELETE FROM USERPROJECTPREFERENCE WHERE USERID=? AND TYPE=?",
				"DELETE FROM USERINSIGHTPREFERENCE WHERE USERID=? AND TYPE=?",
				"DELETE FROM ENGINEACCESSREQUEST WHERE REQUEST_USERID=? AND REQUEST_TYPE=?",
				"DELETE FROM PROJECTACCESSREQUEST WHERE REQUEST_USERID=? AND REQUEST_TYPE=?", };
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				for (String query : deleteQueries) {
					QueryExecutionUtility.executeUpdate(connection, query, ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, userIdToDelete);
						ps.setString(parameterIndex++, userTypeToDelete);
					});
				}
				// the model usage limits, now that the person's grants are gone
				SecurityModelUsageLimitUtils.deleteAllModelsDefault(connection, userIdToDelete, userTypeToDelete);
				SecurityModelUsageLimitUtils.deleteDirectLimitsWithoutGrant(connection, userIdToDelete);
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to delete user {} of login type {} from the security database",
					Utility.cleanLogString(userIdToDelete), Utility.cleanLogString(userTypeToDelete), e);
			return false;
		} finally {
			// The cached access and limits are read again after the write, which can save
			// the delete and still fail releasing its connection
			AccessChangeVersion.markChanged();
		}
		auditUserAdmin(null, AuditEventType.USER_DELETE, userIdToDelete, userTypeToDelete, null, null, null);
		return true;
	}

	/**
	 * Sets the email of the user with this id and login type. The email is trimmed,
	 * and a blank email is stored as null.
	 * 
	 * @param userId   the user's id
	 * @param userType the user's login type
	 * @param newEmail the email
	 * @throws IllegalArgumentException when no account has this id and login type,
	 *                                  or the update fails
	 */
	public void updateUserEmail(String userId, String userType, String newEmail) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "UPDATE SMSS_USER SET EMAIL=? WHERE ID=? AND TYPE=?";
		int updated;
		try {
			String boundQuery = query;
			updated = QueryExecutionUtility.executeUpdate(securityDb, boundQuery, ps -> {
				int parameterIndex = 1;
				securityDb.getQueryUtil().setStringEmptyAsNullable(ps, parameterIndex++, StringUtils.trim(newEmail));
				ps.setString(parameterIndex++, userId);
				ps.setString(parameterIndex++, userType);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update user email", e);
			throw new IllegalArgumentException("An error occurred updating this user's email");
		}
		requireAnAccountMatched(updated, userId, userType);
		auditUserAdmin(null, AuditEventType.USER_UPDATE, userId, userType, null,
				Map.of("email", String.valueOf(newEmail)), Map.of("changedFields", List.of("email")));
	}

	/**
	 * Sets the publishing rights of the user with this id and login type.
	 * 
	 * @param userId      the user's id
	 * @param userType    the user's login type
	 * @param isPublisher whether the user can publish
	 * @throws IllegalArgumentException when no account has this id and login type,
	 *                                  or the update fails
	 */
	public void setUserPublisher(String userId, String userType, boolean isPublisher) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "UPDATE SMSS_USER SET PUBLISHER=? WHERE ID=? AND TYPE=?";
		int updated;
		try {
			String boundQuery = query;
			updated = QueryExecutionUtility.executeUpdate(securityDb, boundQuery, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, isPublisher);
				ps.setString(parameterIndex++, userId);
				ps.setString(parameterIndex++, userType);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update user publisher privilege", e);
			throw new IllegalArgumentException("An error occurred setting this user as a publisher");
		}
		requireAnAccountMatched(updated, userId, userType);
		auditUserAdmin(null, AuditEventType.USER_ROLE_UPDATE, userId, userType, null, Map.of("publisher", isPublisher),
				null);
	}

	/**
	 * Sets the exporting rights of the user with this id and login type.
	 * 
	 * @param userId     the user's id
	 * @param userType   the user's login type
	 * @param isExporter whether the user can export
	 * @throws IllegalArgumentException when no account has this id and login type,
	 *                                  or the update fails
	 */
	public void setUserExporter(String userId, String userType, boolean isExporter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "UPDATE SMSS_USER SET EXPORTER=? WHERE ID=? AND TYPE=?";
		int updated;
		try {
			String boundQuery = query;
			updated = QueryExecutionUtility.executeUpdate(securityDb, boundQuery, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, isExporter);
				ps.setString(parameterIndex++, userId);
				ps.setString(parameterIndex++, userType);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update user exporter privilege", e);
			throw new IllegalArgumentException("An error occurred setting this user as an exporter");
		}
		requireAnAccountMatched(updated, userId, userType);
		auditUserAdmin(null, AuditEventType.USER_ROLE_UPDATE, userId, userType, null, Map.of("exporter", isExporter),
				null);
	}

	/**
	 * Locks or unlocks the account with this id and login type. Unlocking also sets
	 * its last login to now, so the inactivity lock starts counting again.
	 * 
	 * @param userId   the user's id
	 * @param type     the user's login type
	 * @param isLocked whether the account is locked
	 * @throws IllegalArgumentException when no account has this id and login type,
	 *                                  or the update fails
	 */
	public void setUserLock(String userId, String type, boolean isLocked) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = null;
		if (isLocked) {
			query = "UPDATE SMSS_USER SET LOCKED=? WHERE ID=? AND TYPE=?";
		} else {
			query = "UPDATE SMSS_USER SET LOCKED=?, LASTLOGIN=? WHERE ID=? AND TYPE=?";
		}
		int updated;
		try {
			String boundQuery = query;
			updated = QueryExecutionUtility.executeUpdate(securityDb, boundQuery, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, isLocked);
				if (!isLocked) {
					// we reset the counter so lastlogin will be today
					java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
					ps.setTimestamp(parameterIndex++, timestamp);
				}
				ps.setString(parameterIndex++, userId);
				ps.setString(parameterIndex++, type);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update user lock status", e);
			throw new IllegalArgumentException("An error occurred setting this user as locked/unlocked");
		}
		requireAnAccountMatched(updated, userId, type);
		auditUserAdmin(null, isLocked ? AuditEventType.USER_DEACTIVATE : AuditEventType.USER_ACTIVATE, userId, type,
				null, Map.of("locked", isLocked), null);
	}

	/**
	 * Refuses a change to one account when its update changed no row, so a change
	 * for an id and login type that no account has is not answered as done.
	 *
	 * @param updated  the rows the update changed
	 * @param userId   the user id it named
	 * @param userType the login type it named
	 * @throws IllegalArgumentException when no row changed
	 */
	private static void requireAnAccountMatched(int updated, String userId, String userType) {
		if (updated == 0) {
			throw new IllegalArgumentException(
					"No account has the user id " + userId + " and the login type " + userType);
		}
	}

	/**
	 * Sets metadata on a user. The values saved under each key given are replaced,
	 * and the user's other metadata stays as it is. A save that fails is logged and
	 * changes nothing.
	 *
	 * @param userId   the user's id
	 * @param userType the user's login type
	 * @param metadata the new values by metadata key; a collection is saved as one
	 *                 row per item, in its order
	 */
	public void updateUserMetadata(String userId, AuthProvider userType, Map<String, ?> metadata) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				String userTypeString = userType.toString();

				// first do a delete
				String deleteQ = "DELETE FROM USERMETA WHERE METAKEY=? AND USERID=? AND TYPE=?";

				// Only the keys being set are cleared; the user's other metadata stays
				QueryExecutionUtility.executeBatch(connection, deleteQ, metadata.keySet(), (deletePs, field) -> {
					int parameterIndex = 1;
					deletePs.setString(parameterIndex++, field);
					deletePs.setString(parameterIndex++, userId);
					deletePs.setString(parameterIndex++, userTypeString);
				});

				// now we do the new insert with the order of the tags
				String query = securityDb.getQueryUtil().createInsertPreparedStatementString("USERMETA",
						new String[] { "USERID", "TYPE", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					for (String field : metadata.keySet()) {
						Object val = metadata.get(field);
						List<Object> values = new ArrayList<>();
						// A collection is stored as one row per item, with its position as
						// the order
						if (val instanceof Collection) {
							values.addAll((Collection<Object>) val);
						} else {
							values.add(val);
						}

						for (int i = 0; i < values.size(); i++) {
							int parameterIndex = 1;
							Object fieldVal = values.get(i);

							ps.setString(parameterIndex++, userId);
							ps.setString(parameterIndex++, userTypeString);
							ps.setString(parameterIndex++, field);
							ps.setString(parameterIndex++, fieldVal + "");
							ps.setInt(parameterIndex++, i);
							ps.addBatch();
						}
					}
				});
				return null;
			});
			auditUserAdmin(null, AuditEventType.USER_UPDATE, userId, userType == null ? null : userType.toString(),
					null, null, Map.of("field", "metadata", "metadataKeys", new ArrayList<>(metadata.keySet())));
		} catch (Exception e) {
			classLogger.error("Failed to update user metadata", e);
		}
	}

	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////

	/*
	 * METHODS FOR DATABASE AUTHORIZATION THAT ARE AT THE ADMIN LEVEL
	 */

	/**
	 * Lists every engine on the server for an admin, sorted by name, with no
	 * permission or creator filters.
	 *
	 * @param engineFilter         keep only these engine ids; null or empty for
	 *                             every engine
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or empty for no
	 *                             limit
	 * @param offset               how many engines to skip; null or empty for none
	 * @return one map per engine, with its details
	 */
	public List<Map<String, Object>> getAllEngineSettings(List<String> engineFilter, List<String> engineTypes,
			Map<String, Object> engineMetadataFilter, String searchTerm, String limit, String offset) {
		return getAllEngineSettings(engineFilter, engineTypes, engineMetadataFilter, searchTerm, limit, offset, null);
	}

	/**
	 * Lists every engine on the server for an admin, in the given sort order, with
	 * no permission or creator filters.
	 *
	 * @param engineFilter         keep only these engine ids; null or empty for
	 *                             every engine
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or empty for no
	 *                             limit
	 * @param offset               how many engines to skip; null or empty for none
	 * @param sortFields           sort keys and directions: ENGINENAME or
	 *                             DATECREATED mapped to ASC or DESC; null or empty
	 *                             to sort by name
	 * @return one map per engine, with its details
	 */
	public List<Map<String, Object>> getAllEngineSettings(List<String> engineFilter, List<String> engineTypes,
			Map<String, Object> engineMetadataFilter, String searchTerm, String limit, String offset,
			Map<String, String> sortFields) {
		return getAllEngineSettings(engineFilter, engineTypes, engineMetadataFilter, searchTerm, limit, offset,
				sortFields, null, null, null, null);
	}

	/**
	 * Get every engine on the server, for an admin.
	 *
	 * @param engineFilter         keep only these engine ids; null or empty for
	 *                             every engine
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or empty for no
	 *                             limit
	 * @param offset               how many engines to skip; null or empty for none
	 * @param sortFields           sort keys and directions: ENGINENAME or
	 *                             DATECREATED mapped to ASC or DESC; null or empty
	 *                             to sort by name. The name sort uses the display
	 *                             name, else the name, ignoring case
	 * @param permissionUser       the login id of the user whose grants
	 *                             {@code effectivePermissions} checks; when set,
	 *                             each row also reports the highest level of that
	 *                             user's own grants in effect as
	 *                             {@code permission_user_permission} and of the
	 *                             custom teams they are in now as
	 *                             {@code permission_user_group_permission}
	 * @param permissionUserType   the login type of {@code permissionUser}, such as
	 *                             {@code NATIVE}; required with it
	 * @param effectivePermissions keep only the engines on which
	 *                             {@code permissionUser} holds one of these
	 *                             {@link prerna.auth.AccessPermissionEnum} ids now,
	 *                             counting their own and their custom teams' grants
	 *                             in effect by the rules of
	 *                             {@link CurrentPermissionLevel} (login provider
	 *                             groups are known only while that user is signed
	 *                             in), with a global engine counting as read only;
	 *                             null or empty for no filter
	 * @param createdBy            keep only the engines created by one of these
	 *                             (login id, login type) pairs, as
	 *                             {@link User#getUserIdAndType(User)} returns them;
	 *                             null or empty for no filter
	 * @return one map per engine, with its details
	 * @throws IllegalArgumentException when {@code effectivePermissions} is given
	 *                                  without {@code permissionUser}, {@code
	 *                                  permissionUser} is given without {@code
	 *                                  permissionUserType}, or a level is not an
	 *                                  {@link prerna.auth.AccessPermissionEnum} id
	 */
	public List<Map<String, Object>> getAllEngineSettings(List<String> engineFilter, List<String> engineTypes,
			Map<String, Object> engineMetadataFilter, String searchTerm, String limit, String offset,
			Map<String, String> sortFields, String permissionUser, String permissionUserType,
			Collection<Integer> effectivePermissions, Collection<Pair<String, String>> createdBy) {

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		qs.addSelector(new QueryColumnSelector("ENGINE__COST", "engine_cost"));
		qs.addSelector(new QueryColumnSelector("ENGINE__DISCOVERABLE", "engine_discoverable"));
		qs.addSelector(new QueryColumnSelector("ENGINE__GLOBAL", "engine_global"));
		qs.addSelector(new QueryColumnSelector("ENGINE__CREATEDBY", "engine_created_by"));
		qs.addSelector(new QueryColumnSelector("ENGINE__CREATEDBYTYPE", "engine_created_by_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__DATECREATED", "engine_date_created"));
		// the name sort follows the name shown, as the user's own list does
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("ENGINE__ENGINEDISPLAYNAME", "ENGINE__ENGINENAME", "display_name"),
				"low_engine_name"));

		// legacy alias names
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "database_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "database_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "app_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "app_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__GLOBAL", "app_global"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));

		if (engineFilter != null && !engineFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineFilter));
		}
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
		}
		addPermissionUserFilters(qs, PermissionTargetResource.TargetResourceType.ENGINE, "ENGINE__ENGINEID",
				"ENGINE__GLOBAL", permissionUser, permissionUserType, effectivePermissions);
		if (createdBy != null && !createdBy.isEmpty()) {
			qs.addExplicitFilter(getCreatedByFilter("ENGINE__CREATEDBY", "ENGINE__CREATEDBYTYPE", createdBy));
		}
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINENAME", searchTerm));
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINEID", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINEDISPLAYNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		// filtering by enginemeta key-value pairs (i.e. <tag>:value): for each pair,
		// add in-filter against engineids from subquery
		if (engineMetadataFilter != null && !engineMetadataFilter.isEmpty()) {
			for (String k : engineMetadataFilter.keySet()) {
				SelectQueryStruct subQs = new SelectQueryStruct();
				subQs.addSelector(new QueryColumnSelector("ENGINEMETA__ENGINEID"));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", k));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAVALUE", "==",
						engineMetadataFilter.get(k)));
				qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "==", subQs));
			}
		}

		// add the sort
		if (sortFields == null || sortFields.isEmpty()) {
			qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));
		} else {
			Set<String> sortKeys = sortFields.keySet();
			Set<String> validSorts = new HashSet<>(Arrays.asList("ENGINENAME", "DATECREATED"));
			if (sortFields.containsKey(null) || sortFields.containsValue(null)) {
				throw new SemossPixelException("Sort parameters cannot contain null keys or values");
			}
			if (!validSorts.containsAll(sortKeys)) {
				throw new SemossPixelException(
						"Invalid Sort Parameters passed: Only \"ENGINENAME\" and \"DATECREATED\" are supported");
			}
			for (String s : sortKeys) {
				if ("ENGINENAME".equals(s)) {
					qs.addOrderBy("low_engine_name", sortFields.getOrDefault(s, "ASC"));
				} else {
					qs.addOrderBy("ENGINE__" + s, sortFields.getOrDefault(s, "ASC"));
				}
			}
		}

		// -1, the query's own default, leaves it with no limit or offset
		Long long_limit = -1L;
		Long long_offset = -1L;
		if (limit != null && !limit.trim().isEmpty()) {
			long_limit = Long.parseLong(limit);
		}
		if (offset != null && !offset.trim().isEmpty()) {
			long_offset = Long.parseLong(offset);
		}
		qs.setLimit(long_limit);
		qs.setOffSet(long_offset);

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Join one user's current levels onto an admin resource list and, when levels
	 * are given, keep only the resources on which that user holds one of them now.
	 * The highest level of the user's own grants in effect and of the custom teams
	 * they are in now are joined as {@code permission_user_permission} and
	 * {@code permission_user_group_permission}, by the rules of
	 * {@link CurrentPermissionLevel#joinCurrentLevels}. Login provider groups are
	 * only known while that user is signed in, so they are not counted. Nothing is
	 * joined without a permission user.
	 *
	 * @param qs                   the admin list query
	 * @param type                 {@code PROJECT} or {@code ENGINE}
	 * @param resourceIdCol        the resource id column, such as
	 *                             {@code PROJECT__PROJECTID}
	 * @param globalCol            the resource's global flag, such as
	 *                             {@code PROJECT__GLOBAL}
	 * @param permissionUser       the login id of the user whose grants to check;
	 *                             may be null
	 * @param permissionUserType   that login's type; required with the id
	 * @param effectivePermissions the levels to keep; null or empty to only join
	 * @throws IllegalArgumentException when levels are given without a permission
	 *                                  user, or a permission user without their
	 *                                  login type
	 */
	private static void addPermissionUserFilters(SelectQueryStruct qs, PermissionTargetResource.TargetResourceType type,
			String resourceIdCol, String globalCol, String permissionUser, String permissionUserType,
			Collection<Integer> effectivePermissions) {
		String userId = ValueUtils.trimToNull(permissionUser);
		boolean hasLevels = effectivePermissions != null && !effectivePermissions.isEmpty();
		if (userId == null) {
			if (hasLevels) {
				throw new IllegalArgumentException("A permission filter needs the user whose permission it checks");
			}
			return;
		}
		// A user is their id and their login type together, since the same id under
		// another login type is another person
		String userType = ValueUtils.trimToNull(permissionUserType);
		if (userType == null) {
			throw new IllegalArgumentException("The login type of the permission user is required with their id");
		}
		String userAlias = "PERMISSION_USER_GRANTS";
		String groupAlias = "PERMISSION_USER_GROUP_GRANTS";
		CurrentPermissionLevel.joinCurrentLevels(qs, type, resourceIdCol, userId, userType, userAlias, groupAlias);

		qs.addSelector(new QueryColumnSelector(userAlias + "__PERMISSION", "permission_user_permission"));
		qs.addSelector(new QueryColumnSelector(groupAlias + "__PERMISSION", "permission_user_group_permission"));

		if (hasLevels) {
			qs.addExplicitFilter(getEffectivePermissionFilter(userAlias + "__PERMISSION", groupAlias + "__PERMISSION",
					globalCol, effectivePermissions));
		}
	}

	/**
	 * What a person can use now, and how they get through each dependency link, for
	 * an admin's User Access view.
	 *
	 * <p>
	 * {@code access} has every engine and then every project they can use, one row
	 * each, in order of id, by the rules the platform's own access checks read
	 * ({@link CurrentPermissionLevel}): their own grants in effect, the grants of
	 * the custom teams they are in now, and the public engines and projects. Login
	 * provider groups are only known while the person is signed in, so they are not
	 * counted. The highest level wins; a tie goes to the person's own grant, then a
	 * team's, then the item being public.
	 * </p>
	 *
	 * <p>
	 * {@code links} has every link a path of theirs reaches, walked from everything
	 * they can use the way the engine access check lets their calls through
	 * ({@link CatalogDependencyReach}), in the order the walk reached them; a link
	 * no path reaches is left out. {@code reachedIds} has the engines and projects
	 * they reach only through delegated permissions.
	 * </p>
	 *
	 * @param userId   the person's login id
	 * @param userType the login's type, such as {@code NATIVE}; null or blank
	 *                 matches the id alone
	 * @return {@code access}, a row for each engine and project with its
	 *         {@code id}, its {@code kind} ({@code ENGINE} or {@code PROJECT}), the
	 *         person's {@code permission} (1 owner, 2 edit, 3 read only), its
	 *         {@code source} ({@code DIRECT}, {@code TEAM} or {@code PUBLIC}), and
	 *         the {@code teamId} and {@code teamType} of the custom team that gives
	 *         it, null for any other source; {@code links}, a row for each link
	 *         reached with its {@code id} (the catalog item, the dependency and the
	 *         role, joined with {@code |}, as the admin graph names its edges), its
	 *         {@code access} ({@code OWN}, {@code DELEGATED} or {@code GAP}) and
	 *         {@code delegatedTo}, the ids of the apps, agents and engines whose
	 *         delegated permissions cover it on the paths that are covered; and
	 *         {@code reachedIds}, in order
	 * @throws IllegalArgumentException when no id is given, or the rows cannot be
	 *                                  read
	 * @throws IllegalStateException    when the links cannot be read
	 */
	public static Map<String, Object> getUserCatalogAccess(String userId, String userType) {
		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor(userId, userType);
		// What the person can use themselves, engines first, then projects
		List<Map<String, Object>> access = new ArrayList<>();
		addAccessRows(access, CatalogTypes.Kind.ENGINE, permissions.accessByEngineId());
		addAccessRows(access, CatalogTypes.Kind.PROJECT, permissions.accessByProjectId());

		// How they get through each link their calls can reach, walked from
		// everything they can use, each named by the edge id the admin graph gives it
		CatalogDependencyReach reach = CatalogDependencyReach.fromEverythingUsable(permissions);
		List<Map<String, Object>> links = new ArrayList<>(reach.links().size());
		for (CatalogDependencyReach.ReachedLink reached : reach.links()) {
			Map<String, Object> link = new LinkedHashMap<>();
			link.put("id", reached.link().edgeId());
			link.put("access", reached.access().name());
			link.put("delegatedTo", new ArrayList<>(reached.delegatedTo()));
			links.add(link);
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("access", access);
		result.put("links", links);
		result.put("reachedIds", new ArrayList<>(reach.reachedThroughDelegatedPermission()));
		return result;
	}

	/**
	 * Adds one row for each engine or project a person can use, for the
	 * {@code access} of {@link #getUserCatalogAccess}: its id, its kind, the level,
	 * where the level comes from, and the team that gives it.
	 *
	 * @param rows   the rows to add to
	 * @param kind   whether they are engines or projects
	 * @param access the person's access by engine or project id
	 */
	private static void addAccessRows(List<Map<String, Object>> rows, CatalogTypes.Kind kind,
			Map<String, UserAccess> access) {
		for (Map.Entry<String, UserAccess> entry : access.entrySet()) {
			UserAccess userAccess = entry.getValue();
			Map<String, Object> row = new LinkedHashMap<>();
			row.put("id", entry.getKey());
			row.put("kind", kind.name());
			row.put("permission", userAccess.level().getId());
			row.put("source", userAccess.source().name());
			row.put("teamId", userAccess.teamId());
			row.put("teamType", userAccess.teamType());
			rows.add(row);
		}
	}

	/**
	 * Lists every project on the server for an admin, filtered by id, type,
	 * metadata and search term, one page at a time.
	 *
	 * @param projectFilter         keep only these project ids; null or empty for
	 *                              every project
	 * @param typeFilter            keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param searchTerm            keep only the projects whose id, name, or
	 *                              display name matches; null or blank for no
	 *                              search
	 * @param limit                 the most projects to return; null or empty for
	 *                              no limit
	 * @param offset                how many projects to skip; null or empty for
	 *                              none
	 * @return one map per project, with its details, sorted by name
	 */
	public List<Map<String, Object>> getAllProjectSettings(List<String> projectFilter, List<String> typeFilter,
			Map<String, Object> projectMetadataFilter, String searchTerm, String limit, String offset) {
		return getAllProjectSettings(projectFilter, typeFilter, projectMetadataFilter, searchTerm, limit, offset, null);
	}

	/**
	 * Lists every project on the server for an admin, in the given sort order, with
	 * no permission or creator filters.
	 *
	 * @param projectFilter         keep only these project ids; null or empty for
	 *                              every project
	 * @param typeFilter            keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param searchTerm            keep only the projects whose id, name, or
	 *                              display name matches; null or blank for no
	 *                              search
	 * @param limit                 the most projects to return; null or empty for
	 *                              no limit
	 * @param offset                how many projects to skip; null or empty for
	 *                              none
	 * @param sortFields            sort keys and directions: PROJECTNAME,
	 *                              DATECREATED, or DATELASTEDITED mapped to ASC or
	 *                              DESC; null or empty to sort by name
	 * @return one map per project, with its details
	 */
	public List<Map<String, Object>> getAllProjectSettings(List<String> projectFilter, List<String> typeFilter,
			Map<String, Object> projectMetadataFilter, String searchTerm, String limit, String offset,
			Map<String, String> sortFields) {
		return getAllProjectSettings(projectFilter, typeFilter, projectMetadataFilter, searchTerm, limit, offset,
				sortFields, null, null, null, null);
	}

	/**
	 * Get every project on the server, for an admin.
	 *
	 * @param projectFilter         keep only these project ids; null or empty for
	 *                              every project
	 * @param typeFilter            keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param searchTerm            keep only the projects whose id, name, or
	 *                              display name matches; null or blank for no
	 *                              search
	 * @param limit                 the most projects to return; null or empty for
	 *                              no limit
	 * @param offset                how many projects to skip; null or empty for
	 *                              none
	 * @param sortFields            sort keys and directions: PROJECTNAME,
	 *                              DATECREATED, or DATELASTEDITED mapped to ASC or
	 *                              DESC; null or empty to sort by name. The name
	 *                              sort uses the display name, else the name,
	 *                              ignoring case
	 * @param permissionUser        the login id of the user whose grants
	 *                              {@code effectivePermissions} checks; when set,
	 *                              each row also reports the highest level of that
	 *                              user's own grants in effect as
	 *                              {@code permission_user_permission} and of the
	 *                              custom teams they are in now as
	 *                              {@code permission_user_group_permission}
	 * @param permissionUserType    the login type of {@code permissionUser}, such
	 *                              as {@code NATIVE}; required with it
	 * @param effectivePermissions  keep only the projects on which
	 *                              {@code permissionUser} holds one of these
	 *                              {@link prerna.auth.AccessPermissionEnum} ids
	 *                              now, counting their own and their custom teams'
	 *                              grants in effect by the rules of
	 *                              {@link CurrentPermissionLevel} (login provider
	 *                              groups are known only while that user is signed
	 *                              in), with a global project counting as read
	 *                              only; null or empty for no filter
	 * @param createdBy             keep only the projects created by one of these
	 *                              (login id, login type) pairs, as
	 *                              {@link User#getUserIdAndType(User)} returns
	 *                              them; null or empty for no filter
	 * @return one map per project, with its details
	 * @throws IllegalArgumentException when {@code effectivePermissions} is given
	 *                                  without {@code permissionUser}, {@code
	 *                                  permissionUser} is given without {@code
	 *                                  permissionUserType}, or a level is not an
	 *                                  {@link prerna.auth.AccessPermissionEnum} id
	 */
	public List<Map<String, Object>> getAllProjectSettings(List<String> projectFilter, List<String> typeFilter,
			Map<String, Object> projectMetadataFilter, String searchTerm, String limit, String offset,
			Map<String, String> sortFields, String permissionUser, String permissionUserType,
			Collection<Integer> effectivePermissions, Collection<Pair<String, String>> createdBy) {

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		String projectPrefix = "PROJECT__";
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTDISPLAYNAME", "project_display_name"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "COST", "project_cost"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "GLOBAL", "project_global"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "DISCOVERABLE", "project_discoverable"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "IS_TEMPLATE", "project_is_template"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "HAS_CUSTOM_LOGIN", "project_has_custom_login"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "CATALOGNAME", "project_catalog_name"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "CREATEDBY", "project_created_by"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "CREATEDBYTYPE", "project_created_by_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "DATECREATED", "project_date_created"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "DATELASTEDITED", "project_date_last_edited"));
		// dont forget reactors/portal information
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHED", "project_portal_published_date"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHEDUSER", "project_published_user"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHEDTYPE", "project_published_user_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "REACTORSCOMPILED", "project_reactors_compiled_date"));
		qs.addSelector(
				new QueryColumnSelector(projectPrefix + "REACTORSCOMPILEDUSER", "project_reactors_compiled_user"));
		qs.addSelector(
				new QueryColumnSelector(projectPrefix + "REACTORSCOMPILEDTYPE", "project_reactors_compiled_user_type"));
		// the name sort follows the name shown, as the user's own list does
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("PROJECT__PROJECTDISPLAYNAME", "PROJECT__PROJECTNAME", "display_name"),
				"low_project_name"));

		if (projectFilter != null && !projectFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectFilter));
		}
		if (typeFilter != null && !typeFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__TYPE", "==", typeFilter));
		}
		addPermissionUserFilters(qs, PermissionTargetResource.TargetResourceType.PROJECT, "PROJECT__PROJECTID",
				"PROJECT__GLOBAL", permissionUser, permissionUserType, effectivePermissions);
		if (createdBy != null && !createdBy.isEmpty()) {
			qs.addExplicitFilter(getCreatedByFilter("PROJECT__CREATEDBY", "PROJECT__CREATEDBYTYPE", createdBy));
		}
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTID", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTNAME", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTDISPLAYNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		// filtering by projectmeta key-value pairs (i.e. <tag>:value): for each pair,
		// add in-filter against projectids from subquery
		if (projectMetadataFilter != null && !projectMetadataFilter.isEmpty()) {
			for (String k : projectMetadataFilter.keySet()) {
				SelectQueryStruct subQs = new SelectQueryStruct();
				subQs.addSelector(new QueryColumnSelector("PROJECTMETA__PROJECTID"));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", k));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAVALUE", "==",
						projectMetadataFilter.get(k)));
				qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "==", subQs));
			}
		}

		if (sortFields == null || sortFields.isEmpty()) {
			qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));
		} else {
			for (Map.Entry<String, String> sortEntry : sortFields.entrySet()) {
				String sortKey = sortEntry.getKey();
				String sortDirection = sortEntry.getValue();
				if (sortKey == null || sortDirection == null) {
					throw new SemossPixelException("Sort parameters cannot contain null keys or values");
				}
				// Keys match without underscores and in any case, so project_name and
				// PROJECTNAME are the same key
				String normalizedKey = sortKey.replace("_", "").toUpperCase();
				if ("PROJECTNAME".equals(normalizedKey)) {
					qs.addOrderBy("low_project_name", sortDirection);
				} else if ("DATECREATED".equals(normalizedKey)) {
					qs.addOrderBy(projectPrefix + "DATECREATED", sortDirection);
				} else if ("DATELASTEDITED".equals(normalizedKey)) {
					qs.addOrderBy(projectPrefix + "DATELASTEDITED", sortDirection);
				} else {
					throw new SemossPixelException(
							"Invalid Sort Parameters passed: Only \"PROJECTNAME\", \"DATECREATED\", and \"DATELASTEDITED\" are supported");
				}
			}
		}

		// -1, the query's own default, leaves it with no limit or offset
		Long long_limit = -1L;
		Long long_offset = -1L;
		if (limit != null && !limit.trim().isEmpty()) {
			long_limit = Long.parseLong(limit);
		}
		if (offset != null && !offset.trim().isEmpty()) {
			long_offset = Long.parseLong(offset);
		}
		qs.setLimit(long_limit);
		qs.setOffSet(long_offset);

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Set if engine should be public or not
	 *
	 * @param engineId the engine
	 * @param global   whether the engine is public
	 * @return always true, as an update that fails throws an exception
	 */
	public boolean setEngineGlobal(String engineId, boolean global) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE ENGINE SET GLOBAL=? WHERE ENGINEID=?", ps -> {
				ps.setBoolean(1, global);
				ps.setString(2, engineId);
			});
			// Anyone can read a public engine, and the public use limit applies only on
			// a public model
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update engine global visibility setting", e);
			throw new IllegalArgumentException("An error occurred setting the engine public");
		}
		auditEngineChange(AuditEventType.ENGINE_GLOBAL_UPDATE, engineId, Map.of("field", "global", "global", global));
		return true;
	}

	/**
	 * Set if the engine is discoverable to all users on this instance
	 *
	 * @param engineId     the engine
	 * @param discoverable whether people with no access can see the engine and ask
	 *                     for access
	 * @return always true, as an update that fails throws an exception
	 */
	public boolean setEngineDiscoverable(String engineId, boolean discoverable) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE ENGINE SET DISCOVERABLE=? WHERE ENGINEID=?", ps -> {
				ps.setBoolean(1, discoverable);
				ps.setString(2, engineId);
			});
			// The platform reads a discoverable engine for anyone, so the cached access
			// is read again
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update engine discoverability setting", e);
			throw new IllegalArgumentException("An error occurred setting the engine discoverable flag");
		}
		auditEngineChange(AuditEventType.ENGINE_DISCOVERABLE_UPDATE, engineId,
				Map.of("field", "discoverable", "discoverable", discoverable));
		return true;
	}

	/**
	 * Sets the display name of any engine in the security database, where catalog
	 * listings, page headers and search read it.
	 *
	 * @param engineId    the engine
	 * @param displayName the new display name
	 * @throws IllegalArgumentException when the name is blank or cannot be saved
	 */
	public void setEngineDisplayName(String engineId, String displayName) {
		if (displayName == null || displayName.isBlank()) {
			throw new IllegalArgumentException("Display name cannot be null or blank.");
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE ENGINE SET ENGINEDISPLAYNAME=? WHERE ENGINEID=?",
					ps -> {
						ps.setString(1, displayName);
						ps.setString(2, engineId);
					});
		} catch (Exception e) {
			classLogger.error("Failed to update the display name of engine {}", engineId, e);
			throw new IllegalArgumentException("An error occurred updating the engine display name");
		}
		auditEngineChange(AuditEventType.ENGINE_DISPLAY_NAME_UPDATE, engineId,
				Map.of("field", "displayName", "displayName", displayName));
	}

	/**
	 * Sets the display name of any project in the security database, where catalog
	 * listings, page headers and search read it.
	 *
	 * @param projectId   the project
	 * @param displayName the new display name
	 * @throws IllegalArgumentException when the name is blank or cannot be saved
	 */
	public void setProjectDisplayName(String projectId, String displayName) {
		if (displayName == null || displayName.isBlank()) {
			throw new IllegalArgumentException("Display name cannot be null or blank.");
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET PROJECTDISPLAYNAME=? WHERE PROJECTID=?",
					ps -> {
						ps.setString(1, displayName);
						ps.setString(2, projectId);
					});
		} catch (Exception e) {
			classLogger.error("Failed to update the display name of project {}", projectId, e);
			throw new IllegalArgumentException("An error occurred updating the project display name");
		}
		auditProjectChange(AuditEventType.PROJECT_DISPLAY_NAME_UPDATE, projectId,
				Map.of("field", "displayName", "displayName", displayName));
	}

	/**
	 * Sets whether a project is public. A Digital Twin cannot be made public.
	 *
	 * @param projectId the project
	 * @param global    whether the project is public
	 * @return always true, as an update that fails throws an exception
	 */
	public boolean setProjectGlobal(String projectId, boolean global) {
		if (global) {
			SecurityProjectUtils.requireNotDigitalTwin(projectId);
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET GLOBAL=? WHERE PROJECTID=?", ps -> {
				ps.setBoolean(1, global);
				ps.setString(2, projectId);
			});
			// Anyone can read a public project, so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update project global visibility setting", e);
			throw new IllegalArgumentException("An error occurred setting the project public");
		}
		auditProjectChange(AuditEventType.PROJECT_GLOBAL_UPDATE, projectId,
				Map.of("field", "global", "global", global));
		return true;
	}

	/**
	 * Set whether viewers may clone a project as a template.
	 *
	 * @param projectId  project identifier
	 * @param isTemplate whether the project is a template
	 * @return {@code true} when the flag is updated
	 */
	public boolean setProjectTemplate(String projectId, boolean isTemplate) {
		if (isTemplate) {
			SecurityProjectUtils.requireNotDigitalTwin(projectId);
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				try (PreparedStatement ps = connection
						.prepareStatement("UPDATE PROJECT SET IS_TEMPLATE=? WHERE PROJECTID=?")) {
					ps.setBoolean(1, isTemplate);
					ps.setString(2, projectId);
					int updatedRows = ps.executeUpdate();
					if (updatedRows != 1) {
						throw new IllegalArgumentException("Project does not exist");
					}

				}
				return null;
			});
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update project template setting", e);
			throw new IllegalArgumentException("An error occurred setting the project template flag", e);
		}
		auditProjectChange(AuditEventType.PROJECT_TEMPLATE_UPDATE, projectId,
				Map.of("field", "template", "template", isTemplate));
		return true;
	}

	/**
	 * Sets whether a project has a login page of its own in its portal, as an
	 * admin. With it, the portal is served to signed out visitors so they can sign
	 * in there. A Digital Twin never has one, since it is shared with named people
	 * only.
	 *
	 * @param projectId      the project
	 * @param hasCustomLogin whether the project has its own login page
	 * @throws IllegalArgumentException when the project is a Digital Twin, or does
	 *                                  not exist
	 */
	public void setProjectCustomLogin(String projectId, boolean hasCustomLogin) {
		if (hasCustomLogin) {
			SecurityProjectUtils.requireNotDigitalTwin(projectId);
		}
		SecurityProjectUtils.updateProjectCustomLogin(projectId, hasCustomLogin);
		auditProjectChange(AuditEventType.PROJECT_CUSTOM_LOGIN_UPDATE, projectId,
				Map.of("field", "customLogin", "customLogin", hasCustomLogin));
	}

	/**
	 * Sets whether a project is discoverable to all users on this instance. A
	 * Digital Twin cannot be made discoverable.
	 *
	 * @param projectId    the project
	 * @param discoverable whether people with no access can see the project and ask
	 *                     for access
	 * @return always true, as an update that fails throws an exception
	 */
	public boolean setProjectDiscoverable(String projectId, boolean discoverable) {
		if (discoverable) {
			SecurityProjectUtils.requireNotDigitalTwin(projectId);
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET DISCOVERABLE=? WHERE PROJECTID=?",
					ps -> {
						ps.setBoolean(1, discoverable);
						ps.setString(2, projectId);
					});
			// The platform reads a discoverable project for anyone, so the cached access
			// is read again
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update project discoverability setting", e);
			throw new IllegalArgumentException("An error occurred setting the project discoverable flag");
		}
		auditProjectChange(AuditEventType.PROJECT_DISCOVERABLE_UPDATE, projectId,
				Map.of("field", "discoverable", "discoverable", discoverable));
		return true;
	}

	/**
	 * Lists the people given access to an engine, for the admin list of its users.
	 * Access given through a team is not in it.
	 *
	 * @param engineId    the engine
	 * @param searchParam text to find in the person's id, name, username or email;
	 *                    null or blank for no search
	 * @param permission  the level to keep, by name; null or blank for every level,
	 *                    and a name that is not a level is read as Read-Only
	 * @param limit       the most people to return, or 0 or less for all
	 * @param offset      the people to skip, or 0 or less for none
	 * @return a row for each person, highest level first, with their level, when it
	 *         ends, who gave it and when, and their model usage limit on the engine
	 *         as {@code usage_limit}, or null for no limit defined
	 */
	public List<Map<String, Object>> getEngineUsers(String engineId, String searchParam, String permission, long limit,
			long offset) {
		return SecurityUserEngineUtils.getEngineUsers(engineId, searchParam, permission, limit, offset);
	}

	/**
	 * Counts the users who hold a level on the engine, for paging the admin list of
	 * its users. The search matches user id, name, username or email, and the
	 * permission keeps only users at that level.
	 *
	 * @param engineId    the engine
	 * @param searchParam text to find in the person's id, name, username or email;
	 *                    null or blank for no search
	 * @param permission  the level to keep, by name; null or blank for every level,
	 *                    and a name that is not a level is read as Read-Only
	 * @return the number of people that match
	 */
	public long getEngineUsersCount(String engineId, String searchParam, String permission) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasSearchParam = searchParam != null && !(searchParam = searchParam.trim()).isEmpty();
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(fSelector);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		if (hasSearchParam) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__USERID", "?like", searchParam));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchParam));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchParam));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchParam));
			qs.addExplicitFilter(or);
		}
		if (hasPermission) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "==",
					AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission)));
		}
		qs.addRelation("SMSS_USER", "ENGINEPERMISSION", "inner.join");
		qs.addRelation("ENGINEPERMISSION", "PERMISSION", "inner.join");
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Lists the people given access to a project, for the admin list of its users.
	 * Access given through a team is not in it.
	 *
	 * @param projectId   the project
	 * @param searchParam text to find in the person's id, name, username or email;
	 *                    null or blank for no search
	 * @param permission  the level to keep, by name; null or blank for every level,
	 *                    and a name that is not a level is read as Read-Only
	 * @param limit       the most people to return, or 0 or less for all
	 * @param offset      the people to skip, or 0 or less for none
	 * @return a row for each person, highest level first, with their level, when it
	 *         ends, and who gave it and when
	 */
	public List<Map<String, Object>> getProjectUsers(String projectId, String searchParam, String permission,
			long limit, long offset) {
		return SecurityUserProjectUtils.getProjectUsers(projectId, searchParam, permission, limit, offset);
	}

	/**
	 * Counts the users who hold a level on the project, for paging the admin list
	 * of its users. The search matches user id, name, username or email, and the
	 * permission keeps only users at that level.
	 *
	 * @param projectId   the project
	 * @param searchParam text to find in the person's id, name, username or email;
	 *                    null or blank for no search
	 * @param permission  the level to keep, by name; null or blank for every level,
	 *                    and a name that is not a level is read as Read-Only
	 * @return the number of people that match
	 */
	public long getProjectUsersCount(String projectId, String searchParam, String permission) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasSearchParam = searchParam != null && !(searchParam = searchParam.trim()).isEmpty();
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(fSelector);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		if (hasSearchParam) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__USERID", "?like", searchParam));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchParam));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchParam));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchParam));
			qs.addExplicitFilter(or);
		}
		if (hasPermission) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "==",
					AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission)));
		}
		qs.addRelation("SMSS_USER", "PROJECTPERMISSION", "inner.join");
		qs.addRelation("PROJECTPERMISSION", "PERMISSION", "inner.join");
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Gives a person access to an engine in admin mode, as a permission batch.
	 *
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param engineId    the engine
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param user        the admin
	 * @param endDate     when the access ends, or null
	 * @param usageLimit  the person's model usage limit on a model engine, or null
	 *                    for no limit defined
	 */
	public void addEngineUser(String newUserId, String newUserType, String engineId, String permission, User user,
			String endDate, ModelUsageLimit usageLimit) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.add(PermissionSubject.ofUser(newUserId, newUserType),
						new PermissionGrant(permission, endDate).withUsageLimit(usageLimit))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						"This user already has access to this engine. Please edit the existing permission level.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this engine"));
	}

	/**
	 * Gives many people access to an engine together in admin mode, as an access
	 * batch. Each entry has {@code userid}, {@code permission}, and optionally
	 * {@code type}, {@code endDate} and, on a model, {@code usageLimit}; an entry
	 * without {@code usageLimit} gives no limit.
	 *
	 * @param engineId   the engine
	 * @param permission the people, their levels, end dates and limits
	 * @param user       the admin
	 */
	public void addEngineUserPermissions(String engineId, List<Map<String, Object>> permission, User user) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				PermissionBatchUtils.engineChanges(PermissionChange.Action.ADD, permission),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgumentWithIds(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						"The following users already have access to this database. Please edit the existing permission level: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this engine"));
	}

	/**
	 * Gives many people access to a project together in admin mode, as an access
	 * batch. Each entry has {@code userid}, {@code permission}, and optionally
	 * {@code type} and {@code endDate}.
	 *
	 * @param projectId  the project
	 * @param permission the people, their levels and end dates
	 * @param user       the admin
	 * @param endDate    when the access ends for the people whose entry has no
	 *                   {@code endDate} of its own, or null for never
	 */
	public void addProjectUserPermissions(String projectId, List<Map<String, String>> permission, User user,
			String endDate) {
		List<PermissionChange> changes = new ArrayList<>();
		for (Map<String, String> entry : permission) {
			// a person's own end date comes before the one given for everyone
			changes.add(PermissionChange.add(PermissionSubject.ofUser(entry.get("userid"), entry.get("type")),
					new PermissionGrant(entry.get("permission"),
							ValueUtils.defaultIfBlank(entry.get("endDate"), endDate))));
		}
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId), changes,
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgumentWithIds(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						"The following users already have access to this project. Please edit the existing permission level: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this project"));
	}

	/**
	 * Gives many people access to an insight together in admin mode, as an access
	 * batch. Each entry has {@code userid} and {@code permission}; every row gets
	 * the end date given here.
	 *
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param permission the people and their levels
	 * @param user       the admin
	 * @param endDate    when the access ends, or null
	 */
	public void addInsightUserPermissions(String projectId, String insightId, List<Map<String, String>> permission,
			User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.ADD, permission, endDate),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules(endDate).illegalArgumentWithIds(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						"The following users already have access to this insight. Please edit the existing permission level: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this insight"));
	}

	/**
	 * Gives a person access to a project in admin mode, as a permission batch.
	 *
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param projectId   the project
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param user        the admin
	 * @param endDate     when the access ends, or null
	 */
	public void addProjectUser(String newUserId, String newUserType, String projectId, String permission, User user,
			String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.add(
						PermissionSubject.ofUser(newUserId, newUserType), new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						"This user already has access to this project. Please edit the existing permission level.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this project"));
	}

	/**
	 * Lists the projects one login holds a grant on that has not ended.
	 *
	 * @param userId   the login's id
	 * @param userType the login's type, such as {@code NATIVE}; null reads the
	 *                 grants of every login of the id
	 * @return the project ids
	 */
	public List<String> getProjectsUserHasExplicitAccess(String userId, String userType) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID"));
		qs.addExplicitFilter(getLoginGrantsFilter("PROJECTPERMISSION", userId, userType));
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Gives a person one level on every project in admin mode, as permission
	 * batches. With {@code isAddNew}, they get it on every project they have no
	 * access to; otherwise the projects they have access to change to it.
	 *
	 * @param userId     the person's id
	 * @param userType   the person's login type, such as {@code NATIVE}; null takes
	 *                   the type of the id's sole login
	 * @param permission the level, by name; anything else is Read-Only
	 * @param isAddNew   whether to add the projects they cannot use, rather than
	 *                   change the ones they can
	 * @param user       the admin
	 * @param endDate    when the access ends; or null, which keeps the end date on
	 *                   each project they have access to and gives access that
	 *                   never ends to the others
	 */
	public void grantAllProjects(String userId, String userType, String permission, boolean isAddNew, User user,
			String endDate) {
		List<Pair<String, String>> login = List.of(Pair.with(userId, userType));
		List<PermissionBatch> batches = new ArrayList<>();
		if (isAddNew) {
			// rows with no level or that have ended are no access, so those projects
			// are added
			Set<String> current = new HashSet<>(getProjectIdsUserCanUse(userId, userType));
			// a Digital Twin is left out: its owner names the people who can use it
			current.addAll(
					SecurityProjectUtils.getProjectIdsWithMetaValue(SecurityProjectUtils.DIGITAL_TWIN_METAKEY, "true"));
			for (String projectId : SecurityProjectUtils.getAllProjectIds()) {
				if (!current.contains(projectId)) {
					batches.add(new PermissionBatch(PermissionTargetResource.project(projectId), PermissionChange
							.forPeople(PermissionChange.Action.ADD, login, new PermissionGrant(permission, endDate))));
				}
			}
		} else {
			for (String projectId : getProjectIdsUserCanUse(userId, userType)) {
				batches.add(new PermissionBatch(PermissionTargetResource.project(projectId), PermissionChange
						.forPeople(PermissionChange.Action.CHANGE, login, new PermissionGrant(permission, endDate))));
			}
		}
		if (batches.isEmpty()) {
			return;
		}
		PermissionBatchUtils.saveChangesNoCheckedException(user, batches,
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred granting the user permission for all the projects"));
		Map<String, Object> details = new HashMap<>();
		details.put("isAddNew", isAddNew);
		if (endDate != null) {
			details.put("endDate", endDate);
		}
		UserAuditTrailUtils.recordBulkPermissionChange(user, "GRANT_ALL_PROJECTS", AuditTargetType.PROJECT, null, null,
				null, null, userId, userType, permission, details);
	}

	/**
	 * Lists the engines one login holds a grant on that has not ended.
	 *
	 * @param userId      the login's id
	 * @param userType    the login's type, such as {@code NATIVE}; null reads the
	 *                    grants of every login of the id
	 * @param engineTypes the engine types, or null or empty for every type
	 * @return the engine ids
	 */
	public List<String> getEnginesUserHasExplicitAccess(String userId, String userType, List<String> engineTypes) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
		qs.addExplicitFilter(getLoginGrantsFilter("ENGINEPERMISSION", userId, userType));
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
			qs.addRelation("ENGINEPERMISSION__ENGINEID", "ENGINE__ENGINEID", "inner.join");
		}
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Gives a person one level on every engine of the given types in admin mode, as
	 * permission batches. With {@code isAddNew}, they get it on every such engine
	 * they have no access to; otherwise those they have access to change to it, and
	 * their model limits are cleared.
	 *
	 * @param userId      the person's id
	 * @param userType    the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param isAddNew    whether to add the engines they cannot use, rather than
	 *                    change the ones they can
	 * @param engineTypes the engine types, or null or empty for every type
	 * @param user        the admin
	 * @param endDate     when the access ends; or null, which keeps the end date on
	 *                    each engine they have access to and gives access that
	 *                    never ends to the others
	 */
	public void grantAllEngines(String userId, String userType, String permission, boolean isAddNew,
			List<String> engineTypes, User user, String endDate) {
		List<Pair<String, String>> login = List.of(Pair.with(userId, userType));
		String logETypes = (engineTypes == null || engineTypes.isEmpty()) ? "[ALL]"
				: ("[" + String.join(", ", engineTypes) + "]");
		List<PermissionBatch> batches = new ArrayList<>();
		if (isAddNew) {
			// rows with no level or that have ended are no access, so those engines are
			// added
			Set<String> current = new HashSet<>(getEngineIdsUserCanUse(userId, userType, engineTypes));
			List<String> engineIds = engineTypes == null || engineTypes.isEmpty()
					? SecurityEngineUtils.getAllEngineIds()
					: SecurityEngineUtils.getAllEngineIds(engineTypes);
			for (String engineId : engineIds) {
				if (!current.contains(engineId)) {
					batches.add(new PermissionBatch(PermissionTargetResource.engine(engineId), PermissionChange
							.forPeople(PermissionChange.Action.ADD, login, new PermissionGrant(permission, endDate))));
				}
			}
		} else {
			for (String engineId : getEngineIdsUserCanUse(userId, userType, engineTypes)) {
				batches.add(new PermissionBatch(PermissionTargetResource.engine(engineId), PermissionChange
						.forPeople(PermissionChange.Action.CHANGE, login, new PermissionGrant(permission, endDate))));
			}
		}
		if (batches.isEmpty()) {
			return;
		}
		PermissionBatchUtils.saveChangesNoCheckedException(user, batches,
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred granting the user permission for all the engines of type " + logETypes));
		Map<String, Object> details = new HashMap<>();
		details.put("isAddNew", isAddNew);
		details.put("engineTypes", logETypes);
		if (endDate != null) {
			details.put("endDate", endDate);
		}
		UserAuditTrailUtils.recordBulkPermissionChange(user, "GRANT_ALL_ENGINES", AuditTargetType.ENGINE, null, null,
				null, null, userId, userType, permission, details);
	}

	/**
	 * Gives everyone who has no access to an engine one level on it, in admin mode,
	 * as a permission batch. It is a one time grant, not a rule for people who join
	 * later.
	 *
	 * @param engineId   the engine
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when the access ends, or null
	 */
	public void grantNewUsersEngineAccess(String engineId, String permission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				PermissionChange.forPeople(PermissionChange.Action.ADD,
						distinctLogins(getEngineUsersNoCredentials(engineId, null, -1, -1)),
						new PermissionGrant(permission, endDate)),
				PermissionBatchOptions.adminMode().withSummaryAudit(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred adding user permissions for engine " + engineId + " with permission "
								+ permission));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "GRANT_ENGINE_TO_ALL_USERS", AuditTargetType.ENGINE,
				engineId, null, engineId, null, null, null, permission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Gives everyone who has no access to a project one level on it, in admin mode,
	 * as a permission batch. It is a one time grant, not a rule for people who join
	 * later.
	 *
	 * @param projectId  the project
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when the access ends, or null
	 */
	public void grantNewUsersProjectAccess(String projectId, String permission, User user, String endDate) {
		SecurityProjectUtils.requireNotDigitalTwin(projectId);
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				PermissionChange.forPeople(PermissionChange.Action.ADD,
						distinctLogins(getProjectUsersNoCredentials(projectId, null, -1, -1)),
						new PermissionGrant(permission, endDate)),
				PermissionBatchOptions.adminMode().withSummaryAudit(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred adding user permissions for this project"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "GRANT_PROJECT_TO_ALL_USERS", AuditTargetType.PROJECT,
				projectId, projectId, null, null, null, null, permission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Gives a person one level on every insight of a project in admin mode, as
	 * permission batches: they get it on the insights they have no access to, and
	 * the ones they have access to change to it.
	 *
	 * @param projectId  the project
	 * @param userId     the person's id
	 * @param userType   the person's login type, such as {@code NATIVE}; null takes
	 *                   the type of the id's sole login
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when the access ends; or null, which keeps the end date on
	 *                   each insight they have access to and gives access that
	 *                   never ends to the others
	 */
	public void grantAllProjectInsights(String projectId, String userId, String userType, String permission, User user,
			String endDate) {
		List<Pair<String, String>> login = List.of(Pair.with(userId, userType));
		Set<String> current = new HashSet<>(getInsightIdsUserCanUse(userId, userType, projectId));
		List<PermissionBatch> batches = new ArrayList<>();
		for (String insightId : getAllProjectInsights(projectId)) {
			PermissionChange.Action action = current.contains(insightId) ? PermissionChange.Action.CHANGE
					: PermissionChange.Action.ADD;
			batches.add(new PermissionBatch(PermissionTargetResource.insight(projectId, insightId),
					PermissionChange.forPeople(action, login, new PermissionGrant(permission, endDate))));
		}
		PermissionBatchUtils.saveChangesNoCheckedException(user, batches,
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred granting the user permission for all the project's insights"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "GRANT_ALL_PROJECT_INSIGHTS", AuditTargetType.PROJECT,
				projectId, projectId, null, null, userId, userType, permission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Gives people access to many engines in admin mode, as permission batches: one
	 * batch for each engine, all saved together in one transaction.
	 *
	 * @param permissionsByEngine for each engine, the people to give access, each
	 *                            with {@code userid}, {@code permission}, and
	 *                            optionally {@code type}, {@code endDate} and, on a
	 *                            model, {@code usageLimit}
	 * @param user                the admin
	 */
	public void addUsersToEngines(Map<String, List<Map<String, Object>>> permissionsByEngine, User user) {
		List<PermissionBatch> batches = new ArrayList<>();
		for (Map.Entry<String, List<Map<String, Object>>> engine : permissionsByEngine.entrySet()) {
			batches.add(new PermissionBatch(PermissionTargetResource.engine(engine.getKey()),
					PermissionBatchUtils.engineChanges(PermissionChange.Action.ADD, engine.getValue())));
		}
		PermissionBatchUtils.saveChangesNoCheckedException(user, batches, PermissionBatchOptions.adminMode(),
				new PermissionErrorRules());
	}

	/**
	 * Changes a person's level, end date and usage limit on an engine in admin
	 * mode, as a permission batch.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param engineId         the engine
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param user             the admin
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 * @param usageLimit       the person's model usage limit on a model engine, or
	 *                         null for no limit defined
	 */
	public void editEngineUserPermission(String existingUserId, String existingUserType, String engineId,
			String newPermission, User user, String endDate, ModelUsageLimit usageLimit) {
		saveEngineUserChange(existingUserId, existingUserType, engineId, user,
				new PermissionGrant(newPermission, endDate).withUsageLimit(usageLimit),
				PermissionBatchOptions.adminMode().keepingLevels().keepingEndDates(), endDate);
	}

	/**
	 * Changes a person's level, end date or both on an engine in admin mode, as a
	 * permission batch. Their model usage limit stays as it is.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param engineId         the engine
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param user             the admin
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 */
	public void editEngineUserPermission(String existingUserId, String existingUserType, String engineId,
			String newPermission, User user, String endDate) {
		saveEngineUserChange(existingUserId, existingUserType, engineId, user,
				new PermissionGrant(newPermission, endDate),
				PermissionBatchOptions.adminMode().keepingLevels().keepingModelLimits().keepingEndDates(), endDate);
	}

	/**
	 * Saves a change to one person's access to an engine as a permission batch. The
	 * {@code editEngineUserPermission} methods share it, and differ in what the
	 * grant and the options say to keep.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param engineId         the engine
	 * @param user             the admin
	 * @param grant            the level, end date and model usage limit to give the
	 *                         person
	 * @param options          how the batch is saved, and what the person keeps
	 *                         when the grant leaves it out
	 * @param endDate          the end date as the admin sent it, named in the error
	 *                         when it cannot be read
	 */
	private static void saveEngineUserChange(String existingUserId, String existingUserType, String engineId, User user,
			PermissionGrant grant, PermissionBatchOptions options, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.change(PermissionSubject.ofUser(existingUserId, existingUserType), grant)),
				options,
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for a user who does not currently have access to the engine")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this engine"));
	}

	/**
	 * Changes many people's access to an engine together in admin mode, as a
	 * permission batch. Each entry has {@code userid}, and optionally {@code type},
	 * {@code permission}, {@code endDate} and, on a model, {@code usageLimit}. An
	 * entry without one of the last three keeps what the person has, and has to
	 * give at least one of them. A null or blank {@code endDate}, or a null
	 * {@code usageLimit}, removes the one the person has.
	 *
	 * @param engineId   the engine
	 * @param permission the changes
	 * @param user       the admin
	 */
	public void editEngineUserPermissions(String engineId, List<Map<String, Object>> permission, User user) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				PermissionBatchUtils.engineChanges(PermissionChange.Action.CHANGE, permission),
				PermissionBatchOptions.adminMode().keepingLevels().keepingModelLimits().keepingEndDates(),
				new PermissionErrorRules().illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for the following users who do not currently have access to the engine: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this engine"));
	}

	/**
	 * Changes a person's level, end date or both on a project in admin mode, as a
	 * permission batch.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param user             the admin
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 */
	public void editProjectUserPermission(String existingUserId, String existingUserType, String projectId,
			String newPermission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.change(PermissionSubject.ofUser(existingUserId, existingUserType),
						new PermissionGrant(newPermission, endDate))),
				PermissionBatchOptions.adminMode().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for a user who does not currently have access to the project")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this project"));
	}

	/**
	 * Changes many people's access to a project together in admin mode, as a
	 * permission batch. Each request has {@code userid} and {@code permission}, and
	 * one without a permission keeps the person's level; every row gets the end
	 * date given here.
	 *
	 * @param projectId the project
	 * @param requests  the changes
	 * @param user      the admin
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date each person has
	 * @throws IllegalAccessException declared for callers; a change that is refused
	 *                                throws an {@link IllegalArgumentException}
	 */
	public void editProjectUserPermissions(String projectId, List<Map<String, String>> requests, User user,
			String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.CHANGE, requests, endDate),
				PermissionBatchOptions.adminMode().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for the following users who do not currently have access to the project: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this project"));
	}

	/**
	 * Changes many people's access to an insight together in admin mode, as a
	 * permission batch. Each request has {@code userid} and {@code permission}, and
	 * one without a permission keeps the person's level; every row gets the end
	 * date given here.
	 *
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @param requests  the changes
	 * @param user      the admin
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date each person has
	 * @throws IllegalAccessException declared for callers; a change that is refused
	 *                                throws an {@link IllegalArgumentException}
	 */
	public void editInsightUserPermissions(String projectId, String insightId, List<Map<String, String>> requests,
			User user, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.CHANGE, requests, endDate),
				PermissionBatchOptions.adminMode().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for the following users who do not currently have access to the insight: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this insight"));
	}

	/**
	 * Gives an app or another engine a permission on an engine, or changes the
	 * level, the end date or both of the one it has, in admin mode, as a permission
	 * batch. An app's custom reactors, or the other engine's own code, use the
	 * permission in place of the signed in user's own.
	 *
	 * @param granteeEngineId   the app or engine given the access
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the engine
	 * @param permission        the level, READ_ONLY or EDIT; null or blank keeps
	 *                          the one it has
	 * @param user              the admin
	 * @param endDate           when the access ends, an ISO date and time with a
	 *                          zone; blank for never, and null keeps the end date
	 *                          it has, or gives new access that never ends
	 */
	public void setEngineDelegatedPermission(String granteeEngineId, String granteeEngineType, String engineId,
			String permission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(SecurityEngineUtils.delegatedPermissionChange(granteeEngineId, granteeEngineType, engineId,
						new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.bulkAccessManagement(true), SecurityEngineUtils.granteeErrorRules(endDate));
	}

	/**
	 * Gives an app or another engine a permission on a model with its App Limit or
	 * Engine Limit, or changes both, in admin mode, as a permission batch.
	 *
	 * @param granteeEngineId   the app or engine given the access
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the model
	 * @param permission        the level, READ_ONLY or EDIT; null or blank keeps
	 *                          the one it has
	 * @param user              the admin
	 * @param endDate           when the access ends, an ISO date and time with a
	 *                          zone; blank for never, and null keeps the end date
	 *                          it has, or gives new access that never ends
	 * @param usageLimit        the App Limit or Engine Limit, or null for no limit
	 *                          defined
	 */
	public void setEngineDelegatedPermission(String granteeEngineId, String granteeEngineType, String engineId,
			String permission, User user, String endDate, ModelUsageLimit usageLimit) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(SecurityEngineUtils.delegatedPermissionChange(granteeEngineId, granteeEngineType, engineId,
						new PermissionGrant(permission, endDate).withUsageLimit(usageLimit))),
				PermissionBatchOptions.bulkAccessManagement(true), SecurityEngineUtils.granteeErrorRules(endDate));
	}

	/**
	 * Takes away the permission an engine gives an app or another engine, in admin
	 * mode, as a permission batch.
	 *
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the engine
	 * @param user              the admin
	 */
	public void removeEngineDelegatedPermission(String granteeEngineId, String granteeEngineType, String engineId,
			User user) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.remove(PermissionSubject.ofGrantee(granteeEngineId, granteeEngineType))),
				PermissionBatchOptions.bulkAccessManagement(true), SecurityEngineUtils.granteeRemovalErrorRules());
	}

	/**
	 * Reads the apps and engines an engine gives a permission to, in admin mode:
	 * each with its subject, the grantee's id, catalog type and name (its display
	 * name when it has one), and its access, the level, the end date and on a model
	 * the App Limit or Engine Limit.
	 *
	 * @param engineId the engine
	 * @return one entry for each app and engine, ordered by catalog type and id
	 * @throws IllegalArgumentException when the engine does not exist
	 */
	public List<Map<String, Object>> getEngineDelegatedPermissions(String engineId) {
		if (engineId == null || engineId.isBlank()) {
			throw new IllegalArgumentException("The engine id must not be null or blank");
		}
		String id = engineId.trim();
		if (!SecurityEngineUtils.engineExists(id)) {
			throw new IllegalArgumentException("Engine " + id + " does not exist");
		}
		return PermissionBatchUtils.readEngineGrantees(id);
	}

	/**
	 * Gives an app or an agent a permission on any project, or changes the level,
	 * the end date or both of the one it has, in admin mode, as a permission batch.
	 * An app's custom reactors or an agent's runs use the permission in place of
	 * the signed in user's own. A project gives access to apps and agents only,
	 * never to an engine.
	 *
	 * @param granteeEngineId   the app or agent given the access
	 * @param granteeEngineType its catalog type, {@code PROJECT}
	 * @param projectId         the project
	 * @param permission        the level, READ_ONLY or EDIT; null or blank keeps
	 *                          the one it has
	 * @param user              the admin
	 * @param endDate           when the access ends, an ISO date and time with a
	 *                          zone; blank for never, and null keeps the end date
	 *                          it has, or gives new access that never ends
	 */
	public void setProjectDelegatedPermission(String granteeEngineId, String granteeEngineType, String projectId,
			String permission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				List.of(SecurityProjectUtils.projectDelegatedPermissionChange(granteeEngineId, granteeEngineType,
						projectId, new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.bulkAccessManagement(true),
				SecurityProjectUtils.projectGranteeErrorRules(endDate));
	}

	/**
	 * Takes away the permission a project gives an app, an agent or an engine, in
	 * admin mode, as a permission batch.
	 *
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app or an
	 *                          agent
	 * @param projectId         the project
	 * @param user              the admin
	 */
	public void removeProjectDelegatedPermission(String granteeEngineId, String granteeEngineType, String projectId,
			User user) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.remove(PermissionSubject.ofGrantee(granteeEngineId, granteeEngineType))),
				PermissionBatchOptions.bulkAccessManagement(true),
				SecurityProjectUtils.projectGranteeRemovalErrorRules());
	}

	/**
	 * Reads the apps, agents and engines a project gives a permission to, in admin
	 * mode: each with its subject and its access, the level and the end date.
	 *
	 * @param projectId the project
	 * @return one entry for each app and engine, ordered by catalog type and id
	 * @throws IllegalArgumentException when the project does not exist
	 */
	public List<Map<String, Object>> getProjectDelegatedPermissions(String projectId) {
		if (projectId == null || projectId.isBlank()) {
			throw new IllegalArgumentException("The project id must not be null or blank");
		}
		String id = projectId.trim();
		if (!SecurityProjectUtils.projectExists(id)) {
			throw new IllegalArgumentException("Project " + id + " does not exist");
		}
		return PermissionBatchUtils.readProjectGrantees(id);
	}

	/**
	 * Takes a person's access to an engine away in admin mode, as a permission
	 * batch.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param engineId         the engine
	 */
	public void removeEngineUser(String existingUserId, String existingUserType, String engineId) {
		PermissionBatchUtils.saveChangesNoCheckedException(null, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.remove(PermissionSubject.ofUser(existingUserId, existingUserType))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for a user who does not currently have access to the engine")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the users access to this engine"));
	}

	/**
	 * Takes many people's access to an engine away together in admin mode, as an
	 * permission batch.
	 *
	 * @param existingLogins the people, each by user id and login type; a null type
	 *                       takes the type of the id's sole login
	 * @param engineId       the engine
	 */
	public void removeEngineUsers(List<Pair<String, String>> existingLogins, String engineId) {
		PermissionBatchUtils.saveChangesNoCheckedException(null, PermissionTargetResource.engine(engineId),
				PermissionChange.forPeople(PermissionChange.Action.REMOVE, existingLogins, null),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for the following users who do not currently have access to the engine: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing user permissions from this engine"));
	}

	/**
	 * Takes many people's access to a project away together in admin mode, as an
	 * permission batch.
	 *
	 * @param existingLogins the people, each by user id and login type; a null type
	 *                       takes the type of the id's sole login
	 * @param projectId      the project
	 */
	public void removeProjectUsers(List<Pair<String, String>> existingLogins, String projectId) {
		PermissionBatchUtils.saveChangesNoCheckedException(null, PermissionTargetResource.project(projectId),
				PermissionChange.forPeople(PermissionChange.Action.REMOVE, existingLogins, null),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for the following users who do not currently have access to the project: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing user permissions from this project"));
	}

	/**
	 * Takes many people's access to an insight away together in admin mode, as an
	 * permission batch.
	 *
	 * @param existingLogins the people, each by user id and login type; a null type
	 *                       takes the type of the id's sole login
	 * @param projectId      the project the insight belongs to
	 * @param insightId      the insight
	 */
	public void removeInsightUsers(List<Pair<String, String>> existingLogins, String projectId, String insightId) {
		PermissionBatchUtils.saveChangesNoCheckedException(null, PermissionTargetResource.insight(projectId, insightId),
				PermissionChange.forPeople(PermissionChange.Action.REMOVE, existingLogins, null),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for the following users who do not currently have access to the insight: ")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing user permissions for this insight"));
	}

	/**
	 * Takes a person's access to a project away in admin mode, as a permission
	 * batch. Their permissions on its insights stay.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project
	 */
	public void removeProjectUser(String existingUserId, String existingUserType, String projectId) {
		PermissionBatchUtils.saveChangesNoCheckedException(null, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.remove(PermissionSubject.ofUser(existingUserId, existingUserType))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for a user who does not currently have access to the project")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing user permissions for this project"));
	}

	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////////////

	/*
	 * METHODS FOR INSIGHT AUTHORIZATION THAT ARE AT THE ADMIN LEVEL
	 */

	/**
	 * Lists every insight of the project for an admin, sorted by name, with its
	 * global flag, execution count, created and last modified dates, and cacheable
	 * flag.
	 *
	 * @param projectId the project
	 * @return a row for each insight of the project; empty when it has none
	 */
	public List<Map<String, Object>> getProjectInsights(String projectId) {

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "project_insight_id"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT", "exec_count"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON", "last_modified_on"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addOrderBy(new QueryColumnOrderBySelector("INSIGHT__INSIGHTNAME"));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Deletes insights from the project's insights database, then removes their
	 * insight rows, user permissions and user preferences from the security
	 * database.
	 *
	 * @param projectId  the project
	 * @param insightIds the insights to delete
	 * @throws Exception when either database cannot delete them
	 */
	public void deleteProjectInsights(String projectId, List<String> insightIds) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		IProject project = Utility.getProject(projectId);
		InsightAdministrator admin = new InsightAdministrator(project.getInsightDatabase());

		// delete from insights database
		admin.dropInsight(insightIds);

		// delete from the security database
		// The three deletes run in one transaction, with the ids bound as parameters
		// so their text never becomes part of the SQL
		QueryExecutionUtility.write(securityDb, connection -> {
			for (String table : new String[] { "INSIGHT", "USERINSIGHTPERMISSION", "USERINSIGHTPREFERENCE" }) {
				QueryExecutionUtility.executeBatch(connection,
						"DELETE FROM " + table + " WHERE INSIGHTID = ? AND PROJECTID = ?", insightIds,
						(statement, insightId) -> {
							statement.setString(1, insightId);
							statement.setString(2, projectId);
						});
			}
			return null;
		});
		for (String insightId : insightIds) {
			UserAuditTrailUtils.recordEvent(adminAudit(null, AuditEventType.INSIGHT_DELETE)
					.target(AuditTargetType.INSIGHT, insightId, null).context(projectId, null, insightId, null));
		}
	}

	/**
	 * Lists the people given access to an insight, for the admin list of its users.
	 * Access given through a team is not in it.
	 *
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param searchTerm text to find in the person's id, name, username or email;
	 *                   null or blank for no search
	 * @param permission the level to keep, by name; null or blank for every level,
	 *                   and a name that is not a level is read as Read-Only
	 * @param limit      the most people to return, or 0 or less for all
	 * @param offset     the people to skip, or 0 or less for none
	 * @return a row for each person, highest level first, with their id, login
	 *         type, name, email and level
	 */
	public List<Map<String, Object>> getInsightUsers(String projectId, String insightId, String searchTerm,
			String permission, long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "permission"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		SecurityUserInsightUtils.addInsightUserSearch(qs, searchTerm);
		if (hasPermission) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "==",
					AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission)));
		}
		qs.addRelation("SMSS_USER", "USERINSIGHTPERMISSION", "inner.join");
		qs.addRelation("USERINSIGHTPERMISSION", "PERMISSION", "inner.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("PERMISSION__ID"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Counts the users who hold a level on the insight, for paging the admin list
	 * of its users. The search and the permission level keep the same people as
	 * they do in {@link #getInsightUsers}.
	 *
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param searchTerm text to find in the person's id, name, username or email;
	 *                   null or blank for no search
	 * @param permission the level to keep, by name; null or blank for every level,
	 *                   and a name that is not a level is read as Read-Only
	 * @return the number of people that match
	 */
	public long getInsightUsersCount(String projectId, String insightId, String searchTerm, String permission) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(fSelector);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		// the list's own search, so the count is of the people the list shows
		SecurityUserInsightUtils.addInsightUserSearch(qs, searchTerm);
		if (hasPermission) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "==",
					AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission)));
		}
		qs.addRelation("SMSS_USER", "USERINSIGHTPERMISSION", "inner.join");
		qs.addRelation("USERINSIGHTPERMISSION", "PERMISSION", "inner.join");
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Gives a person access to an insight in admin mode, as a permission batch.
	 *
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param projectId   the project the insight belongs to
	 * @param insightId   the insight
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param user        the admin
	 * @param endDate     when the access ends, or null
	 */
	public void addInsightUser(String newUserId, String newUserType, String projectId, String insightId,
			String permission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				List.of(PermissionChange.add(
						PermissionSubject.ofUser(newUserId, newUserType), new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						"This user already has access to this insight. Please edit the existing permission level.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding user permissions for this insight"));
	}

	/**
	 * Gives everyone one level on an insight in admin mode, as permission batches:
	 * people with no access get it, and people with access change to it. It does
	 * nothing without a project or a level.
	 *
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when everyone's access ends; or null, which keeps the end
	 *                   date of each person with access and gives the others access
	 *                   that never ends
	 */
	public void addAllInsightUsers(String projectId, String insightId, String permission, User user, String endDate) {
		if (projectId == null || permission == null) {
			return;
		}
		List<PermissionChange> changes = PermissionChange.forPeople(PermissionChange.Action.ADD,
				distinctLogins(getInsightUsersNoCredentials(projectId, insightId, null, -1, -1)),
				new PermissionGrant(permission, endDate));
		changes.addAll(PermissionChange.forPeople(PermissionChange.Action.CHANGE,
				getInsightLoginsWithAccess(projectId, insightId), new PermissionGrant(permission, endDate)));
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				changes, PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred adding all users for this insight"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "ADD_ALL_INSIGHT_USERS", AuditTargetType.INSIGHT,
				insightId, projectId, null, insightId, null, null, permission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Changes a person's level, end date or both on an insight in admin mode, as a
	 * permission batch.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project the insight belongs to
	 * @param insightId        the insight
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param user             the admin
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 */
	public void editInsightUserPermission(String existingUserId, String existingUserType, String projectId,
			String insightId, String newPermission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				List.of(PermissionChange.change(PermissionSubject.ofUser(existingUserId, existingUserType),
						new PermissionGrant(newPermission, endDate))),
				PermissionBatchOptions.adminMode().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for a user who does not currently have access to the insight")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this insight"));
	}

	/**
	 * Takes a person's access to an insight away in admin mode, as a permission
	 * batch.
	 *
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project the insight belongs to
	 * @param insightId        the insight
	 */
	public void removeInsightUser(String existingUserId, String existingUserType, String projectId, String insightId) {
		PermissionBatchUtils.saveChangesNoCheckedException(null, PermissionTargetResource.insight(projectId, insightId),
				List.of(PermissionChange.remove(PermissionSubject.ofUser(existingUserId, existingUserType))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules().illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
						"Attempting to modify user permission for a user who does not currently have access to the insight")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred deleting user permissions for this insight"));
	}

	/**
	 * Sets whether the insight is global. Any user can view a global insight.
	 *
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @param isPublic  whether the insight is global
	 */
	public void setInsightGlobalWithinProject(String projectId, String insightId, boolean isPublic) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// update user permissions in bulk
		String updateQ = "UPDATE INSIGHT SET GLOBAL=? WHERE PROJECTID=? AND INSIGHTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, updateQ, ps -> {
				int parameterIndex = 1;
				// SET
				ps.setBoolean(parameterIndex++, isPublic);
				// WHERE
				ps.setString(parameterIndex++, projectId);
				ps.setString(parameterIndex++, insightId);
			});
			// The platform reads a project for anyone who can open one of its insights,
			// so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update insight global within project", e);
			throw new IllegalArgumentException("An error occurred setting this insight global");
		}
		UserAuditTrailUtils.recordEvent(adminAudit(null, AuditEventType.INSIGHT_UPDATE)
				.target(AuditTargetType.INSIGHT, insightId, null).context(projectId, null, insightId, null)
				.details(Map.of("field", "global", "global", isPublic)));
	}

	/**
	 * Returns List of users that have no access credentials to a given engine
	 *
	 * @param engineId   the engine
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank for no search
	 * @param limit      the most users to return, or 0 or less for all
	 * @param offset     the users to skip, or 0 or less for none
	 * @return a row for each login with no level on the engine, or whose access has
	 *         ended, with its id, login type, username, name and email
	 */
	public List<Map<String, Object>> getEngineUsersNoCredentials(String engineId, String searchTerm, long limit,
			long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME", "username"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		// Leaves out each login with a level on the engine; a row with no level or that
		// has ended is no access, so its login stays in the list
		qs.addExplicitFilter(getLoginsWithoutGrantFilter(securityDb, "ENGINEPERMISSION", () -> {
			SelectQueryStruct grants = new SelectQueryStruct();
			grants.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
			grants.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "!=", null,
					PixelDataType.NULL_VALUE));
			return grants;
		}));
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Returns List of users that have no access credentials to a given project
	 *
	 * @param projectId  the project
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank for no search
	 * @param limit      the most users to return, or 0 or less for all
	 * @param offset     the users to skip, or 0 or less for none
	 * @return a row for each login with no level on the project, or whose access
	 *         has ended, with its id, login type, username, name and email
	 */
	public List<Map<String, Object>> getProjectUsersNoCredentials(String projectId, String searchTerm, long limit,
			long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME", "username"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		// Leaves out each login with a level on the project; a row with no level or
		// that has ended is no access, so its login stays in the list
		qs.addExplicitFilter(getLoginsWithoutGrantFilter(securityDb, "PROJECTPERMISSION", () -> {
			SelectQueryStruct grants = new SelectQueryStruct();
			grants.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
			grants.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "!=", null,
					PixelDataType.NULL_VALUE));
			return grants;
		}));
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Returns List of users that have no access credentials to a given insight
	 *
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank for no search
	 * @param limit      the most users to return, or 0 or less for all
	 * @param offset     the users to skip, or 0 or less for none
	 * @return a row for each login with no level on the insight, or whose access
	 *         has ended, with its id, login type, username, name and email, sorted
	 *         by id
	 */
	public List<Map<String, Object>> getInsightUsersNoCredentials(String projectId, String insightId, String searchTerm,
			long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME", "username"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		// Leaves out each login with a level on the insight; a row with no level or
		// that has ended is no access, so its login stays in the list
		qs.addExplicitFilter(getLoginsWithoutGrantFilter(securityDb, "USERINSIGHTPERMISSION", () -> {
			SelectQueryStruct grants = new SelectQueryStruct();
			grants.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
			grants.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
			grants.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "!=",
					null, PixelDataType.NULL_VALUE));
			return grants;
		}));
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		// A fixed order, so each login is on one page only
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__TYPE"));
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Changes everyone with access to an engine to one level in admin mode, as
	 * permission batches, keeping their model limits. Rows with no level are no
	 * access, and neither are grants that have ended, so they stay as they are.
	 *
	 * @param engineId      the engine
	 * @param newPermission the level, by name; anything else is Read-Only
	 * @param user          the admin
	 * @param endDate       when everyone's access ends, or null to keep the end
	 *                      date each person has
	 */
	public void updateEngineUserPermissions(String engineId, String newPermission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				PermissionChange.forPeople(PermissionChange.Action.CHANGE, getEngineLoginsWithAccess(engineId),
						new PermissionGrant(newPermission, endDate)),
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingModelLimits().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred editing user permissions for this engine"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "UPDATE_ALL_ENGINE_USERS", AuditTargetType.ENGINE,
				engineId, null, engineId, null, null, null, newPermission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Changes everyone with access to a project to one level in admin mode, as
	 * permission batches. Rows with no level are no access, and neither are grants
	 * that have ended, so they stay as they are.
	 *
	 * @param projectId     the project
	 * @param newPermission the level, by name; anything else is Read-Only
	 * @param user          the admin
	 * @param endDate       when everyone's access ends, or null to keep the end
	 *                      date each person has
	 */
	public void updateProjectUserPermissions(String projectId, String newPermission, User user, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				PermissionChange.forPeople(PermissionChange.Action.CHANGE, getProjectLoginsWithAccess(projectId),
						new PermissionGrant(newPermission, endDate)),
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred editing user permissions for this project"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "UPDATE_ALL_PROJECT_USERS", AuditTargetType.PROJECT,
				projectId, projectId, null, null, null, null, newPermission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Gives everyone one level on an engine in admin mode, as permission batches:
	 * people with no access get it, and people with access change to it and keep
	 * their model limits. It does nothing without an engine or a level.
	 *
	 * @param engineId   the engine
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when everyone's access ends; or null, which keeps the end
	 *                   date of each person with access and gives the others access
	 *                   that never ends
	 */
	public void addAllEngineUsers(String engineId, String permission, User user, String endDate) {
		if (engineId == null || permission == null) {
			return;
		}
		List<PermissionChange> changes = PermissionChange.forPeople(PermissionChange.Action.ADD,
				distinctLogins(getEngineUsersNoCredentials(engineId, null, -1, -1)),
				new PermissionGrant(permission, endDate));
		changes.addAll(PermissionChange.forPeople(PermissionChange.Action.CHANGE, getEngineLoginsWithAccess(engineId),
				new PermissionGrant(permission, endDate)));
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId), changes,
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingModelLimits().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred adding all users to this engine"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "ADD_ALL_ENGINE_USERS", AuditTargetType.ENGINE, engineId,
				null, engineId, null, null, null, permission, endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Gives everyone one level on a project in admin mode, as permission batches:
	 * people with no access get it, and people with access change to it. It does
	 * nothing without a project or a level.
	 *
	 * @param projectId  the project
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when everyone's access ends; or null, which keeps the end
	 *                   date of each person with access and gives the others access
	 *                   that never ends
	 */
	public void addAllProjectUsers(String projectId, String permission, User user, String endDate) {
		if (projectId == null || permission == null) {
			return;
		}
		SecurityProjectUtils.requireNotDigitalTwin(projectId);
		List<PermissionChange> changes = PermissionChange.forPeople(PermissionChange.Action.ADD,
				distinctLogins(getProjectUsersNoCredentials(projectId, null, -1, -1)),
				new PermissionGrant(permission, endDate));
		changes.addAll(PermissionChange.forPeople(PermissionChange.Action.CHANGE, getProjectLoginsWithAccess(projectId),
				new PermissionGrant(permission, endDate)));
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId), changes,
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred adding user permissions for this project"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "ADD_ALL_PROJECT_USERS", AuditTargetType.PROJECT,
				projectId, projectId, null, null, null, null, permission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Changes everyone with access to an insight to one level in admin mode, as
	 * permission batches. Rows with no level are no access, and neither are grants
	 * that have ended, so they stay as they are.
	 *
	 * @param projectId     the project the insight belongs to
	 * @param insightId     the insight
	 * @param newPermission the level, by name; anything else is Read-Only
	 * @param user          the admin
	 * @param endDate       when everyone's access ends, or null to keep the end
	 *                      date each person has
	 */
	public void updateInsightUserPermissions(String projectId, String insightId, String newPermission, User user,
			String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionChange.forPeople(PermissionChange.Action.CHANGE,
						getInsightLoginsWithAccess(projectId, insightId), new PermissionGrant(newPermission, endDate)),
				PermissionBatchOptions.adminMode().withSummaryAudit().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred updating the permissions for this insight"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "UPDATE_ALL_INSIGHT_USERS", AuditTargetType.INSIGHT,
				insightId, projectId, null, insightId, null, null, newPermission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Lists the ids of every insight in the project, so a person can be given a
	 * level on all of them.
	 *
	 * @param projectId the project
	 * @return the ids of its insights; empty when it has none
	 */
	private List<String> getAllProjectInsights(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Gives everyone who has no access to an insight one level on it, in admin
	 * mode, as a permission batch. It is a one time grant, not a rule for people
	 * who join later.
	 *
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param permission the level, by name; anything else is Read-Only
	 * @param user       the admin
	 * @param endDate    when the access ends, or null
	 */
	public void grantNewUsersInsightAccess(String projectId, String insightId, String permission, User user,
			String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionChange.forPeople(PermissionChange.Action.ADD,
						distinctLogins(getInsightUsersNoCredentials(projectId, insightId, null, -1, -1)),
						new PermissionGrant(permission, endDate)),
				PermissionBatchOptions.adminMode().withSummaryAudit(),
				new PermissionErrorRules(endDate).illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred granting everyone permission for this insight"));
		UserAuditTrailUtils.recordBulkPermissionChange(user, "GRANT_INSIGHT_TO_ALL_USERS", AuditTargetType.INSIGHT,
				insightId, projectId, null, insightId, null, null, permission,
				endDate == null ? null : Map.of("endDate", endDate));
	}

	/**
	 * Locks every account that last signed in at least the given number of days
	 * ago. An account with no sign in recorded is left as it is.
	 *
	 * @param numDaysSinceLastLogin the days without a sign in after which an
	 *                              account is locked
	 * @return the number of accounts past the limit, counting those that were
	 *         locked already
	 */
	public int lockAccounts(int numDaysSinceLastLogin) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		int numUpdated = 0;

		ZonedDateTime dateToFilter = ZonedDateTime.now(ZoneId.of("UTC"));
		dateToFilter = dateToFilter.minusDays(numDaysSinceLastLogin);

		// Lock every account whose last login is on or before the cutoff; an account
		// with no last login does not match
		String query = "UPDATE SMSS_USER SET LOCKED=? WHERE LASTLOGIN<=?";
		try {
			ZonedDateTime boundDateToFilter = dateToFilter;
			String boundQuery = query;
			numUpdated = QueryExecutionUtility.write(securityDb, connection -> {
				return QueryExecutionUtility.executeUpdate(connection, boundQuery, ps -> {
					int parameterIndex = 1;
					ps.setBoolean(parameterIndex++, true);
					ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(boundDateToFilter));
				});
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to lock user accounts that exceed the inactivity threshold", e);
			throw new IllegalArgumentException("An error occurred locking the inactive user accounts");
		}

		classLogger.info("Number of accounts locked = {}", numUpdated);
		auditAccountLock("LOCK_INACTIVE_ACCOUNTS", numDaysSinceLastLogin, numUpdated);
		return numUpdated;
	}

	/**
	 * Lists the unlocked accounts to warn by email that they are about to be locked
	 * for not signing in. How many days lock an account, and how many days before
	 * that the warning starts, come from the password requirements. An account that
	 * has never signed in is never locked for it, so it is not listed.
	 *
	 * @return a row for each account with its email and the days since it last
	 *         signed in; empty when accounts are never locked, or when the warning
	 *         would start before day 0
	 */
	public List<Object[]> getUserEmailsGettingLocked() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// if we never lock - nothing to worry about
		int daysToLock = -1;
		int daysToLockEmail = 14;
		try {
			PasswordRequirements passReqInstance = PasswordRequirements.getInstance();
			daysToLock = passReqInstance.getDaysToLock();
			daysToLockEmail = passReqInstance.getDaysToLockEmail();
		} catch (Exception e) {
			classLogger.error("Failed to read after how many days inactive accounts are warned and locked", e);
		}
		if (daysToLock < 0) {
			return new ArrayList<>();
		}
		// The warning starts daysToLockEmail days before the account would lock
		int daysSinceLastLoginToSendEmail = (daysToLock - daysToLockEmail);
		if (daysSinceLastLoginToSendEmail < 0) {
			classLogger.warn(
					"Days to Lock is less than the Days To Lock Email Warning. Would result in constant emails. Returning empty set until configured properly");
			return new ArrayList<>();
		}

		LocalDateTime now = LocalDateTime.now();

		List<Object[]> emailsToSend = new ArrayList<>();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__LASTLOGIN"));
		// Keep the accounts not locked yet: LOCKED is null or false
		List<Boolean> values = new ArrayList<>();
		values.add(null);
		values.add(false);
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__LOCKED", "==", values, PixelDataType.BOOLEAN));

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object[] row = wrapper.next().getValues();
				String email = (String) row[0];
				if (email != null) {
					SemossDate lastLogin = null;
					if (row[1] != null) {
						Object potentialDateValue = row[1];
						if (potentialDateValue instanceof SemossDate) {
							lastLogin = (SemossDate) potentialDateValue;
						} else if (potentialDateValue instanceof String) {
							lastLogin = SemossDate.genTimeStampDateObj(potentialDateValue + "");
						}
					}
					// lockAccounts locks by the last login, so an account without one is
					// never locked and has nothing to be warned about
					if (lastLogin == null) {
						continue;
					}

					long daysSinceLastLogin = Duration.between(lastLogin.getLocalDateTime(), now).toDays();
					if (daysSinceLastLogin >= daysSinceLastLoginToSendEmail) {
						emailsToSend.add(new Object[] { email, daysSinceLastLogin });
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to retrieve user emails for lock warning notifications", e);
		}

		/*
		 * Sadly, the below does work with sqlite since it is a dumb db and doesn't
		 * store dates properly as one would expect
		 */

//		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
//		String dateDiff = queryUtil.getDateDiffFunctionSyntax("day", "SMSS_USER.LASTLOGIN", queryUtil.getCurrentSqlTimestampUTC());
//
//		String query = "SELECT DISTINCT SMSS_USER.EMAIL, (" + dateDiff + ") as DAYS_SINCE_LASTLOGIN FROM SMSS_USER WHERE "
//				+ "(LOCKED IS NULL OR LOCKED='false') AND (" + dateDiff + ") > " + (daysToLock - daysToLockEmail); 
//		
//		IRawSelectWrapper wrapper = null;
//		try {
//			wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, query);
//			while(wrapper.hasNext()) {
//				Object[] row = wrapper.next().getValues();
//				if(row[0] != null) {
//					emailsToSend.add(row);
//				}
//			}
//		} catch (Exception e) {
//			logger.error("Failed to retrieve user emails for lock warning notifications", e);
//		} finally {
//			if(wrapper != null) {
//				wrapper.cleanUp();
//			}
//		}

		return emailsToSend;
	}

	/**
	 * Makes the locks match a number of days without a sign in: every account that
	 * last signed in at least that long ago is locked, and every account that
	 * signed in after that is unlocked. An account with no sign in recorded is left
	 * as it is.
	 *
	 * @param numDaysSinceLastLogin the days without a sign in after which an
	 *                              account is locked
	 * @return the number of accounts set to unlocked, which is the count of the
	 *         second of the two updates
	 */
	public int setLockAccountsAndRecalculate(int numDaysSinceLastLogin) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		int numUpdated = 0;

		ZonedDateTime dateToFilter = ZonedDateTime.now(ZoneId.of("UTC"));
		dateToFilter = dateToFilter.minusDays(numDaysSinceLastLogin);
		java.sql.Timestamp sqlTimestamp = Utility.getSqlTimestampUTC(dateToFilter);

		// Lock every account whose last login is on or before the cutoff, then unlock
		// every account that signed in after it; each update commits on its own
		String[] queries = new String[] { "UPDATE SMSS_USER SET LOCKED=? WHERE LASTLOGIN<=?",
				"UPDATE SMSS_USER SET LOCKED=? WHERE LASTLOGIN>?" };
		boolean[] queryUpdateBool = new boolean[] { true, false };

		for (int i = 0; i < queries.length; i++) {
			String query = queries[i];
			boolean updateBool = queryUpdateBool[i];
			try {
				String boundQuery = query;
				numUpdated = QueryExecutionUtility.write(securityDb, connection -> {
					return QueryExecutionUtility.executeUpdate(connection, boundQuery, ps -> {
						int parameterIndex = 1;
						ps.setBoolean(parameterIndex++, updateBool);
						ps.setTimestamp(parameterIndex++, sqlTimestamp);
					});
				});
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to apply account lock settings and recalculate lock status", e);
				throw new IllegalArgumentException("An error occurred recalculating which user accounts are locked");
			}
		}

		classLogger.info("Number of accounts set to unlocked = {}", numUpdated);
		auditAccountLock("RECALCULATE_ACCOUNT_LOCKS", numDaysSinceLastLogin, numUpdated);
		return numUpdated;
	}

	/**
	 * Return the number of admins
	 *
	 * @return the number of logins that are admins, or 0 when the count fails,
	 *         which is logged
	 */
	public int getNumAdmins() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction(QueryFunctionHelper.COUNT);
		fun.addInnerSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(fun);
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__ADMIN", "==", true, PixelDataType.BOOLEAN));
		int numAdmins = 0;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				numAdmins = ((Number) wrapper.next().getValues()[0]).intValue();
			}
		} catch (Exception e) {
			classLogger.error("Failed to retrieve the number of admin users", e);
		}

		return numAdmins;
	}

	/**
	 * The id and login type of an admin user, or null when there is none. Used to
	 * keep the last admin from losing admin level.
	 *
	 * @return the id and login type of the first admin read, in that order, or null
	 *         when there is none or the read fails
	 */
	public Object[] getAdminUserIdAndType() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__ADMIN", "==", true, PixelDataType.BOOLEAN));
		Object[] adminIdAndType = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				adminIdAndType = wrapper.next().getValues();
			}
		} catch (Exception e) {
			classLogger.error("Failed to retrieve admin user identifiers and types", e);
		}

		return adminIdAndType;
	}

	/**
	 * Approves access requests in admin mode, as a permission batch: each person
	 * gets the level they asked for, and the requests are marked approved in the
	 * same save.
	 *
	 * @param userId   the approving admin's user id, who the rows say gave the
	 *                 access
	 * @param userType the approving admin's login type
	 * @param engineId the engine
	 * @param requests the requests, each with {@code requestid}, {@code userid} and
	 *                 {@code permission}
	 * @param endDate  when the access ends, blank for never, or null to keep the
	 *                 end date of the people who have access and give the others
	 *                 access that never ends
	 */
	public void approveEngineUserAccessRequests(String userId, String userType, String engineId,
			List<Map<String, Object>> requests, String endDate) {
		PermissionTargetResource target = PermissionTargetResource.engine(engineId);
		PermissionBatchUtils.saveChangesNoCheckedException(null, target,
				PermissionBatchUtils.approvalChanges(target, requests, endDate),
				PermissionBatchOptions.adminMode().grantedBy(userId, userType).approving(target, requests),
				PermissionErrorRules.forApprovals(endDate));
	}

	/**
	 * Denies access requests to an engine in admin mode: each is marked denied, by
	 * the admin named.
	 *
	 * @param userId     the denying admin's user id, who the rows say denied them
	 * @param userType   the denying admin's login type
	 * @param engineId   the engine
	 * @param requestIds the ids of the requests to deny
	 */
	public void denyEngineUserAccessRequests(String userId, String userType, String engineId, List<String> requestIds) {
		PermissionBatchUtils.denyRequestsNoCheckedException(null, PermissionTargetResource.engine(engineId), requestIds,
				PermissionBatchOptions.adminMode().grantedBy(userId, userType),
				new PermissionErrorRules().illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred while updating user access request"));
	}

	/**
	 * Approves access requests in admin mode, as a permission batch: each person
	 * gets the level they asked for, and the requests are marked approved in the
	 * same save.
	 *
	 * @param userId    the approving admin's user id, who the rows say gave the
	 *                  access
	 * @param userType  the approving admin's login type
	 * @param projectId the project
	 * @param requests  the requests, each with {@code requestid}, {@code userid}
	 *                  and {@code permission}
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date of the people who have access and give the others
	 *                  access that never ends
	 */
	public void approveProjectUserAccessRequests(String userId, String userType, String projectId,
			List<Map<String, Object>> requests, String endDate) {
		PermissionTargetResource target = PermissionTargetResource.project(projectId);
		PermissionBatchUtils.saveChangesNoCheckedException(null, target,
				PermissionBatchUtils.approvalChanges(target, requests, endDate),
				PermissionBatchOptions.adminMode().grantedBy(userId, userType).approving(target, requests),
				PermissionErrorRules.forApprovals(endDate));
	}

	/**
	 * Denies access requests to a project in admin mode: each is marked denied, by
	 * the admin named.
	 *
	 * @param userId        the denying admin's user id, who the rows say denied
	 *                      them
	 * @param userType      the denying admin's login type
	 * @param projectId     the project
	 * @param RequestIdList the ids of the requests to deny
	 */
	public void denyProjectUserAccessRequests(String userId, String userType, String projectId,
			List<String> RequestIdList) {
		PermissionBatchUtils.denyRequestsNoCheckedException(null, PermissionTargetResource.project(projectId),
				RequestIdList, PermissionBatchOptions.adminMode().grantedBy(userId, userType),
				new PermissionErrorRules().illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred while updating user access request"));
	}

	/**
	 * Approves access requests in admin mode, as a permission batch: each person
	 * gets the level they asked for, and the requests are marked approved in the
	 * same save.
	 *
	 * @param userId    the approving admin's user id, who the rows say gave the
	 *                  access
	 * @param userType  the approving admin's login type
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @param requests  the requests, each with {@code requestid}, {@code userid}
	 *                  and {@code permission}
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date of the people who have access and give the others
	 *                  access that never ends
	 */
	public void approveInsightUserAccessRequests(String userId, String userType, String projectId, String insightId,
			List<Map<String, Object>> requests, String endDate) {
		PermissionTargetResource target = PermissionTargetResource.insight(projectId, insightId);
		PermissionBatchUtils.saveChangesNoCheckedException(null, target,
				PermissionBatchUtils.approvalChanges(target, requests, endDate),
				PermissionBatchOptions.adminMode().grantedBy(userId, userType).approving(target, requests),
				PermissionErrorRules.forApprovals(endDate));
	}

	/**
	 * Denies access requests to an insight in admin mode: each is marked denied, by
	 * the admin named.
	 *
	 * @param userId        the denying admin's user id, who the rows say denied
	 *                      them
	 * @param userType      the denying admin's login type
	 * @param projectId     the project the insight belongs to
	 * @param insightId     the insight
	 * @param RequestIdList the ids of the requests to deny
	 */
	public void denyInsightUserAccessRequests(String userId, String userType, String projectId, String insightId,
			List<String> RequestIdList) {
		PermissionBatchUtils.denyRequestsNoCheckedException(null,
				PermissionTargetResource.insight(projectId, insightId), RequestIdList,
				PermissionBatchOptions.adminMode().grantedBy(userId, userType),
				new PermissionErrorRules().illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
						"An error occurred while updating user access request"));
	}

	/**
	 * Reads the markdown description saved in a project's metadata.
	 *
	 * @param projectId the project
	 * @return the markdown, or null when the project has none
	 */
	public String getProjectMarkdown(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", Constants.MARKDOWN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__PROJECTID", "==", projectId));
		return QueryExecutionUtility.flushToString(securityDb, qs);
	}

	/**
	 * Reads the markdown description saved in an engine's metadata.
	 *
	 * @param engineId the engine
	 * @return the markdown, or null when the engine has none
	 */
	public String getEngineMarkdown(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", Constants.MARKDOWN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__ENGINEID", "==", engineId));
		return QueryExecutionUtility.flushToString(securityDb, qs);
	}

	/**
	 * Counts every user on the server, for the admin user list.
	 *
	 * @return the number of users
	 */
	public Long getNumUsers() {
		return getNumUsers(null);
	}

	/**
	 * Counts the users whose id, name, username or email matches the search term,
	 * or every user when there is no search term.
	 *
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank to count everyone
	 * @return the number of users that match
	 * @throws IllegalArgumentException when the query fails
	 */
	public Long getNumUsers(String searchTerm) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		final String SMSS_USER_PREFIX = "SMSS_USER__";
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT, SMSS_USER_PREFIX + "ID",
				"num_users"));
		if (hasSearchTerm) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Counts every API user on the server, for the admin list of API users.
	 *
	 * @return the number of API users
	 */
	public Long getNumAPIUsers() {
		return getNumAPIUsers(null);
	}

	/**
	 * Counts the API users whose id, name, username or email matches the search
	 * term, or every API user when there is no search term.
	 *
	 * @param searchTerm text to find in the id, name, username or email; null or
	 *                   blank to count every API user
	 * @return the number of API users that match
	 * @throws IllegalArgumentException when the query fails
	 */
	public Long getNumAPIUsers(String searchTerm) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		final String SMSS_USER_PREFIX = "SMSS_USER__";
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT, SMSS_USER_PREFIX + "ID",
				"num_users"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "TYPE", "==",
				AuthProvider.API_USER.toString()));
		if (hasSearchTerm) {
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter(SMSS_USER_PREFIX + "EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Collects the distinct logins from rows of user logins, keeping their order,
	 * so each login appears once in a permission batch.
	 *
	 * @param users rows with an {@code id} and a {@code type}, one for each login
	 * @return each login once, in order, by its id and its login type
	 */
	private static List<Pair<String, String>> distinctLogins(List<Map<String, Object>> users) {
		Set<Pair<String, String>> logins = new LinkedHashSet<>();
		for (Map<String, Object> row : users) {
			if (row.get("id") != null) {
				logins.add(Pair.with(String.valueOf(row.get("id")), ValueUtils.toStringOrNull(row.get("type"))));
			}
		}
		return new ArrayList<>(logins);
	}

	/**
	 * Reads the logins that the grants a query selects are for, so a permission
	 * batch can change each of them.
	 *
	 * @param grants a query selecting the USERID and the TYPE of a person
	 *               permission table's rows
	 * @return each login once, by its id and its login type
	 */
	private static List<Pair<String, String>> loginsOfGrants(SelectQueryStruct grants) {
		Set<Pair<String, String>> logins = new LinkedHashSet<>();
		for (Object[] row : QueryExecutionUtility.flushRsToListOfObjArray(SystemEngineRegistry.getSecurityDb(),
				grants)) {
			String id = ValueUtils.toStringOrNull(row[0]);
			if (id != null) {
				logins.add(Pair.with(id, ValueUtils.toStringOrNull(row[1])));
			}
		}
		return new ArrayList<>(logins);
	}

	/**
	 * Lists the people who hold a level on the project, so a permission batch can
	 * change all of them at once.
	 *
	 * @param projectId the project
	 * @return the logins with access to the project, each by its id and its login
	 *         type, leaving out rows with no level and grants that have ended
	 */
	private static List<Pair<String, String>> getProjectLoginsWithAccess(String projectId) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__USERID"));
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__TYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "!=", null,
				PixelDataType.NULL_VALUE));
		qs.addExplicitFilter(getUnexpiredFilter("PROJECTPERMISSION__ENDDATE"));
		return loginsOfGrants(qs);
	}

	/**
	 * Lists the people who hold a level on the engine, so a permission batch can
	 * change all of them at once.
	 *
	 * @param engineId the engine
	 * @return the logins with access to the engine, each by its id and its login
	 *         type, leaving out rows with no level and grants that have ended
	 */
	private static List<Pair<String, String>> getEngineLoginsWithAccess(String engineId) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__USERID"));
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__TYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "!=", null,
				PixelDataType.NULL_VALUE));
		qs.addExplicitFilter(getUnexpiredFilter("ENGINEPERMISSION__ENDDATE"));
		return loginsOfGrants(qs);
	}

	/**
	 * Lists the engines the person holds a level on, so admin grants across many
	 * engines know which ones to change and which ones to add.
	 *
	 * @param userId      the person's id
	 * @param userType    the person's login type; null reads the grants of every
	 *                    login of the id
	 * @param engineTypes the engine types, or null or empty for every type
	 * @return the ids of the engines of those types the person has access to,
	 *         leaving out rows with no level and grants that have ended
	 */
	private static List<String> getEngineIdsUserCanUse(String userId, String userType, List<String> engineTypes) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
		qs.addExplicitFilter(getLoginGrantsFilter("ENGINEPERMISSION", userId, userType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "!=", null,
				PixelDataType.NULL_VALUE));
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
			qs.addRelation("ENGINEPERMISSION__ENGINEID", "ENGINE__ENGINEID", "inner.join");
		}
		return QueryExecutionUtility.flushToListString(SystemEngineRegistry.getSecurityDb(), qs);
	}

	/**
	 * Lists the people who hold a level on the insight, so a permission batch can
	 * change all of them at once.
	 *
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @return the logins with access to the insight, each by its id and its login
	 *         type, leaving out rows with no level and grants that have ended
	 */
	private static List<Pair<String, String>> getInsightLoginsWithAccess(String projectId, String insightId) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__USERID"));
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__TYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "!=", null,
				PixelDataType.NULL_VALUE));
		qs.addExplicitFilter(getUnexpiredFilter("USERINSIGHTPERMISSION__ENDDATE"));
		return loginsOfGrants(qs);
	}

	/**
	 * Lists the insights in the project the person holds a level on, so a grant on
	 * all of the project's insights knows which ones to change and which ones to
	 * add.
	 *
	 * @param userId    the person's id
	 * @param userType  the person's login type; null reads the grants of every
	 *                  login of the id
	 * @param projectId the project
	 * @return the ids of the project's insights the person has access to, leaving
	 *         out rows with no level and grants that have ended
	 */
	private static List<String> getInsightIdsUserCanUse(String userId, String userType, String projectId) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__INSIGHTID"));
		qs.addExplicitFilter(getLoginGrantsFilter("USERINSIGHTPERMISSION", userId, userType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "!=", null,
				PixelDataType.NULL_VALUE));
		return QueryExecutionUtility.flushToListString(SystemEngineRegistry.getSecurityDb(), qs);
	}

	/**
	 * Lists the projects the person holds a level on, so a grant on every project
	 * knows which ones to change and which ones to add.
	 *
	 * @param userId   the person's id
	 * @param userType the person's login type; null reads the grants of every login
	 *                 of the id
	 * @return the ids of the projects the person has access to, leaving out rows
	 *         with no level and grants that have ended
	 */
	private static List<String> getProjectIdsUserCanUse(String userId, String userType) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID"));
		qs.addExplicitFilter(getLoginGrantsFilter("PROJECTPERMISSION", userId, userType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "!=", null,
				PixelDataType.NULL_VALUE));
		return QueryExecutionUtility.flushToListString(SystemEngineRegistry.getSecurityDb(), qs);
	}
}
