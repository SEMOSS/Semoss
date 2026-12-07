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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

class SecurityUserEngineUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityUserEngineUtils.class);

	/**
	 * Get one login's own grant level on an engine: a grant with its id and login
	 * type, or with its id and no login type.
	 *
	 * @param userId   the login's id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 under any type
	 * @param engineId the engine
	 * @return the level's id, or null when the login holds no grant
	 */
	public static Integer getUserEnginePermission(String userId, String userType, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(getLoginGrantsFilter("ENGINEPERMISSION", userId, userType));
		Integer permission = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null && val instanceof Number) {
					permission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve user engine permission.", e);
		}

		return permission;
	}

	/**
	 * Get the engine permissions for a specific user
	 * 
	 * @param user
	 * @param engineId
	 * @return
	 */
	public static Integer getUserEnginePermission(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		// TODO: account for different logins with different levels of access
		qs.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		Integer permission = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null && val instanceof Number) {
					permission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve user engine permission.", e);
		}

		return permission;
	}

	/**
	 * Determine if the user is the owner of an engine: one of their logins holds
	 * OWNER on it.
	 *
	 * @param user     the user; their logins come from the session
	 * @param engineId the engine
	 * @return true when one of the user's logins owns the engine
	 */
	public static boolean userIsOwner(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		boolean isOwner = false;
		// Any of the logins holding OWNER is enough; the grant's end date is not
		// checked here
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val == null) {
					break;
				}
				int permission = ((Number) val).intValue();
				if (AccessPermissionEnum.isOwner(permission)) {
					isOwner = true;
					break;
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user has owner-level access.", e);
		}

		return isOwner;
	}

	/**
	 * Determine if a user can view a engine
	 * 
	 * @param user
	 * @param engineId
	 * @return
	 */
	public static boolean userCanViewEngine(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		// The outer join keeps a public engine that has no grants, and the OR
		// keeps it whether or not one of the user's ids holds a grant
		OrQueryFilter orFilter = new OrQueryFilter();
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		AndQueryFilter directAccess = new AndQueryFilter();
		directAccess.addFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		directAccess.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "!=", null,
				PixelDataType.CONST_INT));
		orFilter.addFilter(directAccess);
		qs.addExplicitFilter(orFilter);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineId));
		qs.addRelation("ENGINE", "ENGINEPERMISSION", "left.outer.join");
		boolean canView = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			// if you are here, you can view
			canView = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user can view engine.", e);
		}

		return canView;
	}

	/**
	 * Determine if the user can modify the engine
	 * 
	 * @param engineId
	 * @param userId
	 * @return
	 */
	public static boolean userCanEditEngine(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		boolean canEdit = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val == null) {
					break;
				}
				int permission = ((Number) val).intValue();
				if (AccessPermissionEnum.isEditor(permission)) {
					canEdit = true;
					break;
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user can edit engine.", e);
		}

		return canEdit;
	}

	/**
	 * Determine if the user can edit the engine
	 * 
	 * @param userId
	 * @param engineId
	 * @return
	 */
	static int getMaxUserEnginePermission(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		qs.addOrderBy(new QueryColumnOrderBySelector("ENGINEPERMISSION__PERMISSION"));
		// Sorted by level id, lowest first, so the first row is the highest level
		// the user's ids hold; with no row the answer is Read-Only
		int maxPermission = AccessPermissionEnum.READ_ONLY.getId();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null) {
					maxPermission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the user's highest engine permission.", e);
		}
		return maxPermission;
	}

	/**
	 * Checks whether a login holds a grant on an engine: its own, or one for its id
	 * with no login type.
	 *
	 * @param engineId the engine
	 * @param userId   the login's id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 under any type
	 * @return whether the login holds a grant
	 * @throws Exception when the query fails
	 */
	public static boolean checkUserHasAccessToEngine(String engineId, String userId, String userType) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__USERID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(getLoginGrantsFilter("ENGINEPERMISSION", userId, userType));

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			return wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user has access to the engine.", e);
			throw e;
		}
	}

	/**
	 * Reads the level each login holds on an engine, from its own grant or a grant
	 * for its id with no login type.
	 *
	 * @param logins   the logins, each its id and its login type; a null type
	 *                 matches the id under any type
	 * @param engineId the engine
	 * @return each login's level id, for the logins with a grant
	 */
	public static Map<Pair<String, String>, Integer> getUserEnginePermissions(List<Pair<String, String>> logins,
			String engineId) {
		try (IRawSelectWrapper wrapper = getUserEnginePermissionsWrapper(logins, engineId)) {
			return readLevelsOfLogins(logins, wrapper);
		} catch (Exception e) {
			classLogger.error("Unable to retrieve user engine permissions.", e);
		}
		return new HashMap<>();
	}

	/**
	 * Reads the grants that some logins hold on an engine.
	 *
	 * @param logins   the logins, each its id and its login type; a null type
	 *                 matches the id under any type
	 * @param engineId the engine
	 * @return rows of USERID, TYPE and PERMISSION
	 * @throws Exception when the query fails
	 */
	public static IRawSelectWrapper getUserEnginePermissionsWrapper(List<Pair<String, String>> logins, String engineId)
			throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__USERID"));
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__TYPE"));
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(getLoginsGrantsFilter("ENGINEPERMISSION", logins));
		IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		return wrapper;
	}

	/**
	 * The people to show with the engine: for a global engine, its owners and
	 * editors plus a PUBLIC DATABASE row at Read-Only; otherwise everyone with
	 * access to it.
	 * 
	 * @param engineId
	 * @return
	 */
	public static List<Map<String, Object>> getDisplayEngineOwnersAndEditors(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<Map<String, Object>> users = null;
		if (SecurityEngineUtils.engineIsGlobal(engineId)) {
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
			qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "permission"));
			// return the end date of the permission
			qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENDDATE", "end_date"));
			// also return who did this and when
			qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSIONGRANTEDBY", "permission_granted_by"));
			qs.addSelector(
					new QueryColumnSelector("ENGINEPERMISSION__PERMISSIONGRANTEDBYTYPE", "permission_granted_by_type"));
			qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__DATEADDED", "date_added"));
			// filter to owners and editors
			List<Integer> permissionValues = new ArrayList<>(List.of(1, 2));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PERMISSION__ID", "==", permissionValues,
					PixelDataType.CONST_INT));
			// filter to the engine
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
			qs.addRelation("SMSS_USER", "ENGINEPERMISSION", "inner.join");
			qs.addExplicitFilter(getGrantOfJoinedLoginFilter("ENGINEPERMISSION"));
			qs.addRelation("ENGINEPERMISSION", "PERMISSION", "inner.join");

			users = QueryExecutionUtility.flushRsToMap(securityDb, qs);

			// since global just say all global
			Map<String, Object> globalMap = new HashMap<String, Object>();
			globalMap.put("name", "PUBLIC DATABASE");
			globalMap.put("permission", "READ_ONLY");
			users.add(globalMap);
		} else {
			users = getEngineUsers(engineId, null, null, -1, -1);
		}
		return users;
	}

	/**
	 * The people with access to an engine. Each row has the person's model usage
	 * limit on the engine as {@code usage_limit}, or null for no limit defined.
	 *
	 * @param engineId    the engine
	 * @param searchParam text to find in the person's id, name, username or email,
	 *                    or null
	 * @param permission  the level to keep, by name, or null for all
	 * @param limit       the most rows, or 0 or less for all
	 * @param offset      the rows to skip
	 * @return the people
	 */
	public static List<Map<String, Object>> getEngineUsers(String engineId, String searchParam, String permission,
			long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasSearchParam = searchParam != null && !(searchParam = searchParam.trim()).isEmpty();
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "permission"));
		// return the end date of the permission
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENDDATE", "end_date"));
		// also return who did this and when
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSIONGRANTEDBY", "permission_granted_by"));
		qs.addSelector(
				new QueryColumnSelector("ENGINEPERMISSION__PERMISSIONGRANTEDBYTYPE", "permission_granted_by_type"));
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__DATEADDED", "date_added"));
		// filter to the engine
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
					AccessPermissionEnum.getIdByPermission(permission)));
		}
		// Each login shows its own grant, and a grant with no login type shows once
		// for each login with that id
		qs.addRelation("SMSS_USER", "ENGINEPERMISSION", "inner.join");
		qs.addExplicitFilter(getGrantOfJoinedLoginFilter("ENGINEPERMISSION"));
		qs.addRelation("ENGINEPERMISSION", "PERMISSION", "inner.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("PERMISSION__ID"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		List<Map<String, Object>> users = QueryExecutionUtility.flushRsToMap(securityDb, qs);
		addUsageLimits(engineId, users);
		return users;
	}

	/**
	 * Adds each person's model usage limit on an engine to their row, as
	 * {@code usage_limit}.
	 *
	 * @param engineId the engine
	 * @param users    the rows, each with the person's {@code id}
	 */
	private static void addUsageLimits(String engineId, List<Map<String, Object>> users) {
		if (users.isEmpty() || engineId == null || engineId.isBlank()) {
			return;
		}
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = SecurityModelUsageLimitUtils.getEngineLimits(engineId);
		// The engine's limits are read once, and each row's limit is found by the
		// person's id and login type as findDirectLimit matches them
		for (Map<String, Object> row : users) {
			Object userId = row.get("id");
			Object type = row.get("type");
			ModelUsageLimit limit = userId == null ? null
					: SecurityModelUsageLimitUtils.findDirectLimit(limits, engineId, userId.toString(),
							ValueUtils.toStringOrNull(type));
			row.put("usage_limit", limit);
		}
	}

}
