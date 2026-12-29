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

import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

public class SecurityGroupEngineUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityGroupEngineUtils.class);

	private static final String OWNERS_ONLY = "Only this engine's owners can change which teams have access to it.";

	/**
	 * Only an engine's owners change which groups have access to it. A group's
	 * managers decide who is in it, so attaching a group trusts them with the
	 * access. Being an admin counts for nothing here, since an admin can also act
	 * as an ordinary user; admins change it in admin mode.
	 *
	 * @param user     the user
	 * @param engineId the engine
	 * @return whether the user is one of the engine's owners
	 */
	public static boolean userCanManageGroupAccess(User user, String engineId) {
		return SecurityEngineUtils.userIsOwner(user, engineId);
	}

	private static void checkCanManageGroupAccess(User user, String engineId) throws IllegalAccessException {
		if (!userCanManageGroupAccess(user, engineId)) {
			throw new IllegalAccessException(OWNERS_ONLY);
		}
	}

	/**
	 * Whether a team the user is in now, a login provider group or a custom team,
	 * has access to an engine, by {@link CurrentPermissionLevel#teamLevelOf}. A
	 * grant that has ended does not count.
	 *
	 * @param user     the signed in user
	 * @param engineId the engine
	 * @return whether one of the user's teams can view the engine
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	public static boolean userGroupCanViewEngine(User user, String engineId) {
		// every level can view, so any level a team gives is enough
		return CurrentPermissionLevel.teamLevelOf(user, PermissionTargetResource.engine(engineId)) != null;
	}

	/**
	 * Gives a team access to an engine, as a permission batch, with no team limit
	 * defined on a model. Only the engine's owners can.
	 *
	 * @param user       the user giving access
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param engineId   the engine
	 * @param permission the level, by name; anything else is Read-Only
	 * @param endDate    when the access ends, or null
	 * @throws IllegalAccessException when the user is not one of the engine's
	 *                                owners
	 */
	public static void addEngineGroupPermission(User user, String groupId, String groupType, String engineId,
			String permission, String endDate) throws IllegalAccessException {
		addEngineGroupPermission(user, groupId, groupType, engineId, permission, endDate, null);
	}

	/**
	 * Gives a team access to an engine, as a permission batch, with a team limit on
	 * a model. Only the engine's owners can, since only they set team limits. The
	 * limit is checked as in a batch: it can be set only on a model, and cost rules
	 * only on a model with known prices.
	 *
	 * @param user       the user giving access
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param engineId   the engine
	 * @param permission the level, by name; anything else is Read-Only
	 * @param endDate    when the access ends, or null
	 * @param usageLimit the team limit, with shared rules and rules for each
	 *                   member, or null for no limit defined
	 * @throws IllegalAccessException   when the user is not one of the engine's
	 *                                  owners
	 * @throws IllegalArgumentException when the team has access already, or the
	 *                                  limit cannot be defined there
	 */
	public static void addEngineGroupPermission(User user, String groupId, String groupType, String engineId,
			String permission, String endDate, ModelUsageLimit usageLimit) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.add(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(permission, endDate).withUsageLimit(usageLimit))),
				PermissionBatchOptions.userMode().withoutTeamExistsCheck().keepingTeamType(),
				new PermissionErrorRules(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, OWNERS_ONLY)
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"This group already has access to this engine. Please edit the existing permission level."));
	}

	/**
	 * Get the database permission for a specific group
	 * 
	 * @param groupId
	 * @param groupType
	 * @param engineId
	 * @return
	 */
	public static Integer getGroupDatabasePermission(String groupId, String groupType, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__TYPE", "==", groupType));
		Integer permission = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null && val instanceof Number) {
					permission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the group-based engine permission.", e);
		}

		return permission;
	}

	/**
	 * Changes a team's level, end date or both on an engine, as a permission batch,
	 * keeping what is not given, its team limit on a model and the date it was
	 * first given access. Only the engine's owners can.
	 *
	 * @param user          the user changing the access
	 * @param groupId       the team
	 * @param groupType     the team's type
	 * @param engineId      the engine
	 * @param newPermission the level, by name, or null or blank to keep the one the
	 *                      team has; anything else is Read-Only
	 * @param endDate       when the access ends, an ISO date and time with a zone;
	 *                      blank removes the end date the team has, and null keeps
	 *                      it
	 * @throws IllegalAccessException when the user is not one of the engine's
	 *                                owners
	 */
	public static void editDatabaseGroupPermission(User user, String groupId, String groupType, String engineId,
			String newPermission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.change(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(newPermission, endDate))),
				PermissionBatchOptions.userMode().keepingTeamType().keepingLevels().keepingModelLimits()
						.keepingEndDates(),
				new PermissionErrorRules(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, OWNERS_ONLY)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify database permission for a group who does not currently have access to the database"));
	}

	/**
	 * Takes a team's access to an engine away, as a permission batch. Only the
	 * engine's owners can.
	 *
	 * @param user      the user taking the access away
	 * @param groupId   the team
	 * @param groupType the team's type
	 * @param engineId  the engine
	 * @throws IllegalAccessException when the user is not one of the engine's
	 *                                owners
	 */
	public static void removeDatabaseGroupPermission(User user, String groupId, String groupType, String engineId)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.remove(PermissionSubject.ofTeam(groupId, groupType))),
				PermissionBatchOptions.userMode().keepingTeamType(),
				new PermissionErrorRules().illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, OWNERS_ONLY)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify group permission for a user who does not currently have access to the database"));
	}

	/**
	 * Get groups that have access to an engine
	 * 
	 * @return
	 * @throws IllegalAccessException
	 */
	public static List<Map<String, Object>> getGroupsWithAccessToEngine(User user, String engineId, long limit,
			long offset) throws IllegalAccessException {
		if (engineId == null || (engineId = engineId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Input engineId must not be null or blank");
		}
		if (!SecurityEngineUtils.userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user does not have access to view this engine");
		}
		return queryGroupsWithAccessToEngine(engineId, limit, offset);
	}

	/**
	 * The groups that have access to an engine, read without checking who asks, for
	 * callers that already checked, such as admin mode
	 *
	 * @return rows with {@code ID}, {@code TYPE}, {@code PERMISSION},
	 *         {@code DATEADDED} and {@code ENDDATE}
	 */
	static List<Map<String, Object>> queryGroupsWithAccessToEngine(String engineId, long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__ID"));
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__TYPE"));
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__PERMISSION"));
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__DATEADDED"));
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__ENDDATE"));
		qs.addOrderBy(new QueryColumnOrderBySelector("GROUPENGINEPERMISSION__ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ENGINEID", "==", engineId));
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get number of groups that have access to an engine
	 * 
	 * @return
	 * @throws IllegalAccessException
	 */
	public static Long getNumGroupsWithAccessToEngine(User user, String engineId) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (engineId == null || (engineId = engineId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Input engineId must not be null or blank");
		}
		if (!SecurityEngineUtils.userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user does not have access to view this engine");
		}
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				"GROUPENGINEPERMISSION__ID", "numGroups"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ENGINEID", "==", engineId));
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Groups that do not have access to an engine yet, for its owners to choose
	 * from.
	 *
	 * @param user       an engine owner
	 * @param engineId   the engine
	 * @param searchTerm text matched against the group id, or null
	 * @param limit      page size, or 0 or less for all
	 * @param offset     rows to skip
	 * @return the groups, with the keys {@code id}, {@code type} and
	 *         {@code description}
	 * @throws IllegalAccessException when the user is not an owner
	 */
	public static List<Map<String, Object>> getAvailableGroupsForEngine(User user, String engineId, String searchTerm,
			long limit, long offset) throws IllegalAccessException {
		checkCanManageGroupAccess(user, engineId);
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__DESCRIPTION"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_GROUP__ID"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_GROUP__TYPE"));
		{
			// leave out the groups that already have access; a grant that has ended is
			// none, so its team can be given access again
			SelectQueryStruct attachedQs = new SelectQueryStruct();
			// A team is its id and type together, so on both sides the two columns
			// are joined into one value to compare
			attachedQs.addSelector(QueryFunctionSelector.makeConcat2ColumnsFunction("GROUPENGINEPERMISSION__ID",
					"GROUPENGINEPERMISSION__TYPE", "GROUPKEY"));
			attachedQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ENGINEID", "==", engineId));
			attachedQs.addExplicitFilter(getUnexpiredFilter("GROUPENGINEPERMISSION__ENDDATE"));
			qs.addExplicitFilter(SimpleQueryFilter.makeQuerySelectorToSubQuery(
					QueryFunctionSelector.makeConcat2ColumnsFunction("SMSS_GROUP__ID", "SMSS_GROUP__TYPE", "GROUPKEY"),
					"!=", attachedQs));
		}
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "?like", searchTerm));
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return getSimpleQuery(qs);
	}
}
