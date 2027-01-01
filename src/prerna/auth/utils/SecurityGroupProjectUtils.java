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

public class SecurityGroupProjectUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityGroupProjectUtils.class);

	private static final String OWNERS_ONLY = "Only this project's owners can change which teams have access to it.";

	/**
	 * Only a project's owners change which groups have access to it. A group's
	 * managers decide who is in it, so attaching a group trusts them with the
	 * access. Being an admin counts for nothing here, since an admin can also act
	 * as an ordinary user; admins change it in admin mode.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return whether the user is one of the project's owners
	 */
	public static boolean userCanManageGroupAccess(User user, String projectId) {
		return SecurityProjectUtils.userIsOwner(user, projectId);
	}

	private static void checkCanManageGroupAccess(User user, String projectId) throws IllegalAccessException {
		if (!userCanManageGroupAccess(user, projectId)) {
			throw new IllegalAccessException(OWNERS_ONLY);
		}
	}

	/**
	 * Whether a team the user is in now, a login provider group or a custom team,
	 * has access to a project, by {@link CurrentPermissionLevel#teamLevelOf}. A
	 * grant that has ended does not count.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @return whether one of the user's teams can view the project
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	public static boolean userGroupCanViewProject(User user, String projectId) {
		// every level can view, so any level a team gives is enough
		return CurrentPermissionLevel.teamLevelOf(user, PermissionTargetResource.project(projectId)) != null;
	}

	/**
	 * Gives a team access to a project, as a permission batch. Only the project's
	 * owners can.
	 *
	 * @param user       the user giving access
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param projectId  the project
	 * @param permission the level, by name; anything else is Read-Only
	 * @param endDate    when the access ends, or null
	 * @throws IllegalAccessException when the user is not one of the project's
	 *                                owners
	 */
	public static void addProjectGroupPermission(User user, String groupId, String groupType, String projectId,
			String permission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.add(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.userMode().withoutTeamExistsCheck().keepingTeamType(),
				new PermissionErrorRules(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, OWNERS_ONLY)
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"This group already has access to this project. Please edit the existing permission level."));
	}

	/**
	 * Get the project permission for a specific group
	 * 
	 * @param groupId
	 * @param groupType
	 * @param projectId
	 * @return
	 */
	public static Integer getGroupProjectPermission(String groupId, String groupType, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__TYPE", "==", groupType));
		Integer permission = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null && val instanceof Number) {
					permission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the group-based project permission.", e);
		}

		return permission;
	}

	/**
	 * Changes a team's level, end date or both on a project, as a permission batch,
	 * keeping what is not given. Only the project's owners can.
	 *
	 * @param user          the user changing the access
	 * @param groupId       the team
	 * @param groupType     the team's type
	 * @param projectId     the project
	 * @param newPermission the level, by name, or null or blank to keep the one the
	 *                      team has; anything else is Read-Only
	 * @param endDate       when the access ends, an ISO date and time with a zone;
	 *                      blank removes the end date the team has, and null keeps
	 *                      it
	 * @throws IllegalAccessException when the user is not one of the project's
	 *                                owners
	 */
	public static void editProjectGroupPermission(User user, String groupId, String groupType, String projectId,
			String newPermission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.change(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(newPermission, endDate))),
				PermissionBatchOptions.userMode().keepingTeamType().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, OWNERS_ONLY)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify group project permission for a group who does not currently have access to the project"));
	}

	/**
	 * Takes a team's access to a project away, as a permission batch. Only the
	 * project's owners can.
	 *
	 * @param user      the user taking the access away
	 * @param groupId   the team
	 * @param groupType the team's type
	 * @param projectId the project
	 * @throws IllegalAccessException when the user is not one of the project's
	 *                                owners
	 */
	public static void removeProjectGroupPermission(User user, String groupId, String groupType, String projectId)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.remove(PermissionSubject.ofTeam(groupId, groupType))),
				PermissionBatchOptions.userMode().keepingTeamType(),
				new PermissionErrorRules().illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, OWNERS_ONLY)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify group permission for a user who does not currently have access to the project"));
	}

	/**
	 * Get groups that have access to a project
	 * 
	 * @return
	 * @throws IllegalAccessException
	 */
	public static List<Map<String, Object>> getGroupsWithAccessToProject(User user, String projectId, long limit,
			long offset) throws IllegalAccessException {
		if (projectId == null || (projectId = projectId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Input projectId must not be null or blank");
		}
		if (!SecurityProjectUtils.userCanViewProject(user, projectId)) {
			throw new IllegalAccessException("The user does not have access to view this project");
		}
		return queryGroupsWithAccessToProject(projectId, limit, offset);
	}

	/**
	 * The groups that have access to a project, read without checking who asks, for
	 * callers that already checked, such as admin mode
	 *
	 * @return rows with {@code ID}, {@code TYPE}, {@code PERMISSION},
	 *         {@code DATEADDED} and {@code ENDDATE}
	 */
	static List<Map<String, Object>> queryGroupsWithAccessToProject(String projectId, long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__ID"));
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__TYPE"));
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__PERMISSION"));
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__DATEADDED"));
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__ENDDATE"));
		qs.addOrderBy(new QueryColumnOrderBySelector("GROUPPROJECTPERMISSION__ID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__PROJECTID", "==", projectId));
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get number of groups that have access to a project
	 * 
	 * @return
	 * @throws IllegalAccessException
	 */
	public static Long getNumGroupsWithAccessToProject(User user, String projectId) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (projectId == null || (projectId = projectId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Input projectId must not be null or blank");
		}
		if (!SecurityProjectUtils.userCanViewProject(user, projectId)) {
			throw new IllegalAccessException("The user does not have access to view this project");
		}
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				"GROUPPROJECTPERMISSION__ID", "numGroups"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__PROJECTID", "==", projectId));
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Groups that do not have access to a project yet, for its owners to choose
	 * from.
	 *
	 * @param user       a project owner
	 * @param projectId  the project
	 * @param searchTerm text matched against the group id, or null
	 * @param limit      page size, or 0 or less for all
	 * @param offset     rows to skip
	 * @return the groups, with the keys {@code id}, {@code type} and
	 *         {@code description}
	 * @throws IllegalAccessException when the user is not an owner
	 */
	public static List<Map<String, Object>> getAvailableGroupsForProject(User user, String projectId, String searchTerm,
			long limit, long offset) throws IllegalAccessException {
		checkCanManageGroupAccess(user, projectId);
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__DESCRIPTION"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_GROUP__ID"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_GROUP__TYPE"));
		{
			// leave out the groups that already have access; a grant that has ended is
			// none, so its team can be given access again.
			// A team is its id and type together, so both are joined into one key to
			// compare
			SelectQueryStruct attachedQs = new SelectQueryStruct();
			attachedQs.addSelector(QueryFunctionSelector.makeConcat2ColumnsFunction("GROUPPROJECTPERMISSION__ID",
					"GROUPPROJECTPERMISSION__TYPE", "GROUPKEY"));
			attachedQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__PROJECTID", "==", projectId));
			attachedQs.addExplicitFilter(getUnexpiredFilter("GROUPPROJECTPERMISSION__ENDDATE"));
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
