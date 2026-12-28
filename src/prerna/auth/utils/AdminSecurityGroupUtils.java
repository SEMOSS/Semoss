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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public class AdminSecurityGroupUtils extends AbstractSecurityUtils {

	private static AdminSecurityGroupUtils instance = new AdminSecurityGroupUtils();

	private static final Logger classLogger = LogManager.getLogger(AdminSecurityGroupUtils.class);

	/**
	 * Moves a custom group's members and managers to a new id: new id, then old id
	 */
	private static final String[] CUSTOM_GROUP_ROW_RENAMES = {
			"UPDATE CUSTOMGROUPASSIGNMENT SET GROUPID=? WHERE GROUPID=?",
			"UPDATE GROUPMANAGERS SET GROUPID=? WHERE GROUPID=?" };

	/** Deletes the members and managers kept under a custom group id */
	private static final String[] CUSTOM_GROUP_ROW_DELETES = { "DELETE FROM CUSTOMGROUPASSIGNMENT WHERE GROUPID=?",
			"DELETE FROM GROUPMANAGERS WHERE GROUPID=?" };

	/**
	 * Moves a team's model usage limits, on models and its total, to a new id: new
	 * id, then old id and type
	 */
	private static final String MOVE_TEAM_LIMITS = "UPDATE MODELUSAGELIMIT SET SUBJECTID=? WHERE SUBJECTID=? "
			+ "AND SUBJECTTYPE=? AND LIMITTYPE='" + ModelUsageLimitKey.Type.TEAM.name() + "'";

	private AdminSecurityGroupUtils() {

	}

	/**
	 * The group utilities without an admin check, for callers in this package that
	 * check the user's permissions themselves, such as
	 * {@link SecurityGroupManagerUtils} for a group's managers.
	 *
	 * @return the group utilities
	 */
	static AdminSecurityGroupUtils getUncheckedInstance() {
		return instance;
	}

	/**
	 * The team methods for an admin. Only admins get the instance, so its methods
	 * do not check again that the caller is one.
	 *
	 * @param user the signed in user
	 * @return the team methods, or null when there is no user or the user is not an
	 *         admin
	 */
	public static AdminSecurityGroupUtils getInstance(User user) {
		if (user == null) {
			return null;
		}
		// Only admins get the instance, so holding one shows the caller is an admin
		if (SecurityAdminUtils.userIsAdmin(user)) {
			return instance;
		}
		return null;
	}

	/**
	 * Finds which of the given team ids SEMOSS has a team for, among the teams of
	 * one type.
	 *
	 * @param groupIds  the team ids to look for
	 * @param groupType the teams' type, such as {@code CUSTOM}
	 * @return the ids that were found; empty when none were
	 * @throws Exception when the query fails
	 */
	public static Set<String> getMatchingGroupsByType(Collection<String> groupIds, String groupType) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Set<String> results = new HashSet<>();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__TYPE", "==", groupType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "==", groupIds));

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null) {
					results.add(val.toString());
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve matching groups by type.", e);
			throw e;
		}

		return results;
	}

	/**
	 * Group ids are SQL escaped each time an endpoint reads them, so an id stored
	 * with a single quote could never be found again.
	 *
	 * @param groupId the id a group is being given
	 * @throws IllegalArgumentException when the id is blank or has a single quote
	 */
	static void validateGroupId(String groupId) {
		ValueUtils.requireNonBlank(groupId, "The group id cannot be null or empty");
		if (groupId.contains("'")) {
			throw new IllegalArgumentException("Group names cannot contain an apostrophe (')");
		}
	}

	/**
	 * Adds a team. The admin who creates a custom team is its first manager, and
	 * members and managers left under its id by an earlier team are deleted.
	 *
	 * @param user        the admin creating the team, recorded as its creator by
	 *                    their primary login
	 * @param groupId     the new team's id
	 * @param groupType   the team's type, such as {@code CUSTOM}
	 * @param description what the team is for, or null
	 * @throws Exception when the id is blank or has a single quote, a team has the
	 *                   id and type already, or the team cannot be saved
	 */
	public void addGroup(User user, String groupId, String groupType, String description) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			validateGroupId(groupId);
			if (groupExists(groupId, groupType)) {
				throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " already exists");
			}
			QueryExecutionUtility.write(securityDb, conn -> {
				// The creator is recorded by the id and type of their primary login
				Pair<String, String> userDetails = User.getPrimaryUserIdAndTypePair(user);

				String query = "INSERT INTO SMSS_GROUP (ID, TYPE, DESCRIPTION, DATEADDED, USERID, USERIDTYPE) "
						+ "VALUES (?,?,?,?,?,?)";
				QueryExecutionUtility.executeUpdate(conn, query, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, groupId);
					ps.setString(parameterIndex++, groupType);
					securityDb.getQueryUtil().setNullableLargeText(ps, parameterIndex++, description);
					ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
					ps.setString(parameterIndex++, userDetails.getValue0());
					ps.setString(parameterIndex++, userDetails.getValue1());
				});

				// the admin who creates a custom group is its first manager. Members and
				// managers left under the id by an earlier group are not carried over.
				if (SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE.equals(groupType)) {
					for (String deleteQuery : CUSTOM_GROUP_ROW_DELETES) {
						QueryExecutionUtility.executeUpdate(conn, deleteQuery, ps -> ps.setString(1, groupId));
					}
					QueryExecutionUtility.executeUpdate(conn, SecurityGroupManagerUtils.INSERT_MANAGER_QUERY, ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, groupId);
						ps.setString(parameterIndex++, userDetails.getValue0());
						ps.setString(parameterIndex++, userDetails.getValue1());
						ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
						ps.setString(parameterIndex++, userDetails.getValue0());
						ps.setString(parameterIndex++, userDetails.getValue1());
					});
				}
				return null;
			});
			UserAuditTrailUtils.recordGroupAdmin(user, true, AuditEventType.GROUP_CREATE, groupId, groupType, null,
					null, null, description == null ? null : Map.of("description", description), null);
		} catch (Exception e) {
			classLogger.error("Unable to add group.", e);
			throw e;
		}
	}

	/**
	 * Deletes a team and everything kept for it, in one transaction: the access it
	 * was given, its model usage limits (on models and its total) and, for a custom
	 * team, its members and managers.
	 *
	 * @param groupId   the team's id
	 * @param groupType the team's type
	 * @throws Exception when the team does not exist or cannot be deleted; a
	 *                   failure deletes nothing
	 */
	public void deleteGroupAndPropagate(String groupId, String groupType) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " does not exist");
		}
		String[] queries;

		// A custom group also has members and managers, in tables keyed by the group
		// id alone
		if ("CUSTOM".equals(groupType)) {
			queries = new String[] { "DELETE FROM GROUPENGINEPERMISSION WHERE ID=? AND TYPE=?",
					"DELETE FROM GROUPPROJECTPERMISSION WHERE ID=? AND TYPE=?",
					"DELETE FROM GROUPINSIGHTPERMISSION WHERE ID=? AND TYPE=?",
					"DELETE FROM SMSS_GROUP WHERE ID=? AND TYPE=?", "DELETE FROM CUSTOMGROUPASSIGNMENT WHERE GROUPID=?",
					"DELETE FROM GROUPMANAGERS WHERE GROUPID=?" };
		} else {
			queries = new String[] { "DELETE FROM GROUPENGINEPERMISSION WHERE ID=? AND TYPE=?",
					"DELETE FROM GROUPPROJECTPERMISSION WHERE ID=? AND TYPE=?",
					"DELETE FROM GROUPINSIGHTPERMISSION WHERE ID=? AND TYPE=?",
					"DELETE FROM SMSS_GROUP WHERE ID=? AND TYPE=?" };
		}

		try {
			QueryExecutionUtility.write(securityDb, conn -> {

				for (String query : queries) {
					try (PreparedStatement ps = conn.prepareStatement(query)) {
						int parameterIndex = 1;
						// the custom group tables key the group by its id alone
						if (query.endsWith("WHERE GROUPID=?")) {
							ps.setString(parameterIndex++, groupId);
							ps.execute();
						} else {
							ps.setString(parameterIndex++, groupId);
							ps.setString(parameterIndex++, groupType);
							ps.execute();
						}
					}
				}
				// The team's model usage limits go in the same transaction
				SecurityModelUsageLimitUtils.deleteTeamLimits(conn, groupId, groupType);
				return null;
			});
			UserAuditTrailUtils.recordGroupAdmin(null, true, AuditEventType.GROUP_DELETE, groupId, groupType, null,
					null, null, null, null);
		} catch (Exception e) {
			classLogger.error("Unable to delete the group and clean up related permissions.", e);
			throw e;
		}
		// The team's grants and limits are gone, so the cached access and limits are
		// read again
		AccessChangeVersion.markChanged();
	}

	/**
	 * Changes a team's id and description, and moves everything kept under the old
	 * id to the new one, in one transaction: the access it was given, its model
	 * usage limits and, for a custom team, its members and managers. The team keeps
	 * its type.
	 *
	 * @param user           the admin making the change
	 * @param curGroupId     the team's id now
	 * @param curGroupType   the team's type
	 * @param newGroupId     the id to give it, or the same id to keep it
	 * @param newDescription the description to give it, or null for none
	 * @throws Exception when the team does not exist, the new id is not valid or
	 *                   belongs to another team of the type, or the change cannot
	 *                   be saved; a failure changes nothing
	 */
	public void editGroupDetailsAndPropagate(User user, String curGroupId, String curGroupType, String newGroupId,
			String newDescription) throws Exception {

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		if (!groupExists(curGroupId, curGroupType)) {
			throw new IllegalArgumentException("Group " + curGroupId + " does not exist");
		}
		if (!curGroupId.equals(newGroupId)) {
			validateGroupId(newGroupId);
			if (groupExists(newGroupId, curGroupType)) {
				throw new IllegalArgumentException(
						"Group " + newGroupId + " of type " + curGroupType + " already exist");
			}
		}

		// The group row takes the new id and description, and the propagate queries
		// move the grant and limit rows that name the group by its old id and type
		String groupQuery = "UPDATE SMSS_GROUP SET ID=?, DESCRIPTION=? WHERE ID=? AND TYPE=?";
		String[] propagateQueries = new String[] { "UPDATE GROUPENGINEPERMISSION SET ID=? WHERE ID=? AND TYPE=?",
				"UPDATE GROUPPROJECTPERMISSION SET ID=? WHERE ID=? AND TYPE=?",
				"UPDATE GROUPINSIGHTPERMISSION SET ID=? WHERE ID=? AND TYPE=?", MOVE_TEAM_LIMITS };

		try {
			QueryExecutionUtility.write(securityDb, conn -> {

				QueryExecutionUtility.executeUpdate(conn, groupQuery, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, newGroupId);
					securityDb.getQueryUtil().setNullableLargeText(ps, parameterIndex++, newDescription);
					// where
					ps.setString(parameterIndex++, curGroupId);
					ps.setString(parameterIndex++, curGroupType);
				});

				// the members and managers of a custom group, which are keyed by the id
				// alone, so a group of another type with the same id must not move them
				if (SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE.equals(curGroupType)) {
					// rows already under the new id belong to no group, so they are not
					// carried into it
					if (!newGroupId.equals(curGroupId)) {
						for (String query : CUSTOM_GROUP_ROW_DELETES) {
							QueryExecutionUtility.executeUpdate(conn, query, ps -> ps.setString(1, newGroupId));
						}
					}
					for (String query : CUSTOM_GROUP_ROW_RENAMES) {
						QueryExecutionUtility.executeUpdate(conn, query, ps -> {
							ps.setString(1, newGroupId);
							// where
							ps.setString(2, curGroupId);
						});
					}
				}

				// propagation
				for (String query : propagateQueries) {
					QueryExecutionUtility.executeUpdate(conn, query, ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, newGroupId);
						// where
						ps.setString(parameterIndex++, curGroupId);
						ps.setString(parameterIndex++, curGroupType);
					});
				}
				return null;
			});
			AccessChangeVersion.markChanged();
			Map<String, Object> newDetails = new HashMap<>();
			newDetails.put("groupId", newGroupId);
			newDetails.put("description", newDescription);
			UserAuditTrailUtils.recordGroupAdmin(user, true, AuditEventType.GROUP_UPDATE, newGroupId, curGroupType,
					null, null, Map.of("groupId", curGroupId), newDetails, null);
		} catch (Exception e) {
			classLogger.error("Unable to update the group {} of type {}", Utility.cleanLogString(curGroupId),
					Utility.cleanLogString(curGroupType), e);
			throw e;
		}
	}

	/**
	 * Adds a member to a custom group in admin mode, as a permission batch.
	 *
	 * @param user     the admin
	 * @param groupId  the custom group
	 * @param userId   the new member's user id
	 * @param userType the new member's login type
	 * @param endDate  when the membership ends, or null
	 * @throws Exception                when a person picked from the Microsoft
	 *                                  directory cannot be looked up
	 * @throws IllegalArgumentException when the group does not exist, or the person
	 *                                  is already a member or does not exist
	 */
	public void addUserToGroup(User user, String groupId, String userId, String userType, String endDate)
			throws Exception {
		changeMember(user, PermissionChange.Action.ADD, groupId, userId, userType, endDate);
	}

	/**
	 * Takes a member out of a custom group in admin mode, as a permission batch.
	 *
	 * @param groupId  the custom group
	 * @param userId   the member's user id
	 * @param userType the member's login type
	 * @throws Exception                when the change is refused or cannot be
	 *                                  saved
	 * @throws IllegalArgumentException when the group does not exist, or the person
	 *                                  is not a member
	 */
	public void removeUserFromGroup(String groupId, String userId, String userType) throws Exception {
		changeMember(null, PermissionChange.Action.REMOVE, groupId, userId, userType, null);
	}

	/**
	 * Adds or removes a member in admin mode, with these methods' own messages.
	 *
	 * @param user     the admin, or null when the caller does not give one
	 * @param action   whether to add or remove the member
	 * @param groupId  the custom group
	 * @param userId   the person's user id
	 * @param userType the person's login type
	 * @param endDate  when the membership ends, or null
	 * @throws IllegalAccessException when a person picked from the Microsoft
	 *                                directory cannot be looked up
	 */
	private static void changeMember(User user, PermissionChange.Action action, String groupId, String userId,
			String userType, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.team(groupId),
				List.of(new PermissionChange(
						action, PermissionSubject.ofUser(userId, userType), new PermissionGrant(null, endDate))),
				PermissionBatchOptions.adminMode(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.INVALID_TARGET,
								"Group " + groupId + " does not exist")
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"User " + userId + " already has access to group " + groupId)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"User " + userId + " does not have access to group " + groupId));
	}

	/**
	 * Lists the teams kept in SEMOSS, of every type, sorted by type and id and one
	 * page at a time.
	 *
	 * @param searchTerm text to find in the team's id, or null or blank for every
	 *                   team
	 * @param limit      the most teams to return, or 0 or less for all
	 * @param offset     how many teams to skip
	 * @return one map per team, with {@code id}, {@code type}, {@code
	 *         description}, {@code created_by_userid},
	 *         {@code created_by_useridtype}, {@code dateadded} and, for a custom
	 *         team, {@code member_count}
	 */
	public List<Map<String, Object>> getGroups(String searchTerm, long limit, long offset) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__DESCRIPTION"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__USERID", "CREATED_BY_USERID"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__USERIDTYPE", "CREATED_BY_USERIDTYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__DATEADDED"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_GROUP__TYPE"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_GROUP__ID"));
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "?like", searchTerm));
		}
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		List<Map<String, Object>> groups = getSimpleQuery(qs);
		addMemberCounts(groups);
		return groups;
	}

	/**
	 * Adds {@code member_count}, how many members a custom group has, to each
	 * custom group in a group list. Groups of other types take their members from
	 * the login, so they get no count.
	 *
	 * @param groups rows with {@code id} and {@code type}, as the group lists
	 *               return them
	 */
	static void addMemberCounts(List<Map<String, Object>> groups) {
		List<String> customIds = new ArrayList<>();
		for (Map<String, Object> group : groups) {
			if (SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE.equals(group.get("type")) && group.get("id") != null) {
				customIds.add(group.get("id").toString());
			}
		}
		if (customIds.isEmpty()) {
			return;
		}

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__GROUPID", "GROUPID"));
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				"CUSTOMGROUPASSIGNMENT__USERID", "MEMBERS"));
		qs.addGroupBy(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__GROUPID", "GROUPID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__GROUPID", "==", customIds));
		// count the members the member list shows, which leaves out deleted users
		qs.addRelation("CUSTOMGROUPASSIGNMENT__USERID", "SMSS_USER__ID", "inner.join");
		qs.addRelation("CUSTOMGROUPASSIGNMENT__TYPE", "SMSS_USER__TYPE", "inner.join");

		Map<String, Long> counts = new HashMap<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object[] values = wrapper.next().getValues();
				if (values[0] != null && values[1] instanceof Number) {
					counts.put(values[0].toString(), ((Number) values[1]).longValue());
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to count the members of the custom groups.", e);
			return;
		}
		// A custom group with no members has no count row, so it shows 0
		for (Map<String, Object> group : groups) {
			if (SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE.equals(group.get("type")) && group.get("id") != null) {
				group.put("member_count", counts.getOrDefault(group.get("id").toString(), 0L));
			}
		}
	}

	/**
	 * Reads one team by its id and type.
	 *
	 * @param groupId   the team's id
	 * @param groupType the team's type
	 * @return the team's {@code id}, {@code type}, {@code description}, {@code
	 *         created_by_userid}, {@code created_by_useridtype} and
	 *         {@code dateadded}
	 * @throws IllegalArgumentException when no team has the id and type
	 */
	public Map<String, Object> getGroupDetails(String groupId, String groupType) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__DESCRIPTION"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__USERID", "CREATED_BY_USERID"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__USERIDTYPE", "CREATED_BY_USERIDTYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__DATEADDED"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__TYPE", "==", groupType));

		List<Map<String, Object>> group = getSimpleQuery(qs);
		if (group != null && !group.isEmpty()) {
			return group.get(0);
		}

		throw new IllegalArgumentException("Group " + groupId + " does not exist");
	}

	/**
	 * Counts the teams that {@link #getGroups} lists for the same search, for
	 * paging that list.
	 *
	 * @param searchTerm text to find in the team's id, or null or blank for every
	 *                   team
	 * @return how many teams match
	 */
	public Long getNumGroups(String searchTerm) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT, "SMSS_GROUP__ID", "numGroups"));
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "?like", searchTerm));
		}
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * The members of a custom group.
	 *
	 * @param groupId    the custom group
	 * @param searchTerm text matched against the member's id, name, username and
	 *                   email, or null
	 * @param limit      page size, or 0 or less for all
	 * @param offset     rows to skip
	 * @return the members, with the keys {@code userid}, {@code type},
	 *         {@code dateadded}, {@code enddate} when their membership ends or null
	 *         for never, {@code name}, {@code username} and {@code email}
	 */
	public List<Map<String, Object>> getGroupMembers(String groupId, String searchTerm, long limit, long offset) {
		if (!groupExists(groupId, "CUSTOM")) {
			throw new IllegalArgumentException("Group " + groupId + " with type custom does not exist");
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__USERID"));
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__TYPE"));
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__DATEADDED"));
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__ENDDATE"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__NAME"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__TYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__GROUPID", "==", groupId));
		qs.addRelation("CUSTOMGROUPASSIGNMENT__USERID", "SMSS_USER__ID", "inner.join");
		qs.addRelation("CUSTOMGROUPASSIGNMENT__TYPE", "SMSS_USER__TYPE", "inner.join");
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
		return getSimpleQuery(qs);
	}

	/**
	 * Counts the members of a custom team, for paging its member list. Only custom
	 * teams have members kept in SEMOSS. With no search, members whose user account
	 * no longer exists are counted too.
	 *
	 * @param groupId    the custom team
	 * @param searchTerm text to find in the member's id, name, username or email,
	 *                   or null or blank for every member
	 * @return how many members match
	 * @throws IllegalArgumentException when no custom team has the id
	 */
	public Long getNumMembersInGroup(String groupId, String searchTerm) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, "CUSTOM")) {
			throw new IllegalArgumentException("Group " + groupId + " with type custom does not exist");
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				"CUSTOMGROUPASSIGNMENT__USERID", "numUsers"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__GROUPID", "==", groupId));
		// The user table is joined only for a search, so without one every
		// assignment row of the group is counted
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			qs.addRelation("CUSTOMGROUPASSIGNMENT__USERID", "SMSS_USER__ID", "inner.join");
			qs.addRelation("CUSTOMGROUPASSIGNMENT__TYPE", "SMSS_USER__TYPE", "inner.join");
			OrQueryFilter or = new OrQueryFilter();
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", searchTerm));
			or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", searchTerm));
			qs.addExplicitFilter(or);
		}
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * The users who are not members of a custom group.
	 *
	 * @param groupId    the custom group
	 * @param searchTerm text matched against the user's id, name, username and
	 *                   email, or null
	 * @param limit      page size, or 0 or less for all
	 * @param offset     rows to skip
	 * @return the users, with the keys {@code id}, {@code type}, {@code name},
	 *         {@code username} and {@code email}
	 */
	public List<Map<String, Object>> getNonGroupMembers(String groupId, String searchTerm, long limit, long offset) {
		if (!groupExists(groupId, "CUSTOM")) {
			throw new IllegalArgumentException("Group " + groupId + " with type custom does not exist");
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		// Leave out each user whose id and type, joined into one value, match a
		// member row that has not ended, so another login with the same id, and
		// someone whose membership has ended, are still listed
		{
			SelectQueryStruct exisitngMembersQs = new SelectQueryStruct();
			exisitngMembersQs.addSelector(QueryFunctionSelector.makeConcat2ColumnsFunction(
					"CUSTOMGROUPASSIGNMENT__USERID", "CUSTOMGROUPASSIGNMENT__TYPE", "UUID"));
			exisitngMembersQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__GROUPID", "==", groupId));
			exisitngMembersQs.addExplicitFilter(getUnexpiredFilter("CUSTOMGROUPASSIGNMENT__ENDDATE"));

			// add the subqs to the main qs
			qs.addExplicitFilter(SimpleQueryFilter.makeQuerySelectorToSubQuery(
					QueryFunctionSelector.makeConcat2ColumnsFunction("SMSS_USER__ID", "SMSS_USER__TYPE", "UUID"), "!=",
					exisitngMembersQs));
		}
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
		return getSimpleQuery(qs);
	}

	/**
	 * Gives a team access to a project in admin mode, as a permission batch.
	 *
	 * @param user       the admin
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param projectId  the project
	 * @param permission the level's id; anything but 1, 2 or 3 is Read-Only
	 * @param endDate    when the access ends, or null
	 */
	public void addGroupProjectPermission(User user, String groupId, String groupType, String projectId, int permission,
			String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.add(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(AccessPermissionEnum.getLevelNameByIdOrReadOnly(permission), endDate))),
				PermissionBatchOptions.adminMode().keepingTeamType(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.SUBJECT_MISSING,
								"Group " + groupId + " with type " + groupType + " does not exist")
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								() -> "Group " + groupId + " already has access to project " + projectId
										+ " with permission = "
										+ AccessPermissionEnum.getLevelNameByIdOrReadOnly(
												groupProjectPermission(groupId, groupType, projectId)))
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"Error occurred adding the group permission"));
	}

	/**
	 * Changes a team's level, end date or both on a project in admin mode, as a
	 * permission batch, keeping what is not given. A change that gives no end date
	 * must give a level other than the one the team has.
	 *
	 * @param user       the admin
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param projectId  the project
	 * @param permission the level's id, or null to keep the one the team has;
	 *                   anything but 1, 2 or 3 is Read-Only
	 * @param endDate    when the access ends, an ISO date and time with a zone;
	 *                   blank removes the end date the team has, and null keeps it
	 */
	public void editGroupProjectPermission(User user, String groupId, String groupType, String projectId,
			Integer permission, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.change(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(levelName(permission), endDate))),
				PermissionBatchOptions.adminMode().keepingTeamType().rejectingSameLevel().keepingLevels()
						.keepingEndDates(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Group " + groupId + " does not currently have access to project " + projectId
										+ " to edit")
						.illegalArgument(PermissionProblem.ErrorCode.SAME_LEVEL,
								() -> "Group " + groupId + " already has permission level "
										+ AccessPermissionEnum.getLevelNameByIdOrReadOnly(
												groupProjectPermission(groupId, groupType, projectId))
										+ " to project " + projectId)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"Error occurred editing the group permission"));
	}

	/**
	 * Takes a team's access to a project away in admin mode, as a permission batch.
	 *
	 * @param user      the admin
	 * @param groupId   the team
	 * @param groupType the team's type
	 * @param projectId the project
	 */
	public void removeGroupProjectPermission(User user, String groupId, String groupType, String projectId) {
		PermissionBatchUtils
				.saveChangesNoCheckedException(user, PermissionTargetResource.project(projectId),
						List.of(PermissionChange.remove(PermissionSubject.ofTeam(groupId, groupType))),
						PermissionBatchOptions.adminMode().keepingTeamType(),
						new PermissionErrorRules()
								.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
										"Group " + groupId + " does not currently have access to project " + projectId
												+ " to remove")
								.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
										"Error occurred deleting the group permission"));
	}

	/**
	 * Lists the projects the team holds a grant on, with the grant's level and end
	 * date and the project's details, sorted by name, one page at a time. The
	 * search matches project id or name.
	 *
	 * @param groupId      the team's id
	 * @param groupType    the team's type
	 * @param searchTerm   text to find in the project's id or name, or null or
	 *                     blank for every project
	 * @param limit        the most projects to return, or 0 or less for all
	 * @param offset       how many projects to skip
	 * @param projectTypes keep only the projects of these types; null or empty for
	 *                     every type
	 * @return one map per project, with the team's grant and the project's details
	 * @throws IllegalArgumentException when the team does not exist
	 */
	public List<Map<String, Object>> getProjectsForGroup(String groupId, String groupType, String searchTerm,
			long limit, long offset, List<String> projectTypes) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " does not exist");
		}
		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		String groupProjectPermission = "GROUPPROJECTPERMISSION__";
		String projectPrefix = "PROJECT__";

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(groupProjectPermission + "ID")); // this is the group id
		qs.addSelector(new QueryColumnSelector(groupProjectPermission + "TYPE")); // this is the group type
		qs.addSelector(new QueryColumnSelector(groupProjectPermission + "PROJECTID"));
		qs.addSelector(new QueryColumnSelector(groupProjectPermission + "PERMISSION"));
		qs.addSelector(new QueryColumnSelector(groupProjectPermission + "ENDDATE"));
		// filter for the group being specified
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==", groupType));
		// project selectors
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "COST", "project_cost"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "GLOBAL", "project_global"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "DISCOVERABLE", "project_discoverable"));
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
		// back to the others
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				projectPrefix + "PROJECTNAME", "low_project_name"));

		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTID", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "TYPE", "==", projectTypes));
		}

		// join
		qs.addRelation(groupProjectPermission + "PROJECTID", projectPrefix + "PROJECTID", "inner.join");

		// add the sort
		qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));

		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return getSimpleQuery(qs);
	}

	/**
	 * Counts the projects the team holds a grant on, with the same search as
	 * getProjectsForGroup, for paging that list.
	 *
	 * @param groupId      the team's id
	 * @param groupType    the team's type
	 * @param searchTerm   text to find in the project's id or name, or null or
	 *                     blank for every project
	 * @param projectTypes keep only the projects of these types; null or empty for
	 *                     every type
	 * @return how many projects match
	 * @throws IllegalArgumentException when the team does not exist
	 */
	public Long getNumProjectsForGroup(String groupId, String groupType, String searchTerm, List<String> projectTypes) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " does not exist");
		}

		String groupProjectPermission = "GROUPPROJECTPERMISSION__";
		String projectPrefix = "PROJECT__";

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				groupProjectPermission + "PROJECTID", "numProjects"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==", groupType));

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();
		boolean hasProjectTypes = projectTypes != null && !projectTypes.isEmpty();

		// The project table is joined only when a search or a type filter needs it,
		// so without either every grant row of the team is counted
		if (hasSearchTerm || hasProjectTypes) {
			qs.addRelation(groupProjectPermission + "PROJECTID", projectPrefix + "PROJECTID", "inner.join");
		}

		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTID", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		if (hasProjectTypes) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "TYPE", "==", projectTypes));
		}

		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Lists the projects the team holds no grant on yet, so an admin can pick ones
	 * to add, sorted by name, one page at a time. The search matches project id or
	 * name.
	 *
	 * @param groupId      the team's id
	 * @param groupType    the team's type
	 * @param searchTerm   text to find in the project's id or name, or null or
	 *                     blank for every project
	 * @param limit        the most projects to return, or 0 or less for all
	 * @param offset       how many projects to skip
	 * @param projectTypes keep only the projects of these types; null or empty for
	 *                     every type
	 * @return one map per project, with its details; a project where the team's
	 *         access has ended is listed
	 * @throws IllegalArgumentException when the team does not exist
	 */
	public List<Map<String, Object>> getAvailableProjectsForGroup(String groupId, String groupType, String searchTerm,
			long limit, long offset, List<String> projectTypes) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " does not exist");
		}

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		String groupProjectPermission = "GROUPPROJECTPERMISSION__";
		String projectPrefix = "PROJECT__";

		SelectQueryStruct qs = new SelectQueryStruct();
		// project selectors
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "COST", "project_cost"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "GLOBAL", "project_global"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "DISCOVERABLE", "project_discoverable"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "CATALOGNAME", "project_catalog_name"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "CREATEDBY", "project_created_by"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "CREATEDBYTYPE", "project_created_by_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "DATECREATED", "project_date_created"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHED", "project_portal_published_date"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHEDUSER", "project_published_user"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHEDTYPE", "project_published_user_type"));
		qs.addSelector(new QueryColumnSelector(projectPrefix + "REACTORSCOMPILED", "project_reactors_compiled_date"));
		qs.addSelector(
				new QueryColumnSelector(projectPrefix + "REACTORSCOMPILEDUSER", "project_reactors_compiled_user"));
		qs.addSelector(
				new QueryColumnSelector(projectPrefix + "REACTORSCOMPILEDTYPE", "project_reactors_compiled_user_type"));
		// back to the others
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				projectPrefix + "PROJECTNAME", "low_project_name"));

		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTID", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "TYPE", "==", projectTypes));
		}

		// filter out projects that are already added
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			subQs.addSelector(new QueryColumnSelector(groupProjectPermission + "PROJECTID")); // this is the group id
			// filter for the group being specified
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "ID", "==", groupId));
			subQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(groupProjectPermission + "TYPE", "==", groupType));
			// a grant that has ended is no access, so its project can be added again
			subQs.addExplicitFilter(getUnexpiredFilter(groupProjectPermission + "ENDDATE"));
			// filter out from engine list
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(projectPrefix + "PROJECTID", "!=", subQs));
		}

		// add the sort
		qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));

		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return getSimpleQuery(qs);
	}

	/**
	 * Gives a team access to an engine in admin mode, as a permission batch.
	 *
	 * @param user       the admin
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param engineId   the engine
	 * @param permission the level's id; anything but 1, 2 or 3 is Read-Only
	 * @param endDate    when the access ends, or null
	 */
	public void addGroupEnginePermission(User user, String groupId, String groupType, String engineId, int permission,
			String endDate) {
		addGroupEnginePermission(user, groupId, groupType, engineId, permission, endDate, null);
	}

	/**
	 * Gives a team access to an engine in admin mode, as a permission batch, with a
	 * usage limit on a model.
	 *
	 * @param user       the admin
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param engineId   the engine
	 * @param permission the level's id; anything but 1, 2 or 3 is Read-Only
	 * @param endDate    when the access ends, or null
	 * @param usageLimit the team's limit on the model, or null for no limit defined
	 */
	public void addGroupEnginePermission(User user, String groupId, String groupType, String engineId, int permission,
			String endDate, ModelUsageLimit usageLimit) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.add(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(AccessPermissionEnum.getLevelNameByIdOrReadOnly(permission), endDate)
								.withUsageLimit(usageLimit))),
				PermissionBatchOptions.adminMode().keepingTeamType(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.SUBJECT_MISSING,
								"Group " + groupId + " with type " + groupType + " does not exist")
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								() -> "Group " + groupId + " already has access to engine " + engineId
										+ " with permission = "
										+ AccessPermissionEnum.getLevelNameByIdOrReadOnly(
												groupEnginePermission(groupId, groupType, engineId)))
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"Error occurred adding the group permission"));
	}

	/**
	 * Changes a team's level, end date or both on an engine in admin mode, as a
	 * permission batch, keeping what is not given. A change that gives no end date
	 * must give a level other than the one the team has.
	 *
	 * @param user       the admin
	 * @param groupId    the team
	 * @param groupType  the team's type
	 * @param engineId   the engine
	 * @param permission the level's id, or null to keep the one the team has;
	 *                   anything but 1, 2 or 3 is Read-Only
	 * @param endDate    when the access ends, an ISO date and time with a zone;
	 *                   blank removes the end date the team has, and null keeps it
	 */
	public void editGroupEnginePermission(User user, String groupId, String groupType, String engineId,
			Integer permission, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.change(PermissionSubject.ofTeam(groupId, groupType),
						new PermissionGrant(levelName(permission), endDate))),
				PermissionBatchOptions.adminMode().keepingTeamType().rejectingSameLevel().keepingLevels()
						.keepingModelLimits().keepingEndDates(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Group " + groupId + " does not currently have access to engine " + engineId
										+ " to edit")
						.illegalArgument(PermissionProblem.ErrorCode.SAME_LEVEL,
								() -> "Group " + groupId + " already has permission level "
										+ AccessPermissionEnum.getLevelNameByIdOrReadOnly(
												groupEnginePermission(groupId, groupType, engineId))
										+ " to engine " + engineId)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"Error occurred editing the group permission"));
	}

	/**
	 * Takes a team's access to an engine away in admin mode, as a permission batch.
	 *
	 * @param user      the admin
	 * @param groupId   the team
	 * @param groupType the team's type
	 * @param engineId  the engine
	 */
	public void removeGroupEnginePermission(User user, String groupId, String groupType, String engineId) {
		PermissionBatchUtils
				.saveChangesNoCheckedException(user, PermissionTargetResource.engine(engineId),
						List.of(PermissionChange.remove(PermissionSubject.ofTeam(groupId, groupType))),
						PermissionBatchOptions.adminMode().keepingTeamType(),
						new PermissionErrorRules()
								.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
										"Group " + groupId + " does not currently have access to engine " + engineId
												+ " to remove")
								.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
										"Error occurred deleting the group permission"));
	}

	/**
	 * Lists the engines the team holds a grant on, with the grant's level and end
	 * date and the engine's details, sorted by name, one page at a time. The search
	 * matches engine id or name.
	 *
	 * @param groupId    the team's id
	 * @param groupType  the team's type
	 * @param searchTerm text to find in the engine's id or name, or null or blank
	 *                   for every engine
	 * @param limit      the most engines to return, or 0 or less for all
	 * @param offset     how many engines to skip
	 * @return one map per engine, with the team's grant and the engine's details
	 * @throws IllegalArgumentException when the team does not exist
	 */
	public List<Map<String, Object>> getEnginesForGroup(String groupId, String groupType, String searchTerm, long limit,
			long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " does not exist");
		}

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		String groupEnginePermission = "GROUPENGINEPERMISSION__";
		String enginePrefix = "ENGINE__";

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(groupEnginePermission + "ID")); // this is the group id
		qs.addSelector(new QueryColumnSelector(groupEnginePermission + "TYPE")); // this is the group type
		qs.addSelector(new QueryColumnSelector(groupEnginePermission + "ENGINEID"));
		qs.addSelector(new QueryColumnSelector(groupEnginePermission + "PERMISSION"));
		qs.addSelector(new QueryColumnSelector(groupEnginePermission + "ENDDATE"));
		// filter for the group being specified
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupEnginePermission + "ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupEnginePermission + "TYPE", "==", groupType));
		// engine selectors
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINESUBTYPE", "engine_subtype"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "COST", "engine_cost"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "DISCOVERABLE", "engine_discoverable"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "GLOBAL", "engine_global"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "CREATEDBY", "engine_created_by"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "CREATEDBYTYPE", "engine_created_by_type"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "DATECREATED", "engine_date_created"));
		// back to the others
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				enginePrefix + "ENGINENAME", "low_engine_name"));

		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(enginePrefix + "ENGINEID", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(enginePrefix + "ENGINENAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}

		// join
		qs.addRelation(groupEnginePermission + "ENGINEID", enginePrefix + "ENGINEID", "inner.join");

		// add the sort
		qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));

		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return getSimpleQuery(qs);
	}

	/**
	 * Counts the engines the team holds a grant on, with the same search as
	 * getEnginesForGroup, for paging that list.
	 *
	 * @param groupId    the team's id
	 * @param groupType  the team's type
	 * @param searchTerm text to find in the engine's id or name, or null or blank
	 *                   for every engine
	 * @return how many engines match
	 * @throws IllegalArgumentException when the team does not exist
	 */
	public Long getNumEnginesForGroup(String groupId, String groupType, String searchTerm) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " does not exist");
		}

		String groupEnginePermission = "GROUPENGINEPERMISSION__";
		String enginePrefix = "ENGINE__";

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.COUNT,
				groupEnginePermission + "ENGINEID", "numEngines"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupEnginePermission + "ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupEnginePermission + "TYPE", "==", groupType));

		// The engine table is joined only for a search, so without one every grant
		// row of the team is counted
		if (searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty()) {
			qs.addRelation(groupEnginePermission + "ENGINEID", enginePrefix + "ENGINEID", "inner.join");

			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(enginePrefix + "ENGINEID", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(enginePrefix + "ENGINENAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Lists the engines the team holds no grant on yet, so an admin can pick ones
	 * to add, sorted by name, one page at a time. The search matches engine id or
	 * name.
	 *
	 * @param groupId    the team's id
	 * @param groupType  the team's type
	 * @param searchTerm text to find in the engine's id or name, or null or blank
	 *                   for every engine
	 * @param limit      the most engines to return, or 0 or less for all
	 * @param offset     how many engines to skip
	 * @return one map per engine, with its details; an engine where the team's
	 *         access has ended is listed
	 * @throws IllegalArgumentException when the team does not exist
	 */
	public List<Map<String, Object>> getAvailableEnginesForGroup(String groupId, String groupType, String searchTerm,
			long limit, long offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!groupExists(groupId, groupType)) {
			throw new IllegalArgumentException("Group " + groupId + " with type " + groupType + " does not exist");
		}

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		String groupEnginePermission = "GROUPENGINEPERMISSION__";
		String enginePrefix = "ENGINE__";

		SelectQueryStruct qs = new SelectQueryStruct();
		// engine selectors
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "ENGINESUBTYPE", "engine_subtype"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "COST", "engine_cost"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "DISCOVERABLE", "engine_discoverable"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "GLOBAL", "engine_global"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "CREATEDBY", "engine_created_by"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "CREATEDBYTYPE", "engine_created_by_type"));
		qs.addSelector(new QueryColumnSelector(enginePrefix + "DATECREATED", "engine_date_created"));
		// back to the others
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER,
				enginePrefix + "ENGINENAME", "low_engine_name"));

		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(enginePrefix + "ENGINEID", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(enginePrefix + "ENGINENAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}

		// filter out engines that are already added
		{
			SelectQueryStruct subQs = new SelectQueryStruct();
			subQs.addSelector(new QueryColumnSelector(groupEnginePermission + "ENGINEID")); // this is the group id
			// filter for the group being specified
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(groupEnginePermission + "ID", "==", groupId));
			subQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(groupEnginePermission + "TYPE", "==", groupType));
			// a grant that has ended is no access, so its engine can be added again
			subQs.addExplicitFilter(getUnexpiredFilter(groupEnginePermission + "ENDDATE"));
			// filter out from engine list
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(enginePrefix + "ENGINEID", "!=", subQs));
		}

		// add the sort
		qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));

		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}
		return getSimpleQuery(qs);
	}

	/**
	 * Lists the ids of the custom teams the login belongs to, by its id and login
	 * type, leaving out memberships that have ended.
	 *
	 * @param accessToken the login
	 * @return the ids of its custom teams; empty when they cannot be read
	 */
	public static List<String> getUserCustomGroups(AccessToken accessToken) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<String> groups = new ArrayList<>();
		SelectQueryStruct qs = CurrentPermissionLevel.currentMembershipsQuery(accessToken.getId(),
				accessToken.getProvider().getLabel());
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object[] values = wrapper.next().getValues();
				if (values != null) {
					groups.add((String) values[0]);
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve user custom groups.", e);
		}
		return groups;
	}

	/////////////////////////////////////////////////////

	/*
	 * Useful methods as utility
	 */

	/**
	 * The name of the level an edit of a team's access gives.
	 *
	 * @param permission the level's id, or null for an edit that keeps the level
	 * @return the level's name, Read-Only for an id that is not a level, or null
	 *         when no level is given
	 */
	private static String levelName(Integer permission) {
		return permission == null ? null : AccessPermissionEnum.getLevelNameByIdOrReadOnly(permission.intValue());
	}

	/**
	 * Whether the login with this id and type is assigned to the custom team,
	 * whatever the assignment's end date.
	 *
	 * @param groupId  the custom team
	 * @param userId   the login's id
	 * @param userType the login's type
	 * @return whether the login is assigned to the team; false also when the check
	 *         fails
	 */
	public boolean userInCustomGroup(String groupId, String userId, String userType) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__GROUPID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__GROUPID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__USERID", "==", userId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__TYPE", "==", userType));

		boolean inGroup = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			inGroup = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user belongs to the custom group.", e);
		}

		return inGroup;
	}

	/**
	 * Whether a team with this id and type exists.
	 *
	 * @param groupId   the team's id
	 * @param groupType the team's type
	 * @return whether the team exists; false also when the check fails
	 */

	public boolean groupExists(String groupId, String groupType) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__TYPE", "==", groupType));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the group exists.", e);
		}

		return exists;
	}

	/**
	 * Whether a custom team with this id exists.
	 *
	 * @param groupId the team's id
	 * @return whether a custom team has the id; false also when the check fails
	 */

	public boolean isCustomGroup(String groupId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_GROUP__ID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_GROUP__TYPE", "==", "CUSTOM"));

		boolean customGroup = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			customGroup = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the group is custom.", e);
		}

		return customGroup;
	}

	/**
	 * Whether a user with this id and login type exists.
	 *
	 * @param userId   the user's id
	 * @param userType the user's login type
	 * @return whether the user exists; false also when the check fails
	 */
	public boolean userExists(String userId, String userType) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", userId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", userType));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user exists.", e);
		}

		return exists;
	}

	/**
	 * The level id of the team's grant on the project, whatever its end date, or -1
	 * when the team has no grant there.
	 *
	 * @param groupId   the team's id
	 * @param groupType the team's type
	 * @param projectId the project
	 * @return the level's id, or -1 when the team has no grant or it cannot be read
	 */
	public int groupProjectPermission(String groupId, String groupType, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__TYPE", "==", groupType));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__PROJECTID", "==", projectId));
		int permission = -1;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				permission = ((Number) wrapper.next().getValues()[0]).intValue();
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the group permission for the project.", e);
		}

		return permission;
	}

	/**
	 * The level id of the team's grant on the engine, whatever its end date, or -1
	 * when the team has no grant there.
	 *
	 * @param groupId   the team's id
	 * @param groupType the team's type
	 * @param engineId  the engine
	 * @return the level's id, or -1 when the team has no grant or it cannot be read
	 */
	public int groupEnginePermission(String groupId, String groupType, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__TYPE", "==", groupType));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ENGINEID", "==", engineId));
		int permission = -1;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				permission = ((Number) wrapper.next().getValues()[0]).intValue();
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the group permission for the engine.", e);
		}

		return permission;
	}

}
