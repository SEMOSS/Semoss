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
import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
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
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

class SecurityUserInsightUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityUserInsightUtils.class);

	/**
	 * Get the name of the level the user has on an insight: OWNER when they own its
	 * project on a grant of their own, else the level of their own grant on the
	 * insight, else READ_ONLY when the insight is public. Team grants are not
	 * counted.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return OWNER, EDIT or READ_ONLY, or null when the user has no grant of their
	 *         own and the insight is not public
	 */
	public static String getActualUserInsightPermission(User user, String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		// if user is owner
		// they can do whatever they want
		if (SecurityUserProjectUtils.userIsOwner(user, projectId)) {
			return AccessPermissionEnum.OWNER.getLevelName();
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
		String userPermission = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null && val instanceof Number) {
					userPermission = AccessPermissionEnum.getLevelNameByIdOrReadOnly(((Number) val).intValue());
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the user's effective insight permission.", e);
		}
		if (userPermission != null) {
			return userPermission;
		}

		// A public insight the user holds no grant on is Read-Only
		if (SecurityInsightUtils.insightIsGlobal(projectId, insightId)) {
			return AccessPermissionEnum.READ_ONLY.getLevelName();
		}

		return null;
	}

	/**
	 * Whether one of the user's logins holds a grant of any level on the insight
	 * that has not ended. Owning the project, a team's grant and the insight being
	 * public are not looked at here;
	 * {@link SecurityInsightUtils#userCanViewInsight} counts them.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the user holds a grant of their own on the insight; false as
	 *         well when the lookup fails
	 */
	public static boolean userCanViewInsight(User user, String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));

		boolean canView = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			// do not care if owner/edit/read
			canView = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user can view insight.", e);
		}

		return canView;
	}

	/**
	 * Whether one of the user's logins is an editor or an owner of the insight on a
	 * grant that has not ended. Owning the project and a team's grant are not
	 * looked at here; {@link SecurityInsightUtils#userCanEditInsight} counts them.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the user can edit the insight on a grant of their own; false
	 *         as well when the lookup fails
	 */
	public static boolean userCanEditInsight(User user, String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));

		// Any one of the user's logins holding edit or owner is enough
		boolean canEdit = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val == null) {
					break;
				}
				int permission = ((Number) val).intValue();
				if (AccessPermissionEnum.canEdit(permission)) {
					canEdit = true;
					break;
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the user can edit insight.", e);
		}
		return canEdit;
	}

	/**
	 * Whether one of the user's logins is an owner of the insight on a grant that
	 * has not ended. Owning the project and a team's grant are not looked at here;
	 * {@link SecurityInsightUtils#userIsInsightOwner} counts them.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the user owns the insight on a grant of their own; false as
	 *         well when the lookup fails
	 */
	public static boolean userIsInsightOwner(User user, String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));

		// Any one of the user's logins holding OWNER makes the user an owner
		boolean isOwner = false;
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
			classLogger.error("Unable to verify whether the user owns the insight.", e);
		}
		return isOwner;
	}

	/**
	 * The highest level the user's own grants give on an insight, across all their
	 * logins, where an owner of its project counts as its owner. Team grants are
	 * not counted, and a user with no grant counts as Read-Only.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return the level's id; Read-Only when the user has no grant or the lookup
	 *         fails
	 */
	static int getMaxUserInsightPermission(User user, String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		// if user is owner of the app
		// they can do whatever they want
		if (SecurityUserProjectUtils.userIsOwner(user, projectId)) {
			// owner of project is owner of all the insights
			return AccessPermissionEnum.OWNER.getId();
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
		// Ascending ids put the highest level first, and a user with no grant counts
		// as Read-Only
		qs.addOrderBy(new QueryColumnOrderBySelector("USERINSIGHTPERMISSION__PERMISSION"));

		int maxPermission = AccessPermissionEnum.READ_ONLY.getId();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null) {
					maxPermission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the user's highest insight permission.", e);
		}
		return maxPermission;
	}

	/**
	 * Favorite or unfavorite an insight for each of the user's logins. The favorite
	 * is saved in USERINSIGHTPREFERENCE, apart from the user's permissions, so it
	 * gives no access to the insight.
	 *
	 * @param user       the user
	 * @param projectId  the insight's project
	 * @param insightId  the insight
	 * @param isFavorite true to favorite the insight, false to unfavorite it
	 * @throws IllegalAccessException when the project is not public and the user
	 *                                can neither edit the project nor view the
	 *                                insight
	 * @throws Exception              when the favorite cannot be saved
	 */
	public static void setInsightFavorite(User user, String projectId, String insightId, boolean isFavorite)
			throws Exception {
		if (!SecurityProjectUtils.projectIsGlobal(projectId)
				&& !SecurityUserProjectUtils.userCanEditProject(user, projectId)
				&& !SecurityUserInsightUtils.userCanViewInsight(user, projectId, insightId)) {
			throw new IllegalAccessException("The user doesn't have the permission to modify this insight");
		}
		setUserPreference(user, "USERINSIGHTPREFERENCE",
				List.of(Pair.with("PROJECTID", projectId), Pair.with("INSIGHTID", insightId)), "FAVORITE", isFavorite);
	}

	/**
	 * Show or hide an insight in the user's lists, for each of their logins. The
	 * visibility is saved in USERINSIGHTPREFERENCE, apart from the user's
	 * permissions, and changes only this insight.
	 *
	 * @param user       the user
	 * @param projectId  the insight's project
	 * @param insightId  the insight
	 * @param visibility true to show the insight, false to hide it
	 * @throws IllegalAccessException when the user cannot view the insight
	 * @throws Exception              when the visibility cannot be saved
	 */
	public static void setInsightVisibility(User user, String projectId, String insightId, boolean visibility)
			throws Exception {
		if (!SecurityInsightUtils.userCanViewInsight(user, projectId, insightId)) {
			throw new IllegalAccessException("The user doesn't have the permission to modify this insight");
		}
		setUserPreference(user, "USERINSIGHTPREFERENCE",
				List.of(Pair.with("PROJECTID", projectId), Pair.with("INSIGHTID", insightId)), "VISIBILITY",
				visibility);
	}

	/*
	 * Query for insight users
	 */

	/**
	 * Lists the people an insight is shared with directly, owners first, then
	 * editors, then read-only users. Grants that have ended are listed too.
	 *
	 * @param user       the signed in user, who needs to be able to view the
	 *                   insight
	 * @param projectId  the project that holds the insight
	 * @param insightId  the insight
	 * @param searchTerm keep only the people whose id, name, username or email
	 *                   contains this text; null or blank for everyone
	 * @param permission keep only the grants of this level, by name, where an
	 *                   unknown name counts as Read-Only; null or blank for every
	 *                   level
	 * @param limit      the most people to return; 0 or less for no limit
	 * @param offset     how many people to skip; 0 or less for none
	 * @return one map per grant, with the login's {@code id}, {@code type}, {@code
	 *         name} and {@code email}, and the {@code permission} name
	 * @throws IllegalAccessException when the user cannot view the insight
	 */
	public static List<Map<String, Object>> getInsightUsers(User user, String projectId, String insightId,
			String searchTerm, String permission, long limit, long offset) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityInsightUtils.userCanViewInsight(user, projectId, insightId)) {
			throw new IllegalAccessException("The user does not have access to view this insight");
		}
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "id"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "type"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME", "name"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "permission"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		addInsightUserSearch(qs, searchTerm);
		if (hasPermission) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "==",
					AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission)));
		}
		// Joined to SMSS_USER for each login's own grant, and to PERMISSION for the
		// level's name
		qs.addRelation("SMSS_USER", "USERINSIGHTPERMISSION", "inner.join");
		qs.addRelation("USERINSIGHTPERMISSION", "PERMISSION", "inner.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		// Owners first, then editors, then read-only users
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
	 * Counts the people an insight is shared with directly, for paging
	 * {@link #getInsightUsers}: the same search and level keep the same people.
	 * Grants that have ended are counted too.
	 *
	 * @param user       the signed in user, who needs to be able to view the
	 *                   insight
	 * @param projectId  the project that holds the insight
	 * @param insightId  the insight
	 * @param searchTerm count only the people whose id, name, username or email
	 *                   contains this text; null or blank for everyone
	 * @param permission count only the grants of this level, by name, where an
	 *                   unknown name counts as Read-Only; null or blank for every
	 *                   level
	 * @return the number of grants that match
	 * @throws IllegalAccessException when the user cannot view the insight
	 */
	public static long getInsightUsersCount(User user, String projectId, String insightId, String searchTerm,
			String permission) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityInsightUtils.userCanViewInsight(user, projectId, insightId)) {
			throw new IllegalAccessException("The user does not have access to view this insight");
		}
		boolean hasPermission = permission != null && !(permission = permission.trim()).isEmpty();
		SelectQueryStruct qs = new SelectQueryStruct();
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("SMSS_USER__ID"));
		qs.addSelector(fSelector);
		// the list's own search, so the count is of the people the list shows
		addInsightUserSearch(qs, searchTerm);
		if (hasPermission) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "==",
					AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission)));
		}
		qs.addRelation("SMSS_USER", "USERINSIGHTPERMISSION", "inner.join");
		qs.addRelation("USERINSIGHTPERMISSION", "PERMISSION", "inner.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Keeps only the people a search finds, in a query of the people an insight is
	 * shared with. The lists and their counts all search through it, so a total is
	 * always of the people its list shows.
	 *
	 * @param qs         the query, which joins {@code USERINSIGHTPERMISSION} to
	 *                   {@code SMSS_USER}
	 * @param searchTerm text to find in the person's id, name, username or email;
	 *                   null or blank adds no filter
	 */
	static void addInsightUserSearch(SelectQueryStruct qs, String searchTerm) {
		String search = ValueUtils.trimToNull(searchTerm);
		if (search == null) {
			return;
		}
		OrQueryFilter or = new OrQueryFilter();
		or.addFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__USERID", "?like", search));
		or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__NAME", "?like", search));
		or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__USERNAME", "?like", search));
		or.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "?like", search));
		qs.addExplicitFilter(or);
	}

	/**
	 * Deletes an insight's rows from the security database: the insight, the
	 * people's grants on it, preferences, metadata and frames. It checks no one's
	 * access, so the caller does. A failure of the database is logged and the next
	 * rows are still deleted.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight to delete
	 */
	static void deleteInsight(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String[] deleteQueries = new String[] { "DELETE FROM INSIGHT WHERE INSIGHTID =? AND PROJECTID=?",
				"DELETE FROM USERINSIGHTPERMISSION WHERE INSIGHTID =? AND PROJECTID=?",
				"DELETE FROM USERINSIGHTPREFERENCE WHERE INSIGHTID =? AND PROJECTID=?",
				"DELETE FROM INSIGHTMETA WHERE INSIGHTID =? AND PROJECTID=?",
				"DELETE FROM INSIGHTFRAMES WHERE INSIGHTID =? AND PROJECTID=?", };

		for (String dQuery : deleteQueries) {
			try {
				QueryExecutionUtility.executeUpdate(securityDb, dQuery, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, insightId);
					ps.setString(parameterIndex++, projectId);
				});
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Unable to delete insight.", e);
			}

		}
		// The platform reads a project for anyone who can open one of its insights,
		// so the cached access is read again
		AccessChangeVersion.markChanged();
	}

}
