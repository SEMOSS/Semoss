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

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.InsightAdministrator;
import prerna.project.api.IProject;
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
import prerna.usertracking.UserTrackingUtils;
import prerna.util.AssetUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.git.GitDestroyer;
import prerna.util.git.GitPushUtils;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.GitUtils;

class SecurityUserInsightUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityUserInsightUtils.class);

	/**
	 * Every table of the security database that holds rows about one insight, by
	 * its {@code PROJECTID} and {@code INSIGHTID}: the insight, the grants people
	 * and teams have on it, the requests for access to it, people's own settings,
	 * its metadata and its frames. Deleting an insight clears its rows in all of
	 * them.
	 */
	static final List<String> INSIGHT_TABLES = List.of("INSIGHT", "USERINSIGHTPERMISSION", "GROUPINSIGHTPERMISSION",
			"INSIGHTACCESSREQUEST", "USERINSIGHTPREFERENCE", "INSIGHTMETA", "INSIGHTFRAMES");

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
				&& !SecurityProjectUtils.userCanEditProject(user, projectId)
				&& !SecurityInsightUtils.userCanViewInsight(user, projectId, insightId)) {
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
	 * Deletes insights with everything the platform keeps about them: the project's
	 * insights database, their folders and git history, the security database, the
	 * usage records and cloud storage. Each delete is recorded in the audit trail.
	 * It checks no one's access, so {@link SecurityInsightUtils#deleteInsights}
	 * does for a user and {@link SecurityAdminUtils#deleteProjectInsights} for an
	 * admin.
	 *
	 * <p>
	 * Nothing is deleted when one of the ids is not an insight of the project. A
	 * step that fails on the files or in git is logged and the others still run.
	 * </p>
	 *
	 * @param user       the user who deletes them, whom the git commits and the
	 *                   audit trail name
	 * @param projectId  the project that holds the insights
	 * @param insightIds the insights to delete
	 * @throws IllegalArgumentException when an id is not an insight of the project,
	 *                                  or the security database cannot delete them
	 */
	static void deleteInsights(User user, String projectId, List<String> insightIds) {
		if (insightIds.isEmpty()) {
			return;
		}
		// An owner of the project may edit any insight of it, so the permission check
		// does not say that the insight exists
		Map<String, String> insightNames = new HashMap<>();
		for (String insightId : insightIds) {
			if (!SecurityInsightUtils.insightExists(projectId, insightId)) {
				throw new IllegalArgumentException("Insight " + insightId + " does not exist in project " + projectId);
			}
			// Read for the audit trail while the insight is still there
			insightNames.put(insightId, SecurityInsightUtils.getInsightAliasForId(projectId, insightId));
		}

		IProject project = Utility.getProject(projectId);
		String versionFolder = AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId);
		// All the folders are checked before the first delete
		List<File> insightFolders = new ArrayList<>();
		for (String insightId : insightIds) {
			insightFolders.add(new File(Utility.childPath(versionFolder, insightId, "insight id")));
		}
		ClusterUtil.pullProjectFolder(project, versionFolder);

		new InsightAdministrator(project.getInsightDatabase()).dropInsight(insightIds);
		for (File insightFolder : insightFolders) {
			deleteInsightFolder(user, versionFolder, insightFolder);
		}
		pushToGitRemotes(user, project, versionFolder);

		deleteInsightRows(projectId, insightIds);
		for (String insightId : insightIds) {
			UserTrackingUtils.deleteInsight(projectId, insightId);
			UserAuditTrailUtils.recordInsightLifecycle(user, AuditEventType.INSIGHT_DELETE, projectId, insightId,
					insightNames.get(insightId), null);
		}
		ClusterUtil.pushProjectFolder(project, versionFolder);
	}

	/**
	 * Deletes an insight's folder from the project's version folder, and commits
	 * that to the project's git repository.
	 */
	private static void deleteInsightFolder(User user, String versionFolder, File insightFolder) {
		if (!insightFolder.exists()) {
			return;
		}
		// The folder is named after the insight
		String insightId = insightFolder.getName();
		try {
			GitDestroyer.removeSpecificFiles(versionFolder, true, List.of(insightId));
			String message = GitUtils.getDateMessage("Deleted insight '" + insightId + "' on");
			if (user == null) {
				GitRepoUtils.commitAddedFiles(versionFolder, message);
			} else {
				GitRepoUtils.commitAddedFiles(versionFolder, message, user);
			}
		} catch (RuntimeException e) {
			classLogger.error("Failed to remove the folder of insight {} from git in {}",
					Utility.cleanLogString(insightId), versionFolder, e);
		}
		// git removes only the files it tracks, so what is left is deleted here
		try {
			FileUtils.deleteDirectory(insightFolder);
		} catch (IOException e) {
			classLogger.error("Failed to delete the folder {}", Utility.cleanLogString(insightFolder.getPath()), e);
		}
	}

	/**
	 * Pushes the project's repository to its remotes, when the user is signed in to
	 * the project's git provider.
	 */
	private static void pushToGitRemotes(User user, IProject project, String versionFolder) {
		AuthProvider gitProvider = project.getGitProvider();
		AccessToken login = user == null || gitProvider == null ? null : user.getAccessToken(gitProvider);
		if (login == null) {
			return;
		}
		try {
			for (Map<String, String> remote : GitRepoUtils.listConfigRemotes(versionFolder)) {
				GitPushUtils.push(versionFolder, remote.get("url"), null, login.getAccess_token(), gitProvider, 1);
			}
		} catch (RuntimeException e) {
			classLogger.error("Failed to push the deleted insights of project {} to its git remotes",
					Utility.cleanLogString(project.getProjectId()), e);
		}
	}

	/**
	 * Deletes insights' rows from every table of {@link #INSIGHT_TABLES}, in one
	 * transaction. It checks no one's access, so the caller does.
	 *
	 * @param projectId  the project that holds the insights
	 * @param insightIds the insights to delete
	 * @throws IllegalArgumentException when the rows cannot be deleted, in which
	 *                                  case all of them are kept
	 */
	static void deleteInsightRows(String projectId, List<String> insightIds) {
		try {
			QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
				for (String table : INSIGHT_TABLES) {
					// The ids are bound as parameters, so their text never becomes part of the SQL
					QueryExecutionUtility.executeBatch(connection,
							"DELETE FROM " + table + " WHERE INSIGHTID=? AND PROJECTID=?", insightIds,
							(statement, insightId) -> {
								statement.setString(1, insightId);
								statement.setString(2, projectId);
							});
				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalArgumentException("Unable to delete the insights from the security database", e);
		}
		// The insights and the grants on them are gone, and the platform reads a
		// project for anyone who can open one of its insights, so the cached access is
		// read again
		AccessChangeVersion.markChanged();
	}

}
