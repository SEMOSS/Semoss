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

import java.io.IOException;
import java.sql.PreparedStatement;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.PermissionBatch;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.date.SemossDate;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.Insight;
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
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.lexer.LexerException;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.parser.ParserException;
import prerna.util.Constants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;

public class SecurityInsightUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityInsightUtils.class);

	private static final String INSUFFICIENT_PRIVILEGES = "Insufficient privileges to modify this insight's permissions.";
	private static final String NOT_HIGH_ENOUGH = "The user doesn't have the high enough permissions to modify this users insight permission.";
	private static final String CANNOT_GIVE_OWNER = "Cannot give owner level access to this insight since you are not currently an owner.";
	private static final String PROJECT_INSUFFICIENT_PRIVILEGES = "Insufficient privileges to modify this project's permissions.";
	private static final String NO_ACCESS = "Attempting to modify user permission for a user who does not currently have access to the insight";

	/**
	 * Returns an insight built from the pixel recipe saved in the security
	 * database. An insight with no recipe there is loaded from its project.
	 *
	 * @param projectId the id of the project that holds the insight
	 * @param insightId the id of the insight
	 * @return the insight
	 * @throws IllegalArgumentException when the security database has no such
	 *                                  insight, the insight was saved in the
	 *                                  retired playsheet format, or it cannot be
	 *                                  read
	 */
	public static Insight getInsight(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__RECIPE"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEMINUTES"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHECRON"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEENCRYPT"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));

		Insight insight = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				IHeadersDataRow dataRow = wrapper.next();
				Object[] values = dataRow.getValues();

				int index = 0;
				String thisProjectId = values[index++] + "";
				String thisInsightId = values[index++] + "";
				String thisInsightName = values[index++] + "";
				String pixelRecipe = (String) values[index++];

				IProject project = Utility.getProject(projectId);

				// With no recipe saved here, or the text null, the insight is read from its
				// project's insights database
				if (pixelRecipe == null || pixelRecipe.isEmpty() || pixelRecipe.equals("null")) {
					Vector<Insight> legacyGetInsightReturn = project.getInsight(insightId);
					if (legacyGetInsightReturn == null || legacyGetInsightReturn.isEmpty()) {
						throw new IllegalArgumentException("Could not find insight with given insight id");
					}
					insight = legacyGetInsightReturn.get(0);
				} else {
					boolean cacheable = (boolean) values[index++];
					Integer cacheMinutes = (Integer) values[index++];
					if (cacheMinutes == null) {
						cacheMinutes = -1;
					}
					String cacheCron = (String) values[index++];
					Boolean cacheEncrypt = (Boolean) values[index++];
					if (cacheEncrypt == null) {
						cacheEncrypt = false;
					}

					// The recipe is a JSON list of pixel strings, each split into its single steps
					List<String> pixel = securityGson.fromJson(pixelRecipe, List.class);
					int pixelSize = pixel.size();

					List<String> pixelList = new ArrayList<>(pixelSize);
					for (int i = 0; i < pixelSize; i++) {
						String pixelString = pixel.get(i).toString();
						List<String> breakdown;
						try {
							breakdown = PixelUtility.parsePixel(pixelString);
							pixelList.addAll(breakdown);
						} catch (ParserException | LexerException | IOException e) {
							classLogger.error("Unable to retrieve insight.", e);
							throw new IllegalArgumentException("Error occurred parsing the pixel expression");
						}
					}

					Insight in = new Insight(projectId, project.getProjectName(), insightId, cacheable, cacheMinutes,
							cacheCron, cacheEncrypt, pixel.size());
					in.setInsightName(thisInsightName);
					in.setPixelRecipe(pixelList);
					insight = in;
				}
			} else {
				throw new IllegalArgumentException("Could not find insight with given insight id");
			}
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to retrieve insight {} in project {}", insightId, projectId, e);
			throw new IllegalArgumentException("Unable to retrieve the insight", e);
		}
		return insight;
	}

	/**
	 * Finds the insight of a project that has a name, compared without case, such
	 * as before saving another insight under it.
	 *
	 * @param projectId   the project to look in
	 * @param insightName the insight name to look for
	 * @return the id of the insight with the name, or null when no insight of the
	 *         project has it or the lookup fails
	 */
	public static String insightNameExists(String projectId, String insightName) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction(QueryFunctionHelper.LOWER);
		fun.addInnerSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME"));
		fun.setAlias("low_name");
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(fun, "==", insightName.toLowerCase(), PixelDataType.CONST_STRING));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));

		String insightId = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				insightId = wrapper.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the insight name exists.", e);
		}

		return insightId;
	}

	/**
	 * Reads the schema name saved for an insight, which is unique within its
	 * project.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return the schema name, or null when the insight has none, does not exist or
	 *         cannot be read
	 */
	public static String getInsightSchemaName(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__SCHEMANAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));

		String schemaName = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				schemaName = (String) wrapper.next().getValues()[0];
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve insight schema name.", e);
		}

		return schemaName;
	}

	/**
	 * Makes a schema name for an insight that no other insight of its project has,
	 * compared without case. Spaces become underscores, any other character that is
	 * not a letter, digit or underscore is removed, and {@code _1}, {@code _2} and
	 * so on is added while the name is taken.
	 *
	 * @param projectId  the project that holds the insight
	 * @param schemaName the name to start from, such as the insight's name, or null
	 * @return the unique schema name, or null when no name is given
	 * @throws IllegalArgumentException when the names in use cannot be read
	 */
	public static String makeInsightSchemaNameUnique(String projectId, String schemaName) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// first clean up
		if (schemaName == null) {
			return null;
		}
		// replace all spaces to underscore
		schemaName = schemaName.replaceAll("\\s+", "_");
		// replace all nonalphanumeric
		schemaName = schemaName.replaceAll("[^a-zA-Z0-9_]", "");

		// Appends _1, _2 and so on until no insight of the project has the name,
		// compared without case
		String testSchemaName = schemaName;
		int counter = 1;
		String uniqueSchemaName = null;
		do {
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("INSIGHT__SCHEMANAME"));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
			QueryFunctionSelector fun = new QueryFunctionSelector();
			fun.setFunction(QueryFunctionHelper.LOWER);
			fun.addInnerSelector(new QueryColumnSelector("INSIGHT__SCHEMANAME"));
			fun.setAlias("low_name");
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(fun, "==", testSchemaName.toLowerCase(),
					PixelDataType.CONST_STRING));

			try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
				if (!wrapper.hasNext()) {
					uniqueSchemaName = testSchemaName;
				} else {
					// this schema name already exists and we want it to be unique within a project
					// so lets try to edit it
					testSchemaName = schemaName + "_" + (counter++);
				}
			} catch (Exception e) {
				// Without the names in use no name is known to be free, so the search ends
				classLogger.error("Unable to generate a unique insight schema name.", e);
				throw new IllegalArgumentException("An error occurred making a unique schema name for the insight", e);
			}

		} while (uniqueSchemaName == null);
		return uniqueSchemaName;
	}

	/**
	 * Whether the security database has an insight with this id in the project.
	 *
	 * @param projectId the project to look in
	 * @param insightId the insight id to look for
	 * @return whether the project has the insight; false as well when the lookup
	 *         fails
	 */
	public static boolean insightExists(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Could not check whether insight {} exists in project {}",
					Utility.cleanLogString(insightId), Utility.cleanLogString(projectId), e);
		}
		return exists;
	}

	/**
	 * Whether another insight of the project has the name, compared without case,
	 * such as before renaming an insight.
	 *
	 * @param projectId     the project to look in
	 * @param insightName   the insight name to look for
	 * @param currInsightId the insight being named, which is left out of the search
	 * @return whether another insight has the name; false as well when the lookup
	 *         fails
	 */
	public static boolean insightNameExistsMinusId(String projectId, String insightName, String currInsightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction(QueryFunctionHelper.LOWER);
		fun.addInnerSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME"));
		fun.setAlias("low_name");
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(fun, "==", insightName.toLowerCase(), PixelDataType.CONST_STRING));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "!=", currInsightId));

		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Unable to verify whether the insight name already exists for another insight.", e);
		}

		return exists;
	}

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
		return SecurityUserInsightUtils.getActualUserInsightPermission(user, projectId, insightId);
	}

	/**
	 * Lists the ids of every insight on the server, across all projects.
	 *
	 * @return the insight ids
	 */
	public static List<String> getAllInsightIds() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Get the ids of insights the user has access to: those one of their logins or
	 * login provider teams holds a grant on, those in a project one of their logins
	 * holds a grant on, and the public ones when asked for. Without existing access
	 * each of these grant tests is turned around, and an insight is listed when any
	 * one of them finds no grant.
	 *
	 * @param user                  the user; their logins and login provider teams
	 *                              come from the session
	 * @param includeGlobal         whether to list the public insights of the
	 *                              projects that are public or that one of the
	 *                              user's logins holds a grant on
	 * @param includeExistingAccess true to list the insights a grant is found for,
	 *                              false to list those a grant is missing for
	 * @return the insight ids
	 */
	public static List<String> getUserInsightIdList(User user, boolean includeGlobal, boolean includeExistingAccess) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String insightPrefix = "INSIGHT__";
		String projectPrefix = "PROJECT__";
		String userInsightPermissionPrefix = "USERINSIGHTPERMISSION__";
		String userProjectPrefix = "PROJECTPERMISSION__";
		String projectPermissionPrefix = "PROJECTPERMISSION__";
		String groupProjectPermissionPrefix = "GROUPPROJECTPERMISSION__";
		String groupInsightPermissionPrefix = "GROUPINSIGHTPERMISSION__";

		// Without existing access, each grant test below turns into a NOT IN test, and
		// any one of them is enough to list an insight
		String existingAccessComparator = "==";
		if (!includeExistingAccess) {
			existingAccessComparator = "!=";
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "insight_id"));
		// add PROJECT relation
		qs.addRelation("PROJECT", "INSIGHT", "inner.join");

		// filters
		OrQueryFilter orFilter = new OrQueryFilter();

		if (includeGlobal) {
			// global insights that user has access to the projects
			SelectQueryStruct subQs = new SelectQueryStruct();
			// store the subqs
			orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "PROJECTID", "==", subQs));

			// build the subqs
			subQs.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID"));
			// insight global
			subQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(insightPrefix + "GLOBAL", "==", true, PixelDataType.BOOLEAN));

			// project access (or global)
			SelectQueryStruct subQs2 = new SelectQueryStruct();
			// store the subquery
			subQs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "PROJECTID", "==", subQs2));

			// build the subqs2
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
		{
			// insight access
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector(userInsightPermissionPrefix + "INSIGHTID", "INSIGHTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
			orFilter.addFilter(
					SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", existingAccessComparator, qs2));
		}
		{
			// project access
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector(projectPermissionPrefix + "PROJECTID", "PROJECTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			orFilter.addFilter(
					SimpleQueryFilter.makeColToSubQuery(insightPrefix + "PROJECTID", existingAccessComparator, qs2));
		}
		{
			// group insight access
			SelectQueryStruct qs3 = new SelectQueryStruct();
			qs3.addSelector(new QueryColumnSelector(groupInsightPermissionPrefix + "INSIGHTID", "INSIGHTID"));
			OrQueryFilter groupInsightOrFilters = new OrQueryFilter();
			OrQueryFilter groupProjectOrFilters = new OrQueryFilter();
			List<AuthProvider> logins = user.getLogins();
			for (AuthProvider login : logins) {
				if (user.getAccessToken(login).getUserGroups().isEmpty()) {
					continue;
				}
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermissionPrefix + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter1.addFilter(SimpleQueryFilter.makeColToValFilter(groupInsightPermissionPrefix + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupInsightOrFilters.addFilter(andFilter1);

				AndQueryFilter andFilter2 = new AndQueryFilter();
				andFilter2.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermissionPrefix + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter2.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermissionPrefix + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupProjectOrFilters.addFilter(andFilter2);
			}
			// With no provider groups, the subquery keeps only rows with no team type and
			// no team id
			if (!groupInsightOrFilters.isEmpty()) {
				qs3.addExplicitFilter(groupInsightOrFilters);
			} else {
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(
						SimpleQueryFilter.makeColToValFilter(groupInsightPermissionPrefix + "TYPE", "==", null));
				andFilter1.addFilter(
						SimpleQueryFilter.makeColToValFilter(groupInsightPermissionPrefix + "ID", "==", null));
				qs3.addExplicitFilter(andFilter1);
			}
			orFilter.addFilter(
					SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", existingAccessComparator, qs3));
		}
		{
			// group project permission
			SelectQueryStruct qs4 = new SelectQueryStruct();
			qs4.addSelector(new QueryColumnSelector(groupProjectPermissionPrefix + "PROJECTID", "PROJECTID"));
			OrQueryFilter groupProjectOrFilters = new OrQueryFilter();
			List<AuthProvider> logins = user.getLogins();
			for (AuthProvider login : logins) {
				if (user.getAccessToken(login).getUserGroups().isEmpty()) {
					continue;
				}
				AndQueryFilter andFilter = new AndQueryFilter();
				andFilter.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermissionPrefix + "TYPE", "==",
						user.getAccessToken(login).getUserGroupType()));
				andFilter.addFilter(SimpleQueryFilter.makeColToValFilter(groupProjectPermissionPrefix + "ID", "==",
						user.getAccessToken(login).getUserGroups()));
				groupProjectOrFilters.addFilter(andFilter);
			}
			if (!groupProjectOrFilters.isEmpty()) {
				qs4.addExplicitFilter(groupProjectOrFilters);
			} else {
				AndQueryFilter andFilter1 = new AndQueryFilter();
				andFilter1.addFilter(
						SimpleQueryFilter.makeColToValFilter(groupProjectPermissionPrefix + "TYPE", "==", null));
				andFilter1.addFilter(
						SimpleQueryFilter.makeColToValFilter(groupProjectPermissionPrefix + "ID", "==", null));
				qs4.addExplicitFilter(andFilter1);
			}
			orFilter.addFilter(
					SimpleQueryFilter.makeColToSubQuery(insightPrefix + "INSIGHTID", existingAccessComparator, qs4));
		}

		qs.addExplicitFilter(orFilter);

		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Get the insights of a project the user has edit access to: every insight for
	 * an owner of the project, or for an editor of it those they hold OWNER or EDIT
	 * on themselves.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @return one map per insight, sorted by name, with its details, and with the
	 *         level's name as {@code permission} for an editor of the project;
	 *         empty when the user cannot edit the project
	 */
	public static List<Map<String, Object>> getUserEditableInsights(User user, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		AccessPermissionEnum level = SecurityProjectUtils.getCurrentUserProjectLevel(user, projectId);
		if (level == null || level == AccessPermissionEnum.READ_ONLY) {
			return new ArrayList<>();
		}

		// you are either an owner or an editor
		if (level == AccessPermissionEnum.OWNER) {
			// you are the owner
			// you get all the insights
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "project_id"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "project_insight_id"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT", "exec_count"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON", "last_modified_on"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
			qs.addSelector(new QueryConstantSelector("OWNER"));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
			qs.addOrderBy(new QueryColumnOrderBySelector("INSIGHT__INSIGHTNAME"));
			return QueryExecutionUtility.flushRsToMap(securityDb, qs);
		} else {
			// you are an editor

			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "project_id"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "project_insight_id"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT", "exec_count"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON", "last_modified_on"));
			qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
			qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "permission"));
			// must have explicit access to the insight
			qs.addRelation("INSIGHT__INSIGHTID", "USERINSIGHTPERMISSION__INSIGHTID", "inner.join");
			qs.addRelation("USERINSIGHTPERMISSION", "PERMISSION", "inner.join");
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
			qs.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
			List<Integer> permissions = new ArrayList<>(
					List.of(AccessPermissionEnum.OWNER.getId(), AccessPermissionEnum.EDIT.getId()));
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PERMISSION", "==", permissions));
			qs.addOrderBy(new QueryColumnOrderBySelector("INSIGHT__INSIGHTNAME"));
			return QueryExecutionUtility.flushRsToMap(securityDb, qs);
		}
	}

	/**
	 * Get one login's own grant level on an insight: the grant with its id and its
	 * login type that has not ended.
	 *
	 * @param userId    the login's id
	 * @param userType  the login's type, such as {@code NATIVE}; null matches the
	 *                  id under any type
	 * @param projectId the insight's project
	 * @param insightId the insight
	 * @return the level's id, or null when the login holds no grant
	 */
	public static Integer getUserInsightPermission(String userId, String userType, String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getLoginGrantsFilter("USERINSIGHTPERMISSION", userId, userType));

		Integer permission = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null && val instanceof Number) {
					permission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve user insight permission.", e);
		}

		return permission;
	}

	/**
	 * Reads the level each login holds on an insight, from the grant with its id
	 * and its login type that has not ended.
	 *
	 * @param logins    the logins, each its id and its login type; a null type
	 *                  matches the id under any type
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @return each login's level id, for the logins with a grant
	 */
	public static Map<Pair<String, String>, Integer> getUserInsightPermissions(List<Pair<String, String>> logins,
			String projectId, String insightId) {
		try (IRawSelectWrapper wrapper = getUserInsightPermissionsWrapper(logins, projectId, insightId)) {
			return readLevelsOfLogins(logins, wrapper);
		} catch (Exception e) {
			classLogger.error("Unable to retrieve user insight permission.", e);
		}
		return new HashMap<>();
	}

	/**
	 * Reads the grants that some logins hold on an insight.
	 *
	 * @param logins    the logins, each its id and its login type; a null type
	 *                  matches the id under any type
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @return rows of USERID, TYPE and PERMISSION
	 * @throws Exception when the query fails
	 */
	public static IRawSelectWrapper getUserInsightPermissionsWrapper(List<Pair<String, String>> logins,
			String projectId, String insightId) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__USERID"));
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__TYPE"));
		qs.addSelector(new QueryColumnSelector("USERINSIGHTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(getLoginsGrantsFilter("USERINSIGHTPERMISSION", logins));
		IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		return wrapper;
	}

	/**
	 * Whether an insight is public, so that anyone can view it.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the insight is public; false as well when it does not exist
	 *         or the lookup fails
	 */
	public static boolean insightIsGlobal(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// String query = "SELECT DISTINCT INSIGHT.GLOBAL FROM INSIGHT "
		// + "WHERE ENGINEID='" + engineId + "' AND INSIGHTID='" + insightId + "' AND
		// INSIGHT.GLOBAL=TRUE";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb, query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("INSIGHT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		boolean global = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				// i already bound that global must be true
				global = true;
			}
		} catch (Exception e) {
			classLogger.error("Unable to determine whether the insight is global.", e);
		}
		return global;
	}

	/**
	 * Whether the user can view the insight: it is public, the user owns its
	 * project, or one of their logins or teams holds a grant on it.
	 *
	 * @param user      the signed in user
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the user can view the insight
	 */
	public static boolean userCanViewInsight(User user, String projectId, String insightId) {
		// insight is global
		return SecurityInsightUtils.insightIsGlobal(projectId, insightId)
				// if user is owner
				// they can do whatever they want
				|| SecurityProjectUtils.userIsOwner(user, projectId)
				// user can view
				|| SecurityUserInsightUtils.userCanViewInsight(user, projectId, insightId)
				// or group can view
				|| SecurityGroupInsightsUtils.userGroupCanViewInsight(user, projectId, insightId);
	}

	/**
	 * Whether the user can edit the insight, as an editor or an owner. Grants that
	 * have ended do not count.
	 *
	 * @param user      the user
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the user is an editor or an owner of the insight now,
	 *         directly or through a team; an owner of its project is an owner of
	 *         the insight. See {@link CurrentPermissionLevel}
	 */
	public static boolean userCanEditInsight(User user, String projectId, String insightId) {
		return CurrentPermissionLevel.canEdit(user, PermissionTargetResource.insight(projectId, insightId));
	}

	/**
	 * Whether the user is an owner of the insight, which the UI calls Author.
	 * Grants that have ended do not count.
	 *
	 * @param user      the user
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return whether the user is an owner of the insight now, directly or through
	 *         a team; an owner of its project is an owner of the insight. See
	 *         {@link CurrentPermissionLevel}
	 */
	public static boolean userIsInsightOwner(User user, String projectId, String insightId) {
		return CurrentPermissionLevel.isOwner(user, PermissionTargetResource.insight(projectId, insightId));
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
		return SecurityUserInsightUtils.getMaxUserInsightPermission(user, projectId, insightId);
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Modify insight details
	 */

	/**
	 * Set whether an insight is public, so that anyone can view it. Only an owner
	 * of the insight can.
	 *
	 * @param user      the signed in user, who needs to be an owner of the insight
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @param isPublic  true to make the insight public, false to keep it to those
	 *                  with access
	 * @throws IllegalAccessException   when the user is not an owner of the insight
	 * @throws IllegalArgumentException when the change cannot be saved
	 */
	public static void setInsightGlobalWithinProject(User user, String projectId, String insightId, boolean isPublic)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!userIsInsightOwner(user, projectId, insightId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to set this insight as global. Only the owner or an admin can perform this action.");
		}

		String query = "UPDATE INSIGHT SET GLOBAL=? WHERE PROJECTID=? AND INSIGHTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, isPublic);
				ps.setString(parameterIndex++, projectId);
				ps.setString(parameterIndex++, insightId);
			});
			// The platform reads a project for anyone who can open one of its insights,
			// so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to set whether insight {} in project {} is public",
					Utility.cleanLogString(insightId), Utility.cleanLogString(projectId), e);
			throw new IllegalArgumentException("An error occurred saving whether the insight is public", e);
		}
	}

	/**
	 * Favorite or unfavorite an insight for the user, as
	 * {@link SecurityUserInsightUtils#setInsightFavorite(User, String, String, boolean)}
	 * does.
	 *
	 * @param user       the user
	 * @param projectId  the insight's project
	 * @param insightId  the insight
	 * @param isFavorite true to favorite the insight, false to unfavorite it
	 * @throws Exception when the user may not or the favorite cannot be saved
	 */
	public static void setInsightFavorite(User user, String projectId, String insightId, boolean isFavorite)
			throws Exception {
		SecurityUserInsightUtils.setInsightFavorite(user, projectId, insightId, isFavorite);
	}

	/**
	 * Show or hide an insight for the user, as
	 * {@link SecurityUserInsightUtils#setInsightVisibility(User, String, String, boolean)}
	 * does.
	 *
	 * @param user       the user
	 * @param projectId  the insight's project
	 * @param insightId  the insight
	 * @param visibility true to show the insight, false to hide it
	 * @throws Exception when the user may not or the visibility cannot be saved
	 */
	public static void setInsightVisibility(User user, String projectId, String insightId, boolean visibility)
			throws Exception {
		SecurityUserInsightUtils.setInsightVisibility(user, projectId, insightId, visibility);
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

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
		return SecurityUserInsightUtils.getInsightUsers(user, projectId, insightId, searchTerm, permission, limit,
				offset);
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
		return SecurityUserInsightUtils.getInsightUsersCount(user, projectId, insightId, searchTerm, permission);
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Adding Insight
	 */

	/**
	 * Adds an insight's row to the security database. The user needs to be able to
	 * edit the project that holds it. A save the database refuses is logged.
	 *
	 * @param user         the signed in user, who needs to be able to edit the
	 *                     project
	 * @param projectId    the project that holds the insight
	 * @param insightId    the new insight's id
	 * @param insightName  its name
	 * @param global       whether it is public
	 * @param layout       the layout it is shown with
	 * @param cacheable    whether its results may be cached
	 * @param cacheMinutes how many minutes a cached copy is kept, or -1 for no
	 *                     expiry
	 * @param cacheCron    the cron expression for when a cached copy expires, or
	 *                     null for none
	 * @param cachedOn     when it was last cached, or null when it is not cached
	 * @param cacheEncrypt whether a cached copy is encrypted
	 * @param recipe       its pixel steps, saved as a JSON list
	 * @param schemaName   its schema name, unique within the project, or null for
	 *                     none
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void addInsight(User user, String projectId, String insightId, String insightName, boolean global,
			String layout, boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn,
			boolean cacheEncrypt, List<String> recipe, String schemaName) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String insertQuery = "INSERT INTO INSIGHT (PROJECTID, INSIGHTID, INSIGHTNAME, GLOBAL, EXECUTIONCOUNT, "
				+ "CREATEDON, LASTMODIFIEDON, LAYOUT, CACHEABLE, CACHEMINUTES, CACHECRON, CACHEDON, CACHEENCRYPT, RECIPE, SCHEMANAME) "
				+ "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

		try {
			QueryExecutionUtility.executeUpdate(securityDb, insertQuery, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, projectId);
				ps.setString(parameterIndex++, insightId);
				ps.setString(parameterIndex++, insightName);
				ps.setBoolean(parameterIndex++, global);
				ps.setInt(parameterIndex++, 0);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, layout);
				ps.setBoolean(parameterIndex++, cacheable);
				ps.setInt(parameterIndex++, cacheMinutes);
				securityDb.getQueryUtil().setNullableString(ps, parameterIndex++, cacheCron);
				if (cachedOn == null) {
					ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
				} else {
					ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
				}
				ps.setBoolean(parameterIndex++, cacheEncrypt);
				securityDb.getQueryUtil().setNullableLargeText(ps, parameterIndex++, securityGson.toJson(recipe));
				securityDb.getQueryUtil().setNullableString(ps, parameterIndex++, schemaName);
			});
			// The platform reads a project for anyone who can open one of its insights,
			// so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to add insight {} to project {}", Utility.cleanLogString(insightId),
					Utility.cleanLogString(projectId), e);
		}
	}

	/**
	 * Makes the user who added an insight to a project its owner, with an OWNER row
	 * for each of their logins. The user needs to be able to edit the project, and
	 * no one can have been given access to the insight yet.
	 *
	 * @param user      the signed in user who added the insight
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @throws IllegalArgumentException when the user cannot edit the project or the
	 *                                  insight already has access given out
	 */
	public static void addUserInsightCreator(User user, String projectId, String insightId) {
		ResourceWriteAccess.requireNewInsightOwner(user, projectId, insightId);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Pair<String, String> userDetails = User.getPrimaryUserIdAndTypePair(user);
		List<AuthProvider> logins = user.getLogins();
		int ownerId = AccessPermissionEnum.OWNER.getId();

		String query = "INSERT INTO USERINSIGHTPERMISSION (USERID, TYPE, PROJECTID, INSIGHTID, PERMISSION, "
				+ "PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE, DATEADDED) VALUES (?,?,?,?,?,?,?,?)";
		try {
			QueryExecutionUtility.executeBatch(securityDb, query, logins, (ps, login) -> {
				String id = user.getAccessToken(login).getId();
				int parameterIndex = 1;
				ps.setString(parameterIndex++, id);
				ps.setString(parameterIndex++, login.getLabel());
				ps.setString(parameterIndex++, projectId);
				ps.setString(parameterIndex++, insightId);
				ps.setInt(parameterIndex++, ownerId);
				ps.setString(parameterIndex++, userDetails.getValue0());
				ps.setString(parameterIndex++, userDetails.getValue1());
				ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
			});
			// The platform reads a project for anyone who can open one of its insights,
			// so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to add user insight creator.", e);
		}
	}

	// TODO >>>timb: push app here on create/update
	/**
	 * Updates an insight's row: its name, whether it is public, its layout, its
	 * cache settings, its recipe and its schema. The user needs to be able to edit
	 * the insight.
	 *
	 * @param user         the signed in user, who needs to be able to edit the
	 *                     insight
	 * @param projectId    the project that holds the insight
	 * @param insightId    the insight
	 * @param insightName  its name
	 * @param global       whether it is public
	 * @param layout       the layout it is shown with
	 * @param cacheable    whether its results may be cached
	 * @param cacheMinutes how many minutes a cached copy is kept, or -1 for no
	 *                     expiry
	 * @param cacheCron    the cron expression for when a cached copy expires, or
	 *                     null or empty for none
	 * @param cachedOn     when it was last cached, or null when it is not cached
	 * @param cacheEncrypt whether a cached copy is encrypted
	 * @param recipe       its pixel steps, saved as a JSON list
	 * @param schemaName   its schema name, unique within the project, or null for
	 *                     none
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsight(User user, String projectId, String insightId, String insightName, boolean global,
			String layout, boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn,
			boolean cacheEncrypt, List<String> recipe, String schemaName) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String updateQuery = "UPDATE INSIGHT SET INSIGHTNAME=?, GLOBAL=?, LASTMODIFIEDON=?, "
				+ "LAYOUT=?, CACHEABLE=?, CACHEMINUTES=?, CACHECRON=?, CACHEDON=?, CACHEENCRYPT=?,"
				+ "RECIPE=?, SCHEMANAME=? WHERE INSIGHTID = ? AND PROJECTID=?";

		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

		try {
			QueryExecutionUtility.executeUpdate(securityDb, updateQuery, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, insightName);
				ps.setBoolean(parameterIndex++, global);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, layout);
				ps.setBoolean(parameterIndex++, cacheable);
				ps.setInt(parameterIndex++, cacheMinutes);
				securityDb.getQueryUtil().setStringEmptyAsNullable(ps, parameterIndex++, cacheCron);
				if (cachedOn == null) {
					ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
				} else {
					ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
				}
				ps.setBoolean(parameterIndex++, cacheEncrypt);
				securityDb.getQueryUtil().setNullableLargeText(ps, parameterIndex++, securityGson.toJson(recipe));
				securityDb.getQueryUtil().setNullableString(ps, parameterIndex++, schemaName);
				ps.setString(parameterIndex++, insightId);
				ps.setString(parameterIndex++, projectId);
			});
			// The platform reads a project for anyone who can open one of its insights,
			// so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update insight {} in project {}", Utility.cleanLogString(insightId),
					Utility.cleanLogString(projectId), e);
		}
	}

	/**
	 * Renames an insight and records that it was last modified now.
	 *
	 * @param user        the signed in user, who needs to be able to edit the
	 *                    insight
	 * @param projectId   the project that holds the insight
	 * @param insightId   the insight
	 * @param insightName the insight's name
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsightName(User user, String projectId, String insightId, String insightName) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

		String query = "UPDATE INSIGHT SET INSIGHTNAME=?, LASTMODIFIEDON=? WHERE INSIGHTID=? AND PROJECTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, insightName);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, insightId);
				ps.setString(parameterIndex++, projectId);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update insight name.", e);
		}
	}

	/**
	 * Update if an insight should be cached, and how long and in what form a cached
	 * copy is kept.
	 *
	 * @param user         the signed in user, who needs to be able to edit the
	 *                     insight
	 * @param projectId    the project that holds the insight
	 * @param insightId    the insight
	 * @param cacheInsight whether its results may be cached
	 * @param cacheMinutes how many minutes a cached copy is kept, or -1 for no
	 *                     expiry
	 * @param cacheCron    the cron expression for when a cached copy expires, or
	 *                     null for none
	 * @param cachedOn     when it was last cached, or null when it is not cached
	 * @param cacheEncrypt whether a cached copy is encrypted
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsightCache(User user, String projectId, String insightId, boolean cacheInsight,
			int cacheMinutes, String cacheCron, LocalDateTime cachedOn, boolean cacheEncrypt) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

		String query = "UPDATE INSIGHT SET CACHEABLE=?, CACHEMINUTES=?, CACHECRON=?, CACHEDON=?, CACHEENCRYPT=?, LASTMODIFIEDON=? WHERE INSIGHTID=? AND PROJECTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, cacheInsight);
				ps.setInt(parameterIndex++, cacheMinutes);
				securityDb.getQueryUtil().setNullableString(ps, parameterIndex++, cacheCron);
				if (cachedOn == null) {
					ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
				} else {
					ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
				}
				ps.setBoolean(parameterIndex++, cacheEncrypt);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, insightId);
				ps.setString(parameterIndex++, projectId);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update the cache settings of insight {} in project {}",
					Utility.cleanLogString(insightId), Utility.cleanLogString(projectId), e);
		}
	}

	/**
	 * Records when an insight was last cached, as part of writing or deleting its
	 * cached copy. It checks no one's access, and a failure of the database is
	 * logged, not thrown.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @param cachedOn  when the insight was cached, or null when it is no longer
	 *                  cached
	 */
	public static void updateInsightCachedOn(String projectId, String insightId, ZonedDateTime cachedOn) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "UPDATE INSIGHT SET CACHEDON=? WHERE INSIGHTID=? AND PROJECTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
				int parameterIndex = 1;
				if (cachedOn == null) {
					ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
				} else {
					ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
				}
				ps.setString(parameterIndex++, insightId);
				ps.setString(parameterIndex++, projectId);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update insight cached on.", e);
		}
	}

	/**
	 * Update the insight metadata for the insight. The existing values of each key
	 * given are deleted and its values inserted in their order; other keys keep
	 * their values. A failure of the database is logged, not thrown.
	 *
	 * @param user      the signed in user, who needs to be able to edit the insight
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @param metadata  the metadata to save by key, each a single value or a
	 *                  collection of values
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsightMetadata(User user, String projectId, String insightId,
			Map<String, Object> metadata) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first do a delete
				String query = "DELETE FROM INSIGHTMETA WHERE METAKEY=? AND INSIGHTID=? AND PROJECTID=?";

				// Only the keys being set are cleared, so other keys keep their values
				QueryExecutionUtility.executeBatch(connection, query, metadata.keySet(), (ps, field) -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, field);
					ps.setString(parameterIndex++, insightId);
					ps.setString(parameterIndex++, projectId);
				});

				// now we do the new insert with the order of the tags
				query = securityDb.getQueryUtil().createInsertPreparedStatementString("INSIGHTMETA",
						new String[] { "PROJECTID", "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					for (String field : metadata.keySet()) {
						Object val = metadata.get(field);
						List<Object> values = new ArrayList<>();
						if (val instanceof List) {
							values = (List<Object>) val;
						} else if (val instanceof Collection) {
							values.addAll((Collection<Object>) val);
						} else {
							values.add(val);
						}

						for (int i = 0; i < values.size(); i++) {
							int parameterIndex = 1;
							Object fieldVal = values.get(i);

							ps.setString(parameterIndex++, projectId);
							ps.setString(parameterIndex++, insightId);
							ps.setString(parameterIndex++, field);
							ps.setString(parameterIndex++, fieldVal + "");
							ps.setInt(parameterIndex++, i);
							ps.addBatch();
						}
					}
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Unable to update insight metadata.", e);
		}
	}

	/**
	 * Update the insight description. Will perform an insert if the description
	 * doesn't currently exist.
	 *
	 * @param user        the signed in user, who needs to be able to edit the
	 *                    insight
	 * @param projectId   the project that holds the insight
	 * @param insightId   the insight
	 * @param description the description
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsightDescription(User user, String projectId, String insightId, String description) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// try to do an update
				// if nothing is updated
				// do an insert

				int updateCount = 0;
				final String META_KEY = "description";

				String query = "UPDATE INSIGHTMETA SET METAVALUE=? WHERE METAKEY=? AND INSIGHTID=? AND PROJECTID=?";

				try (PreparedStatement ps = connection.prepareStatement(query)) {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, description);
					ps.setString(parameterIndex++, META_KEY);
					ps.setString(parameterIndex++, insightId);
					ps.setString(parameterIndex++, projectId);
					ps.execute();

					updateCount = ps.getUpdateCount();
				}

				// no updates, insert
				if (updateCount <= 0) {

					query = "INSERT INTO INSIGHTMETA (PROJECTID, INSIGHTID, METAKEY, METAVALUE, METAORDER) VALUES (?,?,?,?,?)";
					QueryExecutionUtility.executeUpdate(connection, query, ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, projectId);
						ps.setString(parameterIndex++, insightId);
						ps.setString(parameterIndex++, META_KEY);
						ps.setString(parameterIndex++, description);
						ps.setInt(parameterIndex++, 0);
					});

				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update insight description.", e);
		}
	}

	/**
	 * Update the insight tags for the insight. Will delete existing values and then
	 * perform a bulk insert. A failure of the database is logged, not thrown.
	 *
	 * @param user      the signed in user, who needs to be able to edit the insight
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @param tags      the insight's tags, in the order to keep them; empty to
	 *                  remove them all
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsightTags(User user, String projectId, String insightId, List<String> tags) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first do a delete
				final String metaKey = "tag";
				String query = "DELETE FROM INSIGHTMETA WHERE METAKEY=? AND INSIGHTID=? AND PROJECTID=?";

				QueryExecutionUtility.executeUpdate(connection, query, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, metaKey);
					ps.setString(parameterIndex++, insightId);
					ps.setString(parameterIndex++, projectId);
				});

				// now we do the new insert with the order of the tags
				query = securityDb.getQueryUtil().createInsertPreparedStatementString("INSIGHTMETA",
						new String[] { "PROJECTID", "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					for (int i = 0; i < tags.size(); i++) {
						String tag = tags.get(i);
						int parameterIndex = 1;
						ps.setString(parameterIndex++, projectId);
						ps.setString(parameterIndex++, insightId);
						ps.setString(parameterIndex++, metaKey);
						ps.setString(parameterIndex++, tag);
						ps.setInt(parameterIndex++, i);
						ps.addBatch();
					}
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Unable to update insight tags.", e);
		}
	}

	/**
	 * Update the frame information in the insight frames table: one row per column
	 * of each frame, in place of the rows saved for the insight. A failure of the
	 * database is logged, not thrown.
	 *
	 * @param user          the signed in user, who needs to be able to edit the
	 *                      insight
	 * @param projectId     the project that holds the insight
	 * @param insightId     the insight
	 * @param insightFrames the frames the insight makes, whose names, types and
	 *                      columns are saved
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void updateInsightFrames(User user, String projectId, String insightId,
			Set<ITableDataFrame> insightFrames) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first do a delete
				String query = "DELETE FROM INSIGHTFRAMES WHERE INSIGHTID =? AND PROJECTID=?";

				QueryExecutionUtility.executeUpdate(connection, query, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, insightId);
					ps.setString(parameterIndex++, projectId);
				});

				// now we do the new insert with the order of the tags
				query = securityDb.getQueryUtil().createInsertPreparedStatementString("INSIGHTFRAMES",
						new String[] { "PROJECTID", "INSIGHTID", "TABLENAME", "TABLETYPE", "COLUMNNAME", "COLUMNTYPE",
								"ADDITIONALTYPE" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					// loop through an add all the frames
					for (ITableDataFrame frame : insightFrames) {
						String tableName = frame.getOriginalName();
						String tableType = frame.getFrameType().getTypeAsString();
						Map<String, SemossDataType> colToTypeMap = frame.getMetaData().getHeaderToTypeMap();
						Map<String, String> adtlType = frame.getMetaData().getHeaderToAdtlTypeMap();

						for (String colName : colToTypeMap.keySet()) {
							String colType = colToTypeMap.get(colName).toString().toUpperCase();
							String adtName = adtlType.get(colName);
							if (adtName != null) {
								adtName = adtName.toString().toUpperCase();
							}
							// A header kept as TABLE__COLUMN is saved as its column name
							if (colName.contains("__")) {
								colName = colName.split("__")[1];
							}

							int parameterIndex = 1;
							ps.setString(parameterIndex++, projectId);
							ps.setString(parameterIndex++, insightId);
							ps.setString(parameterIndex++, tableName);
							ps.setString(parameterIndex++, tableType);
							ps.setString(parameterIndex++, colName);
							ps.setString(parameterIndex++, colType);
							securityDb.getQueryUtil().setNullableString(ps, parameterIndex++, adtName);
							ps.addBatch();
						}
					}
				});
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Unable to update insight frames.", e);
		}
	}

	/**
	 * Deletes an insight's rows from the security database: the insight, who can
	 * use it, preferences, metadata and frames. The user needs to be able to edit
	 * the insight.
	 *
	 * @param user      the signed in user, who needs to be able to edit the insight
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @throws IllegalArgumentException when the user may not make the change
	 */
	public static void deleteInsight(User user, String projectId, String insightId) {
		ResourceWriteAccess.requireInsight(user, projectId, insightId, AccessPermissionEnum.EDIT);
		SecurityUserInsightUtils.deleteInsight(projectId, insightId);
		// TODO: delete group
	}

	/**
	 * Adds one to the number of times an insight has been run, on a thread of its
	 * own so the caller does not wait. A failure of the database is logged, not
	 * thrown.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight that was run
	 */
	public static void updateExecutionCountAsync(String projectId, String insightId) {
		// Runs on a virtual thread, so the caller does not wait for the write
		Thread.ofVirtual().start(() -> {
			IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
			String query = "UPDATE INSIGHT SET EXECUTIONCOUNT = EXECUTIONCOUNT + 1 WHERE PROJECTID=? AND INSIGHTID=?";
			try {
				QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, projectId);
					ps.setString(parameterIndex++, insightId);
				});
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Unable to update execution count for project '{}' insight '{}'", projectId,
						insightId, e);
			}
		});
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/**
	 * Gives a person access to an insight, as a permission batch. The insight's
	 * editors can; only its owners give Author access.
	 *
	 * @param user        the user giving access
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param projectId   the project the insight belongs to
	 * @param insightId   the insight
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param endDate     when the access ends, or null
	 */
	public static void addInsightUser(User user, String newUserId, String newUserType, String projectId,
			String insightId, String permission, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				List.of(PermissionChange.add(
						PermissionSubject.ofUser(newUserId, newUserType), new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"This user already has access to this insight. Please edit the existing permission level.")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR, CANNOT_GIVE_OWNER)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding user permissions for this insight"));
	}

	/**
	 * Gives a person access to an insight and, when they have no access to its
	 * project, Read-Only access to the project, as one save: both grants are made
	 * or neither is. The endpoints check the admin-only add settings first.
	 *
	 * @param user        the user giving the access
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param projectId   the project the insight belongs to
	 * @param insightId   the insight
	 * @param permission  the level on the insight, by name
	 * @param endDate     when the access ends, or null for never
	 * @throws IllegalAccessException when the user cannot give people access to the
	 *                                project
	 */
	public static void addInsightUserWithProjectAccess(User user, String newUserId, String newUserType,
			String projectId, String insightId, String permission, String endDate) throws IllegalAccessException {
		List<PermissionBatch> batches = new ArrayList<>();
		if (SecurityProjectUtils.getUserProjectPermission(newUserId, newUserType, projectId) == null) {
			batches.add(new PermissionBatch(PermissionTargetResource.project(projectId),
					List.of(PermissionChange.add(PermissionSubject.ofUser(newUserId, newUserType),
							new PermissionGrant(AccessPermissionEnum.READ_ONLY.getLevelName(), endDate)))));
		}
		batches.add(new PermissionBatch(PermissionTargetResource.insight(projectId, insightId), List.of(PermissionChange
				.add(PermissionSubject.ofUser(newUserId, newUserType), new PermissionGrant(permission, endDate)))));
		PermissionBatchUtils.saveChanges(user, batches, PermissionBatchOptions.userMode(),
				new PermissionErrorRules(endDate)
						.rule(PermissionProblem.ErrorCode.NO_PERMISSION,
								problems -> refusedOnProject(problems)
										? new IllegalAccessException(PROJECT_INSUFFICIENT_PRIVILEGES)
										: new IllegalArgumentException(INSUFFICIENT_PRIVILEGES))
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"This user already has access to this insight. Please edit the existing permission level.")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR, CANNOT_GIVE_OWNER)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding user permissions for this insight"));
	}

	/**
	 * Whether the user's lack of permission is on a project rather than on the
	 * insight.
	 *
	 * @param problems the problems a save found
	 * @return whether a project refused the user
	 */
	private static boolean refusedOnProject(List<PermissionProblem> problems) {
		for (PermissionProblem problem : problems) {
			if (problem.getErrorCode() == PermissionProblem.ErrorCode.NO_PERMISSION && problem.getTarget() != null
					&& problem.getTarget().getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Changes a person's level, end date or both on an insight, as a permission
	 * batch. The insight's editors can; only its owners change an Author's access
	 * or give Author access.
	 *
	 * @param user             the user changing the access
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project the insight belongs to
	 * @param insightId        the insight
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 * @throws IllegalAccessException when the user cannot change the access
	 */
	public static void editInsightUserPermission(User user, String existingUserId, String existingUserType,
			String projectId, String insightId, String newPermission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.insight(projectId, insightId),
				List.of(PermissionChange.change(PermissionSubject.ofUser(existingUserId, existingUserType),
						new PermissionGrant(newPermission, endDate))),
				PermissionBatchOptions.userMode().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS, NO_ACCESS)
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR, NOT_HIGH_ENOUGH)
						.illegalAccess(PermissionProblem.ErrorCode.GIVES_AUTHOR, CANNOT_GIVE_OWNER)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this insight"));
	}

	/**
	 * Changes many people's access to an insight together, as a permission batch.
	 * Each request has {@code userid} and {@code permission}, and one without a
	 * permission keeps the person's level; every row gets the same end date. Only
	 * the insight's owners give Author access.
	 *
	 * @param user      the user changing the access
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @param requests  the changes
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date each person has
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void editInsightUserPermissions(User user, String projectId, String insightId,
			List<Map<String, String>> requests, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.CHANGE, requests, endDate),
				PermissionBatchOptions.userMode().keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION,
								"Insufficient privileges to modify insight permissions.")
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify user permission for the following users who do not currently have access to the insight: ")
						.illegalArgument(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
								"As a non-owner, you cannot edit access of an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"As a non-owner, you cannot give a user access as an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this insight"));
	}

	/**
	 * Takes a person's access to an insight away, as a permission batch. The
	 * insight's editors can; only its owners take away an Author's access.
	 *
	 * @param user             the user taking the access away
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project the insight belongs to
	 * @param insightId        the insight
	 * @throws IllegalAccessException when the user cannot take the access away
	 */
	public static void removeInsightUser(User user, String existingUserId, String existingUserType, String projectId,
			String insightId) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.insight(projectId, insightId),
				List.of(PermissionChange.remove(PermissionSubject.ofUser(existingUserId, existingUserType))),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS, NO_ACCESS)
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR, NOT_HIGH_ENOUGH)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the user permissions for this insight"));
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Querying for insight lists
	 */

	/**
	 * Get the insights the user can see, across projects or within some of them. An
	 * insight is listed when one of the following holds, and neither it nor its
	 * project is hidden by the user:
	 * <ul>
	 * <li>one of the user's logins or login provider teams holds a grant on the
	 * insight, as owner, editor or read-only user</li>
	 * <li>the insight is public, in one of the projects asked for or, with no
	 * project filter, in a project that is public or that one of the user's logins
	 * holds a grant on</li>
	 * <li>one of the user's logins or login provider teams owns the project</li>
	 * </ul>
	 * TODO >>> Kunal: change app_name and app_name_id to project references
	 *
	 * @param user                  the user; their logins and login provider teams
	 *                              come from the session
	 * @param projectFilter         keep only the insights of these project ids;
	 *                              null or empty for every project
	 * @param searchTerm            keep only the insights whose id or name matches;
	 *                              null or blank for no search
	 * @param favoritesOnly         whether to keep only the user's favorites;
	 *                              cannot be null
	 * @param sortBy                the returned column to sort by, or null to sort
	 *                              by name without case
	 * @param insightMetadataFilter keep only the insights whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param limit                 the most insights to return, as a whole number;
	 *                              null or blank for no limit
	 * @param offset                how many insights to skip, as a whole number;
	 *                              null or blank for none
	 * @return one map per insight, with its details and its project's, the user's
	 *         and their teams' grants on both, {@code insight_favorite}, and the
	 *         effective level's id as {@code permission}, which is null for a
	 *         public insight they hold no grant on
	 */
	public static List<Map<String, Object>> searchUserInsights(User user, List<String> projectFilter, String searchTerm,
			Boolean favoritesOnly, QueryColumnOrderBySelector sortBy, Map<String, Object> insightMetadataFilter,
			String limit, String offset) {

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		// if we have filters
		// boolean tagFiltering = tags != null && !tags.isEmpty();
		boolean hasProjectFilters = projectFilter != null && !projectFilter.isEmpty();
		boolean hasSearchTerm = searchTerm != null && !searchTerm.trim().isEmpty();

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
		qs.addSelector(new QueryColumnSelector("PROJECT__CATALOGNAME", "project_catalog_name"));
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
		qs.addSelector(new QueryColumnSelector("INSIGHT__SCHEMANAME", "insight_schema_name"));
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
		// Each permission join below keeps one row per insight or project with the
		// highest level found, since MIN takes the lowest id
		// add a join to get the user permission level
		{
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector(userInsightPrefix + "INSIGHTID", "INSIGHTID"));
			qs2.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					userInsightPrefix + "PERMISSION", "PERMISSION"));
			qs2.addGroupBy(new QueryColumnSelector(userInsightPrefix + "INSIGHTID", "INSIGHTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
			IRelation subQuery = new SubqueryRelationship(qs2, "INSIGHT_USER_PERMISSIONS", "left.outer.join",
					new String[] { "INSIGHT_USER_PERMISSIONS__INSIGHTID", insightPrefix + "INSIGHTID", "=" });
			qs.addRelation(subQuery);
		}
		// add a join to get if favorite
		qs.addRelation(getUserInsightPreferencesSubquery(securityDb, user));
		// favorites only
		// remember, user preferences cast this to int
		if (favoritesOnly) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PREFERENCES__FAVORITE", "==", 1,
					PixelDataType.CONST_INT));
		}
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

			// With no provider groups, the subquery keeps only rows with no team type and
			// no team id
			if (!groupInsightOrFilters.isEmpty()) {
				qs3.addExplicitFilter(groupInsightOrFilters);
			} else {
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
		// optional filters
		// on the project
		if (hasProjectFilters) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(insightPrefix + "PROJECTID", "==", projectFilter));
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(projectPrefix + "PROJECTID", "==", projectFilter));
		}
		// on the insight name
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(insightPrefix + "INSIGHTID", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(insightPrefix + "INSIGHTNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);
		}
		// filtering by insight meta key-value pairs (i.e. <tag>:value): for each pair,
		// add in-filter against insightids from subquery
		if (insightMetadataFilter != null && !insightMetadataFilter.isEmpty()) {
			for (String k : insightMetadataFilter.keySet()) {
				SelectQueryStruct subQs = new SelectQueryStruct();
				subQs.addSelector(new QueryColumnSelector("INSIGHTMETA__INSIGHTID"));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", k));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAVALUE", "==",
						insightMetadataFilter.get(k)));
				qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("INSIGHT__INSIGHTID", "==", subQs));
			}
		}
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
			if (hasProjectFilters) {
				subQs.addExplicitFilter(
						SimpleQueryFilter.makeColToValFilter(insightPrefix + "PROJECTID", "==", projectFilter));
			} else {
				SelectQueryStruct subQs2 = new SelectQueryStruct();
				// store the subquery
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery(insightPrefix + "PROJECTID", "==", subQs2));

				subQs2.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID"));
				// joins
				subQs2.addRelation("PROJECT", "PROJECTPERMISSION", "left.outer.join");
				// project and insight must be global must be global
				OrQueryFilter projectSubset = new OrQueryFilter();
				projectSubset.addFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "GLOBAL", "==", true,
						PixelDataType.BOOLEAN));
				projectSubset.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
				subQs2.addExplicitFilter(projectSubset);
			}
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

		// add limit and offset
		if (sortBy == null) {
			qs.addOrderBy("low_name");
			;
		} else {
			qs.addOrderBy(sortBy);
		}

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

	// /**
	// * TODO >>> Kunal: change app_name and app_name_id to project references
	// * Search through all insights with an optional filter on engines and an
	// optional search term
	// * @param projectFilter
	// * @param searchTerm
	// * @param tags
	// * @param limit
	// * @param offset
	// * @return
	// */
	// public static List<Map<String, Object>> searchInsights(List<String>
	// projectFilter, String searchTerm,
	// QueryColumnOrderBySelector sortBy, Map<String, Object> insightMetadataFilter,
	// String limit, String offset) {
	// // NOTE - IF YOU CHANGE THE SELECTOR ALIAS - YOU NEED TO UPDATE THE PLACES
	// // THAT CALL THIS METHOD AS THAT IS PASSED IN THE SORT BY FIELD
	// SelectQueryStruct qs = new SelectQueryStruct();
	// // selectors
	// qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "app_id"));
	// qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "app_name"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID",
	// "app_insight_id"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT",
	// "view_count"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__LAYOUT", "layout"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON",
	// "last_modified_on"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEMINUTES",
	// "cacheMinutes"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CACHECRON", "cacheCron"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEDON", "cachedOn"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEENCRYPT",
	// "cacheEncrypt"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__SCHEMANAME",
	// "insight_schema_name"));
	//
	// QueryFunctionSelector fun = new QueryFunctionSelector();
	// fun.setFunction(QueryFunctionHelper.LOWER);
	// fun.addInnerSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME"));
	// fun.setAlias("low_name");
	// qs.addSelector(fun);
	// // filters
	// if(projectFilter != null && !projectFilter.isEmpty()) {
	// qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID",
	// "==", projectFilter));
	// }
	// if(searchTerm != null && !searchTerm.trim().isEmpty()) {
	// SystemEngineRegistry.getSecurityDb().getQueryUtil().appendSearchRegexFilter(qs,
	// "INSIGHT__INSIGHTNAME", searchTerm);
	// }
	//// // if we have tag filters
	//// boolean tagFiltering = tags != null && !tags.isEmpty();
	//// if(tagFiltering) {
	//// qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY",
	// "==", "tag"));
	//// qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAVALUE",
	// "==", tags));
	//// }
	//// // joins
	// qs.addRelation("PROJECT", "INSIGHT", "inner.join");
	//// if(tagFiltering) {
	//// qs.addRelation("INSIGHT__INSIGHTID", "INSIGHTMETA__INSIGHTID",
	// "inner.join");
	//// qs.addRelation("INSIGHT__PROJECTID", "INSIGHTMETA__PROJECTID",
	// "inner.join");
	//// }
	// // sort
	// if(sortBy == null) {
	// qs.addOrderBy(new QueryColumnOrderBySelector("low_name"));
	// } else {
	// qs.addOrderBy(sortBy);
	// }
	// // limit
	// if(limit != null && !limit.trim().isEmpty()) {
	// qs.setLimit(Long.parseLong(limit));
	// }
	// // offset
	// if(offset != null && !offset.trim().isEmpty()) {
	// qs.setOffSet(Long.parseLong(offset));
	// }
	// // filtering by insightmeta key-value pairs (i.e. <tag>:value): for each
	// pair, add in-filter against insightids from subquery
	// if (insightMetadataFilter!=null && !insightMetadataFilter.isEmpty()) {
	// for (String k : insightMetadataFilter.keySet()) {
	// SelectQueryStruct subQs = new SelectQueryStruct();
	// subQs.addSelector(new QueryColumnSelector("INSIGHTMETA__INSIGHTID"));
	// subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY",
	// "==", k));
	// subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAVALUE",
	// "==", insightMetadataFilter.get(k)));
	// qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("INSIGHT__INSIGHTID",
	// "==", subQs));
	// }
	// }
	//
	// return
	// QueryExecutionUtility.flushRsToMap(SystemEngineRegistry.getSecurityDb(), qs);
	// }

	/**
	 * A left join, as USER_PREFERENCES, to the user's preferences on each insight,
	 * with FAVORITE as 1 when any of the user's logins favorited it, else 0, cast
	 * to int. An insight the user has no preferences on joins to null.
	 *
	 * @param securityDb the security database
	 * @param user       the user; their logins come from the session
	 * @return the join to add to a query on INSIGHT
	 */
	static IRelation getUserInsightPreferencesSubquery(IRDBMSEngine securityDb, User user) {
		SelectQueryStruct prefQs = new SelectQueryStruct();
		prefQs.addSelector(new QueryColumnSelector("USERINSIGHTPREFERENCE__INSIGHTID", "INSIGHTID"));

		QueryFunctionSelector castFavorite = QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.CAST,
				"USERINSIGHTPREFERENCE__FAVORITE", "castFavorite");
		castFavorite.setDataType(securityDb.getQueryUtil().getIntegerDataTypeName());
		prefQs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX, castFavorite, "FAVORITE"));
		prefQs.addGroupBy(new QueryColumnSelector("USERINSIGHTPREFERENCE__INSIGHTID", "INSIGHTID"));
		prefQs.addExplicitFilter(
				getUserIdAndTypeFilter(user, "USERINSIGHTPREFERENCE__USERID", "USERINSIGHTPREFERENCE__TYPE"));
		return new SubqueryRelationship(prefQs, "USER_PREFERENCES", "left.outer.join",
				new String[] { "USER_PREFERENCES__INSIGHTID", "INSIGHT__INSIGHTID", "=" });
	}

	/**
	 * Builds the query for the usage of the insights the user can see, with one row
	 * per insight and metadata value. An insight is included when one of the user's
	 * logins holds a grant on it, when it is public, or when one of their logins
	 * owns its project. With no project filter it must also be in a project that is
	 * public or that one of their logins holds a grant on, and neither it nor its
	 * project may be hidden by the user.
	 *
	 * @param user          the user; their logins come from the session
	 * @param projectFilter keep only the insights of these project ids; null or
	 *                      empty for every project the user can see
	 * @param searchTerm    keep only the insights whose id or name matches; null or
	 *                      blank for no search
	 * @param tags          keep only the insights with one of these tags; null or
	 *                      empty for no filter
	 * @return the query, ready to run on the security database
	 */
	public static SelectQueryStruct searchUserInsightsUsage(User user, List<String> projectFilter, String searchTerm,
			List<String> tags) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean hasEngineFilters = projectFilter != null && !projectFilter.isEmpty();

		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "app_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "app_name"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID", "app_insight_id"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT", "view_count"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON", "last_modified_on"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE", "insight_tags"));

		// filters
		// if we have an engine filter
		// i'm assuming you want these even if visibility is false
		if (hasEngineFilters) {
			// will filter to the list of engines
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectFilter));
			// make sure you have access to each of these insights
			// 1) you have access based on user insight permission table -- or
			// 2) the insight is global -- or
			// 3) you are the owner of this engine (defined by the embedded and)
			OrQueryFilter orFilter = new OrQueryFilter();
			{
				orFilter.addFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
				orFilter.addFilter(
						SimpleQueryFilter.makeColToValFilter("INSIGHT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
				AndQueryFilter embedAndFilter = new AndQueryFilter();
				embedAndFilter.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "==", 1,
						PixelDataType.CONST_INT));
				embedAndFilter.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
				orFilter.addFilter(embedAndFilter);
			}
			qs.addExplicitFilter(orFilter);
		} else {
			// search across all engines
			// so guessing you only want those you have visible to you
			// 1) the engine is global -- or
			// 2) you have access to it

			OrQueryFilter firstOrFilter = new OrQueryFilter();
			{
				firstOrFilter.addFilter(
						SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
				firstOrFilter.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			}
			qs.addExplicitFilter(firstOrFilter);

			// remove hidden projects and insights
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "!=",
					getHiddenIdsQs(user, "USERPROJECTPREFERENCE", "PROJECTID")));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("INSIGHT__INSIGHTID", "!=",
					getHiddenIdsQs(user, "USERINSIGHTPREFERENCE", "INSIGHTID")));

			OrQueryFilter secondOrFilter = new OrQueryFilter();
			{
				secondOrFilter.addFilter(getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
				secondOrFilter.addFilter(
						SimpleQueryFilter.makeColToValFilter("INSIGHT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
				// The project's owners, level 1, see every insight in it
				AndQueryFilter embedAndFilter = new AndQueryFilter();
				embedAndFilter.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "==", 1,
						PixelDataType.CONST_INT));
				embedAndFilter.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
				secondOrFilter.addFilter(embedAndFilter);
			}
			qs.addExplicitFilter(secondOrFilter);
		}
		// add the search term filter
		if (searchTerm != null && !searchTerm.trim().isEmpty()) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("INSIGHT__INSIGHTID", searchTerm));
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("INSIGHT__INSIGHTNAME", searchTerm));
			qs.addExplicitFilter(searchFilter);

		}
		// if we have tag filters
		boolean tagFiltering = tags != null && !tags.isEmpty();
		if (tagFiltering) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", "tag"));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAVALUE", "==", tags));
		}
		// joins
		qs.addRelation("PROJECT", "INSIGHT", "inner.join");
		// always adding the tags as returns
		// if(tagFiltering) {
		qs.addRelation("INSIGHT__INSIGHTID", "INSIGHTMETA__INSIGHTID", "left.outer.join");
		qs.addRelation("INSIGHT__PROJECTID", "INSIGHTMETA__PROJECTID", "left.outer.join");
		// }
		qs.addRelation("PROJECT", "PROJECTPERMISSION", "left.outer.join");
		qs.addRelation("INSIGHT", "USERINSIGHTPERMISSION", "left.outer.join");
		return qs;
	}

	// /**
	// * Search through all insights with an optional filter on engines and an
	// optional search term
	// * @param projectFilter
	// * @param searchTerm
	// * @param tags
	// * @return
	// */
	// public static SelectQueryStruct searchInsightsUsage(List<String>
	// projectFilter, String searchTerm, List<String> tags) {
	// SelectQueryStruct qs = new SelectQueryStruct();
	// // selectors
	// qs.addSelector(new QueryColumnSelector("INSIGHT__PROJECTID", "app_id"));
	// qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "app_name"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID",
	// "app_insight_id"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTNAME", "name"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__EXECUTIONCOUNT",
	// "view_count"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CREATEDON", "created_on"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__LASTMODIFIEDON",
	// "last_modified_on"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE", "cacheable"));
	// qs.addSelector(new QueryColumnSelector("INSIGHT__GLOBAL", "insight_global"));
	// qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE",
	// "insight_tags"));
	//
	// // filters
	// if(projectFilter != null && !projectFilter.isEmpty()) {
	// qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID",
	// "==", projectFilter));
	// }
	// if(searchTerm != null && !searchTerm.trim().isEmpty()) {
	// SystemEngineRegistry.getSecurityDb().getQueryUtil().appendSearchRegexFilter(qs,
	// "INSIGHT__INSIGHTNAME", searchTerm);
	// }
	// // if we have tag filters
	// boolean tagFiltering = tags != null && !tags.isEmpty();
	// if(tagFiltering) {
	// qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY",
	// "==", "tag"));
	// qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAVALUE",
	// "==", tags));
	// }
	// // joins
	// qs.addRelation("PROJECT", "INSIGHT", "inner.join");
	// // always add tags
	//// if(tagFiltering) {
	// qs.addRelation("INSIGHT__INSIGHTID", "INSIGHTMETA__INSIGHTID",
	// "left.outer.join");
	// qs.addRelation("INSIGHT__PROJECTID", "INSIGHTMETA__PROJECTID",
	// "left.outer.join");
	//// }
	//
	// return qs;
	// }

	/**
	 * Queries the metadata of some insights of one project, one row per value,
	 * sorted by METAORDER.
	 *
	 * @param projectId  the project that holds the insights
	 * @param insightIds the insights to read
	 * @param metaKeys   the metadata keys to read
	 * @return an open wrapper with rows of PROJECTID, INSIGHTID, METAKEY, METAVALUE
	 *         and METAORDER, which the caller closes; null when the query fails
	 */
	public static IRawSelectWrapper getInsightMetadataWrapper(String projectId, Collection<String> insightIds,
			List<String> metaKeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__INSIGHTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAORDER"));
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__INSIGHTID", "==", insightIds));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", metaKeys));
		// order
		qs.addOrderBy(new QueryColumnOrderBySelector("INSIGHTMETA__METAORDER"));

		IRawSelectWrapper wrapper = null;
		try {
			wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		} catch (Exception e) {
			classLogger.error("Failed to read the metadata of insights in project {}",
					Utility.cleanLogString(projectId), e);
		}
		return wrapper;
	}

	/**
	 * Queries the metadata of insights across several projects, one row per value,
	 * with the values of a key in their saved order.
	 *
	 * @param projectToInsightMap the insight ids to read, by the id of the project
	 *                            that holds them
	 * @param metaKeys            the metadata keys to read
	 * @return an open wrapper with rows of PROJECTID, INSIGHTID, METAKEY, METAVALUE
	 *         and METAORDER, which the caller closes; null when the query fails
	 */
	public static IRawSelectWrapper getInsightMetadataWrapper(Map<String, List<String>> projectToInsightMap,
			List<String> metaKeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__INSIGHTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAORDER"));
		// filters
		OrQueryFilter orFilters = new OrQueryFilter();
		for (String projectId : projectToInsightMap.keySet()) {
			AndQueryFilter andFilter = new AndQueryFilter();
			andFilter.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__PROJECTID", "==", projectId));
			// grab the insight ids from the map
			andFilter.addFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__INSIGHTID", "==",
					projectToInsightMap.get(projectId)));

			// store the and filter
			// in the list of or filters
			orFilters.addFilter(andFilter);
		}
		qs.addExplicitFilter(orFilters);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", metaKeys));
		// order
		qs.addOrderBy(new QueryColumnOrderBySelector("INSIGHTMETA__METAORDER"));

		IRawSelectWrapper wrapper = null;
		try {
			wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		} catch (Exception e) {
			classLogger.error("Failed to read the insight metadata of {} projects", projectToInsightMap.size(), e);
		}
		return wrapper;
	}

	/**
	 * Get the insight metadata for a specific insight
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @param metaKeys  the metadata keys to read
	 * @return the values by key, where the {@code tag} values come together as a
	 *         list under {@code tags}, in the order they were saved in, and any
	 *         other key has a single value; empty when the insight has none
	 */
	public static Map<String, Object> getSpecificInsightMetadata(String projectId, String insightId,
			List<String> metaKeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__INSIGHTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAORDER"));
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", metaKeys));
		// order
		qs.addOrderBy(new QueryColumnOrderBySelector("INSIGHTMETA__METAORDER"));

		Map<String, Object> retMap = new HashMap<String, Object>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				Object[] data = wrapper.next().getValues();
				String metaKey = (String) data[2];
				String metaValue = (String) data[3];

				// AS THIS LIST EXPANDS
				// WE NEED TO KNOW IF THESE ARE MULTI VALUED OR SINGLE
				if (metaKey.equals("tag")) {
					List<String> listVal = null;
					if (retMap.containsKey("tags")) {
						listVal = (List<String>) retMap.get("tags");
					} else {
						listVal = new ArrayList<>();
						retMap.put("tags", listVal);
					}
					listVal.add(metaValue);
				}
				// these will be the single valued parameters
				else {
					retMap.put(metaKey, metaValue);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to read the metadata of insight {} in project {}",
					Utility.cleanLogString(insightId), Utility.cleanLogString(projectId), e);
		}

		return retMap;
	}

	/**
	 * Reads how an insight is cached: whether it may be, until when a cached copy
	 * is kept, when it was last cached and whether the copy is encrypted.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return {@code cacheable}, {@code cacheMinutes} (-1 when none is saved),
	 *         {@code cacheCron}, {@code cacheOn} (when it was last cached) and
	 *         {@code cacheEncrypt}. Empty when the insight does not exist or cannot
	 *         be read
	 */
	public static Map<String, Object> getSpecificInsightCacheDetails(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEABLE"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEMINUTES"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHECRON"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEDON"));
		qs.addSelector(new QueryColumnSelector("INSIGHT__CACHEENCRYPT"));
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));

		Map<String, Object> retMap = new HashMap<String, Object>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object[] data = wrapper.next().getValues();
				Boolean cacheable = (Boolean) data[0];
				Number cacheMinutes = (Number) data[1];
				if (cacheMinutes == null) {
					cacheMinutes = -1;
				}
				String cacheCron = (String) data[2];
				SemossDate cacheOn = (SemossDate) data[3];
				Boolean cacheEncrypt = (Boolean) data[4];
				if (cacheEncrypt == null) {
					cacheEncrypt = false;
				}

				retMap.put("cacheable", cacheable);
				retMap.put("cacheMinutes", cacheMinutes);
				retMap.put("cacheCron", cacheCron);
				retMap.put("cacheOn", cacheOn);
				retMap.put("cacheEncrypt", cacheEncrypt);
			}
		} catch (Exception e) {
			classLogger.error("Unable to retrieve the cache details for the requested insight.", e);
		}

		return retMap;
	}

	/**
	 * Get all the tags insights have, with how many times each is used.
	 *
	 * @param projectFilters count only the insights of these project ids; null or
	 *                       empty for every project
	 * @return one map per tag, with its {@code tag} and {@code count}
	 */
	public static List<Map<String, Object>> getAvailableInsightTagsAndCounts(List<String> projectFilters) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE", "tag"));
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		qs.addSelector(fSelector);
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", "tag"));
		if (projectFilters != null && !projectFilters.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__PROJECTID", "==", projectFilters));
		}
		// group
		qs.addGroupBy(new QueryColumnSelector("INSIGHTMETA__METAVALUE", "tag"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get every frame saved for an insight, one row per column of a frame.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return one array per frame column: the insight id, project id, frame name,
	 *         frame type, column name, column type and additional type
	 */
	public static List<Object[]> getInsightFrames(String projectId, String insightId) {
		return getInsightFrames(projectId, insightId, null);
	}

	/**
	 * Get the frames saved for an insight, or those whose name matches, one row per
	 * column of a frame.
	 *
	 * @param projectId        the project that holds the insight
	 * @param insightId        the insight
	 * @param frameNamePattern keep only the frames whose name contains this text;
	 *                         null or blank for every frame
	 * @return one array per frame column: the insight id, project id, frame name,
	 *         frame type, column name, column type and additional type
	 */
	public static List<Object[]> getInsightFrames(String projectId, String insightId, String frameNamePattern) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__INSIGHTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__TABLENAME"));
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__TABLETYPE"));
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__COLUMNNAME"));
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__COLUMNTYPE"));
		qs.addSelector(new QueryColumnSelector("INSIGHTFRAMES__ADDITIONALTYPE"));
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTFRAMES__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTFRAMES__PROJECTID", "==", projectId));
		// if frame pattern passed
		if (frameNamePattern != null && !(frameNamePattern = frameNamePattern.trim()).isEmpty()) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("INSIGHTFRAMES__TABLENAME", "?like", frameNamePattern));
		}

		return QueryExecutionUtility.flushRsToListOfObjArray(securityDb, qs);
	}

	/////////////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////////////

	/**
	 * Lists the logins that hold no grant of their own on an insight, such as to
	 * choose who to share it with. A login whose grant has ended is listed too.
	 *
	 * @param user       the signed in user, who needs to be able to view the
	 *                   insight
	 * @param projectId  the project that holds the insight
	 * @param insightId  the insight
	 * @param searchTerm keep only the logins whose id, name, username or email
	 *                   contains this text; null or blank for everyone
	 * @param limit      the most logins to return; 0 or less for no limit
	 * @param offset     how many logins to skip; 0 or less for none
	 * @return one map per login, with its {@code id}, {@code type}, {@code
	 *         username}, {@code name} and {@code email}
	 * @throws IllegalAccessException when the user cannot view the insight
	 */
	public static List<Map<String, Object>> getInsightUsersNoCredentials(User user, String projectId, String insightId,
			String searchTerm, long limit, long offset) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		/*
		 * Security check to ensure the user can access the insight provided.
		 */
		if (!userCanViewInsight(user, projectId, insightId)) {
			throw new IllegalAccessException("The user does not have access to view this insight");
		}

		/*
		 * String Query = "SELECT SMSS_USER.ID, SMSS_USER.USERNAME, SMSS_USER.NAME,
		 * SMSS_USER.EMAIL FROM SMSS_USER WHERE SMSS_USER.ID NOT IN (SELECT u.USERID
		 * FROM USERINSIGHTPERMISSION u WHERE u.ENGINEID == '" + appID + "' AND
		 * u.INSIGHTID == '"+insightID +"'AND u.PERMISSION IS NOT NULL);"
		 */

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
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists every metadata key defined for insights.
	 *
	 * @return the metadata keys
	 */
	public static List<String> getAllMetakeys() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHTMETAKEYS__METAKEY"));
		List<String> metakeys = QueryExecutionUtility.flushToListString(securityDb, qs);
		return metakeys;
	}

	/**
	 * Reads the settings of the insight metadata keys: whether each takes one value
	 * or many, its display order and options, and its default values.
	 *
	 * @param metakey the metadata key to read; null or empty for every key
	 * @return one map per key, with its {@code metakey}, {@code single_multi},
	 *         {@code display_order} and {@code display_options}, and its default
	 *         values as {@code display_values}
	 */
	public static List<Map<String, Object>> getMetakeyOptions(String metakey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHTMETAKEYS__METAKEY", "metakey"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETAKEYS__SINGLEMULTI", "single_multi"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETAKEYS__DISPLAYORDER", "display_order"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETAKEYS__DISPLAYOPTIONS", "display_options"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETAKEYS__DEFAULTVALUES", "display_values"));
		if (metakey != null && !metakey.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETAKEYS__METAKEY", "==", metakey));
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Replaces every insight metadata key definition with the given ones, by
	 * {@link AbstractSecurityUtils#replaceMetakeyOptions}.
	 *
	 * @param metaoptions the definitions, each with {@code metakey},
	 *                    {@code singlemulti}, {@code order} as a number,
	 *                    {@code displayoptions} and, optionally,
	 *                    {@code displayvalues}; a definition without
	 *                    {@code displayvalues} keeps its key's default values
	 * @return true once they are saved, or false when the write fails and the
	 *         definitions stay as they were
	 */
	public static boolean updateMetakeyOptions(List<Map<String, Object>> metaoptions) {
		return replaceMetakeyOptions(Constants.INSIGHT_METAKEYS, metaoptions);
	}

	/**
	 * Get the metadata values insights have for the given keys, with how many times
	 * each is used.
	 *
	 * @param insightFilter count only the metadata of these insight ids; null or
	 *                      empty for every insight
	 * @param metaKeys      the metadata keys to read
	 * @return one map per key and value, with its {@code METAKEY}, {@code
	 *         METAVALUE} and {@code count}
	 */
	public static List<Map<String, Object>> getAvailableMetaValues(List<String> insightFilter, List<String> metaKeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		qs.addSelector(fSelector);
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__METAKEY", "==", metaKeys));
		if (insightFilter != null && !insightFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTMETA__INSIGHTID", "==", insightFilter));
		}
		// group
		qs.addGroupBy(new QueryColumnSelector("INSIGHTMETA__METAKEY"));
		qs.addGroupBy(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Gives many people access to an insight together, as a permission batch. Each
	 * entry has {@code userid} and {@code permission}; every row gets the same end
	 * date.
	 *
	 * @param user       the user giving access
	 * @param projectId  the project the insight belongs to
	 * @param insightId  the insight
	 * @param permission the people and their levels
	 * @param endDate    when the access ends, or null
	 */
	public static void addInsightUserPermissions(User user, String projectId, String insightId,
			List<Map<String, String>> permission, String endDate) {
		PermissionBatchUtils.saveChangesNoCheckedException(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.ADD, permission, endDate),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules(endDate)
						.illegalArgument(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"The following users already have access to this insight. Please edit the existing permission level: ")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"As a non-owner, you cannot add owner user access.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding user permissions for this insight"));
	}

	/**
	 * Takes many people's access to an insight away together, as a permission
	 * batch.
	 *
	 * @param user           the user taking the access away
	 * @param existingLogins the people, each by user id and login type; a null type
	 *                       takes the type of the id's sole login
	 * @param projectId      the project the insight belongs to
	 * @param insightId      the insight
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void removeInsightUsers(User user, List<Pair<String, String>> existingLogins, String projectId,
			String insightId) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.insight(projectId, insightId),
				PermissionChange.forPeople(PermissionChange.Action.REMOVE, existingLogins, null),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify user permission for the following users who do not currently have access to the insight: ")
						.illegalArgument(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
								"As a non-owner, you cannot remove access of an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the user permissions for this insight"));
	}

	/**
	 * Approves access requests, as a permission batch: each person gets the level
	 * they asked for, and the insight's own requests are marked approved in the
	 * same transaction, so either the access and the approvals are all saved or
	 * none of them is. The insight's editors can; only its owners give or change
	 * Author access.
	 *
	 * @param user      the user approving
	 * @param projectId the project the insight belongs to
	 * @param insightId the insight
	 * @param requests  the requests, each with {@code requestid}, {@code userid}
	 *                  and {@code permission}
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date of the people who have access and give the others
	 *                  access that never ends
	 *
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void approveInsightUserAccessRequests(User user, String projectId, String insightId,
			List<Map<String, String>> requests, String endDate) throws IllegalAccessException {
		PermissionTargetResource target = PermissionTargetResource.insight(projectId, insightId);
		PermissionBatchUtils.saveChanges(user, target, PermissionBatchUtils.approvalChanges(target, requests, endDate),
				PermissionBatchOptions.userMode().approving(target, requests),
				PermissionErrorRules.forApprovals(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION,
						"Insufficient privileges to modify this project's permissions."));
	}

	/**
	 * Denies access requests to an insight: each of the insight's own requests is
	 * marked denied, by the user, in one transaction. Only the insight's owners
	 * can, directly or through a team; an owner of its project is an owner of the
	 * insight.
	 *
	 * @param user          the user denying
	 * @param projectId     the project the insight belongs to
	 * @param insightId     the insight
	 * @param requestIdList the requests' ids
	 * @throws IllegalAccessException when the user is not an editor of the insight
	 */
	public static void denyInsightUserAccessRequests(User user, String projectId, String insightId,
			List<String> requestIdList) throws IllegalAccessException {
		PermissionBatchUtils.denyRequests(user, PermissionTargetResource.insight(projectId, insightId), requestIdList,
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION,
								"Insufficient privileges to modify insight permissions.")
						.illegalArgument(PermissionProblem.ErrorCode.OWNERS_ONLY,
								"Insufficient privileges to deny user access requests.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred while updating user access request"));
	}

	/**
	 * The level a person asked for on the insight, in their request that waits for
	 * a decision.
	 *
	 * @param userId    the person's id
	 * @param userType  the person's login type, or null to match the id alone
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return the level's id, or null when no request of theirs waits
	 */
	public static Integer getUserAccessRequestInsightPermission(String userId, String userType, String projectId,
			String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__PERMISSION"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__REQUEST_USERID", "==", userId));
		if (!ValueUtils.isBlank(userType)) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__REQUEST_TYPE", "==", userType));
		}
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		return QueryExecutionUtility.flushToInteger(securityDb, qs);
	}

	/**
	 * Lists the access requests on an insight that wait for a decision, with the
	 * name, email and username of the person each is for. A request is listed only
	 * when that person's id and login type have an account.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return one map per request, with its {@code ID}, the person's {@code
	 *         REQUEST_USERID}, {@code REQUEST_TYPE}, {@code NAME}, {@code EMAIL}
	 *         and {@code USERNAME}, when it was made, the {@code PERMISSION} asked
	 *         for as a level id, and the approver columns
	 */
	public static List<Map<String, Object>> getUserAccessRequestsByInsight(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__ID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__REQUEST_USERID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__REQUEST_TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__REQUEST_TIMESTAMP"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__INSIGHTID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__PERMISSION"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__APPROVER_USERID"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__APPROVER_TYPE"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__APPROVER_DECISION"));
		qs.addSelector(new QueryColumnSelector("INSIGHTACCESSREQUEST__APPROVER_TIMESTAMP"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("INSIGHTACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		qs.addRelation("INSIGHTACCESSREQUEST__REQUEST_USERID", "SMSS_USER__ID", "inner.join");
		qs.addRelation("INSIGHTACCESSREQUEST__REQUEST_TYPE", "SMSS_USER__TYPE", "inner.join");
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the emails of the people who own an insight on a grant of their own,
	 * such as to write to them about a request for access. Owners through a team or
	 * through the project are not listed, and neither is an owner with no email.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return the owners' emails, in the order of their user ids, or an empty list
	 *         when no one with an email owns the insight directly
	 */
	public static List<String> getInsightOwners(String projectId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERINSIGHTPERMISSION__INSIGHTID", "==", insightId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PERMISSION__ID", "==", AccessPermissionEnum.OWNER.getId()));
		qs.addRelation("SMSS_USER", "USERINSIGHTPERMISSION", "inner.join");
		qs.addRelation("USERINSIGHTPERMISSION", "PERMISSION", "inner.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));
		return readUserEmails(securityDb, qs);
	}

	/**
	 * Get the name of an insight.
	 *
	 * @param projectId the project that holds the insight
	 * @param insightId the insight
	 * @return the insight name, or null when the project has no insight with the id
	 */
	public static String getInsightAliasForId(String projectId, String insightId) {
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
	 * Saves a person's request for access to an insight, to wait for a decision. An
	 * earlier request of theirs on the insight that still waits is marked old, in
	 * the same transaction.
	 *
	 * @param userId        the login id of the person the access is for
	 * @param userType      that person's login type
	 * @param projectId     the project that holds the insight
	 * @param requestReason why the access is asked for, or null
	 * @param insightId     the insight
	 * @param permission    the level asked for, as an {@link AccessPermissionEnum}
	 *                      id
	 * @param user          the signed in user, whose primary login is recorded as
	 *                      the one who submitted the request
	 * @throws IllegalArgumentException when the request cannot be saved
	 */
	public static void setUserAccessRequest(String userId, String userType, String projectId, String requestReason,
			String insightId, int permission, User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first do a delete
				// The person's request that still waits on this insight is marked OLD, so the
				// new one is the only one waiting
				String updateQ = "UPDATE INSIGHTACCESSREQUEST SET APPROVER_DECISION = 'OLD' WHERE REQUEST_USERID=? AND REQUEST_TYPE=? AND PROJECTID=? AND INSIGHTID=? AND APPROVER_DECISION='NEW_REQUEST'";
				AbstractSqlQueryUtil securityQueryUtil = securityDb.getQueryUtil();

				try {
					int index = 1;
					try (PreparedStatement updatePs = connection.prepareStatement(updateQ)) {
						updatePs.setString(index++, userId);
						updatePs.setString(index++, userType);
						updatePs.setString(index++, projectId);
						updatePs.setString(index++, insightId);
						updatePs.execute();

					}
				} catch (Exception e) {
					classLogger.error(
							"Failed to mark the earlier access requests of user {} for insight {} in project {} as old",
							Utility.cleanLogString(userId), Utility.cleanLogString(insightId),
							Utility.cleanLogString(projectId), e);
					throw new IllegalArgumentException(
							"An error occurred while marking old user access request with detailed message = "
									+ e.getMessage());
				}

				// grab user info who is submitting request
				Pair<String, String> requesterDetails = User.getPrimaryUserIdAndTypePair(user);

				// now we do the new insert
				String insertQ = "INSERT INTO INSIGHTACCESSREQUEST "
						+ "(ID, REQUEST_USERID, REQUEST_TYPE, REQUEST_TIMESTAMP, REQUEST_REASON, PROJECTID, INSIGHTID, PERMISSION, SUBMITTED_BY_USERID, SUBMITTED_BY_TYPE, APPROVER_DECISION) "
						+ "VALUES (?,?,?,?,?,?,?,?,?,?, 'NEW_REQUEST')";
				try {
					int index = 1;
					try (PreparedStatement insertPs = connection.prepareStatement(insertQ)) {
						insertPs.setString(index++, UUID.randomUUID().toString());
						insertPs.setString(index++, userId);
						insertPs.setString(index++, userType);
						insertPs.setTimestamp(index++, Utility.getCurrentSqlTimestampUTC());
						securityQueryUtil.setNullableLargeText(insertPs, index++, requestReason);
						insertPs.setString(index++, projectId);
						insertPs.setString(index++, insightId);
						insertPs.setInt(index++, permission);
						insertPs.setString(index++, requesterDetails.getValue0());
						insertPs.setString(index++, requesterDetails.getValue1());
						insertPs.execute();

					}
				} catch (Exception e) {
					classLogger.error("Failed to add the access request of user {} for insight {} in project {}",
							Utility.cleanLogString(userId), Utility.cleanLogString(insightId),
							Utility.cleanLogString(projectId), e);
					throw new IllegalArgumentException(
							"An error occurred while adding user access request detailed message = " + e.getMessage());
				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to save the access request of user {} for insight {} in project {}",
					Utility.cleanLogString(userId), Utility.cleanLogString(insightId),
					Utility.cleanLogString(projectId), e);
			throw new IllegalArgumentException(
					"An error occurred while saving the user access request with detailed message = " + e.getMessage());
		}
	}

}
