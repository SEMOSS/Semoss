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
import java.io.UnsupportedEncodingException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.google.gson.reflect.TypeToken;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.access.UserAccess;
import prerna.date.SemossDate;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.InsightAdministrator;
import prerna.engine.impl.SmssUtilities;
import prerna.notifications.NotificationDbUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.joins.IRelation;
import prerna.query.querystruct.joins.SubqueryRelationship;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;
import prerna.query.querystruct.selectors.QueryOpaqueSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.lexer.LexerException;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.parser.ParserException;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.EmailUtility;
import prerna.util.InsightsRDBMSUtils;
import prerna.util.InternalUtility;
import prerna.util.NotificationConstants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

public class SecurityProjectUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityProjectUtils.class);

	private static final String INSUFFICIENT_PRIVILEGES = "Insufficient privileges to modify this project's permissions.";
	private static final String NOT_HIGH_ENOUGH = "The user doesn't have the high enough permissions to modify this users project permission.";
	static final String PROJECT_GRANTEES_NEED_OWNER = "Only this project's owners can change which apps and engines "
			+ "can use it.";
	static final String PROJECT_GRANTEE_HAS_NO_ACCESS = "This app or engine does not currently have access to the "
			+ "project.";
	static final String PROJECT_GRANTEE_WRITE_FAILED = "An error occurred saving this access to the project";
	private static final String INSERT_PROJECT = "INSERT INTO PROJECT (PROJECTID, PROJECTNAME, TYPE, COST, GLOBAL, "
			+ "DISCOVERABLE, IS_TEMPLATE, HAS_CUSTOM_LOGIN, CREATEDBY, CREATEDBYTYPE, DATECREATED, DATELASTEDITED, "
			+ "PROJECTDISPLAYNAME) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)";
	private static final String UPDATE_PROJECT = "UPDATE PROJECT SET PROJECTNAME=?, TYPE=?, COST=?, GLOBAL=? "
			+ "WHERE PROJECTID=?";
	private static final String SELECT_STORED_INSIGHTS = "SELECT INSIGHTID, INSIGHTNAME, LAYOUT, GLOBAL, CACHEABLE, "
			+ "CACHEMINUTES, CACHECRON, CACHEDON, CACHEENCRYPT, RECIPE, SCHEMANAME FROM INSIGHT WHERE PROJECTID=?";
	private static final String SELECT_STORED_INSIGHT_META = "SELECT INSIGHTID, METAKEY, METAVALUE, METAORDER "
			+ "FROM INSIGHTMETA WHERE PROJECTID=?";
	// the most project ids one read of the project names looks up, as Oracle takes
	// no more than 1000 values in one IN list
	private static final int PROJECT_IDS_PER_READ = 500;

	/**
	 * Marks a project as a Digital Twin: an agent that holds copies of its owner's
	 * emails, chats and files, so it is shared with named people only. Only
	 * {@link #markDigitalTwin} writes it; {@link #updateProjectMetadata} never sets
	 * or clears it.
	 */
	public static final String DIGITAL_TWIN_METAKEY = "digital_twin";
	/** Why sharing a Digital Twin beyond named people is refused. */
	/**
	 * The metadata key that marks a WORKSPACE project as an external agent, one
	 * that runs outside the platform and is called over A2A. Like
	 * {@link #DIGITAL_TWIN_METAKEY} it is the platform's own mark:
	 * {@link #setExternalAgent} writes it and {@link #updateProjectMetadata} never
	 * does.
	 */
	public static final String EXTERNAL_AGENT_METAKEY = "external_agent";

	public static final String DIGITAL_TWIN_PEOPLE_ONLY = "A persona can only be shared with named people";

	/**
	 * A project's insights and their metadata as the security database keeps them,
	 * read together for its insights database.
	 */
	private record StoredProjectInsights(List<StoredInsight> insights, List<StoredInsightMeta> metadata) {
	}

	/**
	 * One of a project's insights as the security database keeps it.
	 */
	private record StoredInsight(String insightId, String insightName, String layout, boolean global, boolean cacheable,
			int cacheMinutes, String cacheCron, LocalDateTime cachedOn, boolean cacheEncrypt, String recipe,
			String schemaName) {
	}

	/**
	 * One metadata value of one of a project's insights as the security database
	 * keeps it.
	 */
	private record StoredInsightMeta(String insightId, String metaKey, String metaValue, int metaOrder) {
	}

	/**
	 * Registers a project in the security database from its smss file, as a project
	 * that is not public. Call {@link #addProject(String, boolean, User)} instead,
	 * which has the caller say whether the project is public.
	 *
	 * @param projectId the project
	 * @param user      the signed in user, recorded as the creator of a project not
	 *                  yet registered; or null when the platform registers the
	 *                  project
	 * @throws Exception when the insights database cannot be opened
	 */
	@Deprecated
	public static void addProject(String projectId, User user) throws Exception {
		// default project is not global
		addProject(projectId, false, user);
	}

	/**
	 * Registers a project in the security database from its smss file, with the
	 * insights of its insights database. A project that is registered already is
	 * left as it is, unless its smss file sets RELOAD_INSIGHTS.
	 *
	 * <p>
	 * The project's files and its insights database cannot be part of a security
	 * database transaction, so the work runs in this order:
	 * </p>
	 * <ol>
	 * <li>The insights database is opened: the loaded project's, or else the one
	 * its smss file names. A failure to open it is thrown, and nothing is written.
	 * A project whose type does not hold insights has none, so step 3 is
	 * skipped.</li>
	 * <li>A first security database transaction registers the project, or updates
	 * its name, type, cost and global flag when it is registered already. It
	 * commits before the insights are copied, so the project is registered even
	 * when its insights cannot be.</li>
	 * <li>A second security database transaction replaces the project's INSIGHT and
	 * INSIGHTMETA rows with the rows of the insights database and, on a reload,
	 * removes the user permissions and preferences of the insights that no longer
	 * exist. Either all of it is saved or none of it is.</li>
	 * <li>The insights database is closed unless it is the loaded project's, and on
	 * a reload the smss file's RELOAD_INSIGHTS is set to false.</li>
	 * </ol>
	 *
	 * <p>
	 * A failure of either security database transaction is logged, not thrown, and
	 * rolled back. When the project's row is not saved, the insights are not
	 * copied. When the insights are not saved, the project keeps the insight rows
	 * it had: none, for a new project. Step 4 still runs.
	 * </p>
	 *
	 * @param projectId the project
	 * @param global    whether the project is public, for a project not yet
	 *                  registered or reloaded
	 * @param user      the signed in user, recorded as the creator of a project not
	 *                  yet registered: creating one needs the creation rules and an
	 *                  id no engine has, and reloading one needs the user to be
	 *                  able to edit it; or null when the platform registers the
	 *                  project from its smss, which gives no one access to it
	 * @throws IllegalArgumentException when the user may not create or reload the
	 *                                  project, or an engine has the id of a new
	 *                                  project
	 * @throws Exception                when the insights database cannot be opened
	 */
	public static void addProject(String projectId, boolean global, User user) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String smssFile = InternalUtility.getProjectSmssPath(projectId) + "";
		Properties prop = Utility.loadProperties(smssFile);
		boolean isTemplate = Boolean.parseBoolean(prop.getProperty(Constants.IS_TEMPLATE, "false"));

		String alias = prop.getProperty(Constants.PROJECT_ALIAS);
		String projectName = alias == null ? projectId : alias;

		String smssDisplayName = prop.getProperty(Constants.PROJECT_DISPLAY_NAME);
		String displayName = smssDisplayName == null || smssDisplayName.trim().isEmpty() ? projectName
				: smssDisplayName;

		boolean reloadInsights = prop.containsKey(Constants.RELOAD_INSIGHTS)
				&& Boolean.parseBoolean(prop.get(Constants.RELOAD_INSIGHTS).toString());

		// TODO: we do not need cost for project
		String[] typeAndCost = new String[] { prop.getOrDefault(Constants.PROJECT_ENUM_TYPE, "") + "", "" };
		boolean projectExists = containsProjectId(projectId);
		if (projectExists && !reloadInsights) {
			classLogger.info("Security database already contains project with unique id = {}",
					Utility.cleanLogString(SmssUtilities.getUniqueName(prop)));
			return;
		}
		// A reload needs a user who can edit the project; a new project needs an id
		// no engine has and the creation rules. With no user the platform registers it
		if (user != null && projectExists) {
			ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		} else if (user != null) {
			requireNoEngineWithId(projectId);
			ResourceWriteAccess.requireProjectCreation(user, IProject.PROJECT_TYPE.fromSmss(prop), global);
		}

		classLogger.info("Security database going to add project with alias = {}", Utility.cleanLogString(projectName));

		// load just the insights database
		// first see if engine is already loaded
		boolean projectLoaded = false;
		IRDBMSEngine rne;
		if (Utility.projectLoaded(projectId)) {
			rne = Utility.getProject(projectId).getInsightDatabase();
			projectLoaded = true;
		} else if (IProject.PROJECT_TYPE.fromSmss(prop).holdsInsights()) {
			rne = ProjectHelper.loadInsightsEngine(prop, classLogger);
		} else {
			rne = null;
		}

		AbstractSqlQueryUtil securityQueryUtil = securityDb.getQueryUtil();
		String insertInsight = securityQueryUtil.createInsertPreparedStatementString("INSIGHT",
				new String[] { "PROJECTID", "INSIGHTID", "INSIGHTNAME", "GLOBAL", "EXECUTIONCOUNT", "CREATEDON",
						"LASTMODIFIEDON", "LAYOUT", "CACHEABLE", "CACHEMINUTES", "CACHECRON", "CACHEDON",
						"CACHEENCRYPT", "RECIPE", "SCHEMANAME" });
		String insertInsightMeta = securityQueryUtil.createInsertPreparedStatementString("INSIGHTMETA",
				new String[] { "PROJECTID", "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" });
		Timestamp timeStamp = Utility.getCurrentSqlTimestampUTC();

		// The insights database's columns, in the order bindInsight reads them
		SelectQueryStruct insightsQs = new SelectQueryStruct();
		insightsQs.addSelector(
				new QueryColumnSelector(InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.QUESTION_ID_COL));
		insightsQs.addSelector(new QueryColumnSelector(
				InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.QUESTION_NAME_COL));
		insightsQs.addSelector(new QueryColumnSelector(
				InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.QUESTION_LAYOUT_COL));
		insightsQs.addSelector(new QueryColumnSelector(
				InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.HIDDEN_INSIGHT_COL));
		insightsQs.addSelector(
				new QueryColumnSelector(InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.CACHEABLE_COL));
		insightsQs.addSelector(new QueryColumnSelector(
				InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.CACHE_MINUTES_COL));
		insightsQs.addSelector(
				new QueryColumnSelector(InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.CACHE_CRON_COL));
		insightsQs.addSelector(
				new QueryColumnSelector(InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.CACHED_ON_COL));
		insightsQs.addSelector(new QueryColumnSelector(
				InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.CACHE_ENCRYPT_COL));
		insightsQs.addSelector(new QueryColumnSelector(
				InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.QUESTION_PKQL_COL));
		insightsQs.addSelector(
				new QueryColumnSelector(InsightAdministrator.TABLE_NAME + "__" + InsightAdministrator.SCHEMA_NAME_COL));

		SelectQueryStruct metaQs = new SelectQueryStruct();
		metaQs.addSelector(new QueryColumnSelector("INSIGHTMETA__INSIGHTID"));
		metaQs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAKEY"));
		metaQs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAVALUE"));
		metaQs.addSelector(new QueryColumnSelector("INSIGHTMETA__METAORDER"));

		final int INSIGHT_BATCH_SIZE = 5000;
		// the project's row is committed on its own first, so the project is
		// registered even when its insights cannot be copied
		boolean projectSaved = false;
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				if (QueryExecutionUtility.queryOne(connection, "SELECT PROJECTID FROM PROJECT WHERE PROJECTID=?",
						statement -> statement.setString(1, projectId), rs -> rs.getString(1)) == null) {
					insertProject(connection, securityQueryUtil, projectId, projectName, displayName, typeAndCost[0],
							typeAndCost[1], global, isTemplate, user);
				} else {
					// update project properties anyway ... in case global was shifted for example
					updateProject(connection, securityQueryUtil, projectId, projectName, typeAndCost[0], typeAndCost[1],
							global);
				}
				return null;
			});
			projectSaved = true;
		} catch (Exception e) {
			classLogger.error("Failed to save the project row of project {}", Utility.cleanLogString(projectId), e);
		}
		// Saving the project row can change its type on every link it is part of, so
		// the kept links are read again
		CatalogDependencyLinks.markChanged();

		// the project's insights and their metadata, and on a reload the permissions
		// of insights that no longer exist, in a second transaction, so a failure
		// leaves the insight rows that were there
		if (projectSaved && rne != null) {
			try {
				QueryExecutionUtility.write(securityDb, connection -> {
					// on a reload, the insights with permissions now; an insight that still
					// exists keeps its permissions, and the others' are removed below
					Set<String> insightPermissionIds = new HashSet<>();
					if (reloadInsights) {
						classLogger.info("Reloading app. Retrieving existing insights with permissions");
						insightPermissionIds.addAll(QueryExecutionUtility.queryList(connection,
								"SELECT INSIGHTID FROM USERINSIGHTPERMISSION WHERE PROJECTID=?",
								statement -> statement.setString(1, projectId), rs -> rs.getString(1)));
					}

					QueryExecutionUtility.executeUpdate(connection, "DELETE FROM INSIGHT WHERE PROJECTID=?",
							statement -> statement.setString(1, projectId));
					int insights = QueryExecutionUtility.executeBatchFromQuery(connection, insertInsight, rne,
							insightsQs, INSIGHT_BATCH_SIZE, (statement, row) -> {
								String insightId = bindInsight(statement, row, projectId, timeStamp, securityQueryUtil);
								// an insight that still exists keeps its permissions
								insightPermissionIds.remove(insightId);
							});
					QueryExecutionUtility.executeUpdate(connection, "DELETE FROM INSIGHTMETA WHERE PROJECTID=?",
							statement -> statement.setString(1, projectId));
					int metaRows = QueryExecutionUtility.executeBatchFromQuery(connection, insertInsightMeta, rne,
							metaQs, INSIGHT_BATCH_SIZE,
							(statement, row) -> bindInsightMeta(statement, row, projectId, securityQueryUtil));
					classLogger.info("Saved {} insights and {} insight metadata rows", insights, metaRows);

					// need to remove existing insights w/ permissions that do not exist anymore
					if (!insightPermissionIds.isEmpty()) {
						classLogger.info("Removing insights with permissions that no longer exist");
						QueryExecutionUtility.executeBatch(connection,
								"DELETE FROM USERINSIGHTPERMISSION WHERE PROJECTID=? AND INSIGHTID=?",
								insightPermissionIds, (statement, deleteId) -> {
									statement.setString(1, projectId);
									statement.setString(2, deleteId);
								});
						QueryExecutionUtility.executeBatch(connection,
								"DELETE FROM USERINSIGHTPREFERENCE WHERE PROJECTID=? AND INSIGHTID=?",
								insightPermissionIds, (statement, deleteId) -> {
									statement.setString(1, projectId);
									statement.setString(2, deleteId);
								});
					}
					return null;
				});
			} catch (Exception e) {
				classLogger.error("Failed to save the insights of project {}", Utility.cleanLogString(projectId), e);
			}
		}
		// The access check asks whether a project exists, whether it is public and
		// which of its insights a person can open. With a user, addProjectOwner marks
		// the change once they hold the new project: until then the check lets them use
		// it as one being created. A reload gives no new grant, so it is marked here
		if (user == null || projectExists) {
			AccessChangeVersion.markChanged();
		}

		// close the connection to the insights
		// if the engine is not already loaded
		// since the open method will load it
		if (!projectLoaded && rne != null) {
			rne.close();
		}

		if (reloadInsights) {
			classLogger.info("Modifying force reload to false");
			try {
				InternalUtility.changePropertiesFileValue(smssFile, Constants.RELOAD_INSIGHTS, "false");
			} catch (IOException e) {
				classLogger.error("Failed to set RELOAD_INSIGHTS to false in the smss file of project {}",
						Utility.cleanLogString(projectId), e);
			}
		}

		classLogger.info("Finished adding project = {}", Utility.cleanLogString(projectId));
	}

	/**
	 * Binds an INSIGHT row from a row of the project's insights database.
	 *
	 * @param statement the insert into INSIGHT, whose parameters are set in the
	 *                  order addProject lists its columns
	 * @param row       the insight's row, with its columns in the order addProject
	 *                  selects them; a missing hidden flag is false, cacheable
	 *                  true, cache minutes -1 and cache encryption false
	 * @param projectId the project the insight is in
	 * @param timeStamp when the insight is recorded as created and last modified
	 * @param queryUtil the security database's query util, for its binders
	 * @return the insight's id
	 * @throws SQLException                 when a value cannot be bound
	 * @throws UnsupportedEncodingException when the recipe cannot be read as text
	 */
	private static String bindInsight(PreparedStatement statement, IHeadersDataRow row, String projectId,
			Timestamp timeStamp, AbstractSqlQueryUtil queryUtil) throws SQLException, UnsupportedEncodingException {
		// The values come in the order addProject selects them
		Object[] values = row.getValues();
		// grab the insight rdbms values
		int index = 0;
		String insightId = values[index++].toString();
		String insightName = values[index++].toString();
		String insightLayout = values[index++].toString();
		// The insights database keeps whether the insight is hidden
		Boolean isPrivate = (Boolean) values[index++];
		if (isPrivate == null) {
			isPrivate = false;
		}
		Boolean cacheable = (Boolean) values[index++];
		if (cacheable == null) {
			cacheable = true;
		}
		Integer cacheMinutes = (Integer) values[index++];
		if (cacheMinutes == null) {
			cacheMinutes = -1;
		}
		String cacheCron = (String) values[index++];
		SemossDate cachedOn = (SemossDate) values[index++];
		Boolean cacheEncrypt = (Boolean) values[index++];
		if (cacheEncrypt == null) {
			cacheEncrypt = false;
		}
		Object pixelObject = values[index++];
		String schemaName = (String) values[index++];

		int parameterIndex = 1;
		statement.setString(parameterIndex++, projectId);
		statement.setString(parameterIndex++, insightId);
		statement.setString(parameterIndex++, insightName);
		// GLOBAL is the opposite of hidden, and the insight starts with no
		// executions, created and last modified now
		statement.setBoolean(parameterIndex++, !isPrivate);
		statement.setLong(parameterIndex++, 0);
		statement.setTimestamp(parameterIndex++, timeStamp);
		statement.setTimestamp(parameterIndex++, timeStamp);
		statement.setString(parameterIndex++, insightLayout);
		statement.setBoolean(parameterIndex++, cacheable);
		statement.setInt(parameterIndex++, cacheMinutes);
		queryUtil.setNullableString(statement, parameterIndex++, cacheCron);
		if (cachedOn == null) {
			statement.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
		} else {
			statement.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
		}
		statement.setBoolean(parameterIndex++, cacheEncrypt);
		queryUtil.handleInsertionOfClob(statement.getConnection(), statement, pixelObject, parameterIndex++,
				securityGson);
		queryUtil.setNullableString(statement, parameterIndex++, schemaName);
		return insightId;
	}

	/**
	 * Binds an INSIGHTMETA row from a row of the project's insights database.
	 *
	 * @param statement the insert into INSIGHTMETA, whose parameters are set in the
	 *                  order addProject lists its columns
	 * @param row       the metadata row, with its insight id, key, value and order
	 * @param projectId the project the insight is in
	 * @param queryUtil the security database's query util, for its clob binder
	 * @throws SQLException                 when a value cannot be bound
	 * @throws UnsupportedEncodingException when the value cannot be read as text
	 */
	private static void bindInsightMeta(PreparedStatement statement, IHeadersDataRow row, String projectId,
			AbstractSqlQueryUtil queryUtil) throws SQLException, UnsupportedEncodingException {
		Object[] values = row.getValues();
		int parameterIndex = 1;
		statement.setString(parameterIndex++, projectId);
		statement.setString(parameterIndex++, values[0].toString());
		statement.setString(parameterIndex++, values[1].toString());
		// the value can be a clob, which goes in as it was read
		queryUtil.handleInsertionOfClob(statement.getConnection(), statement, row.getRawValues()[2], parameterIndex++,
				securityGson);
		statement.setInt(parameterIndex++, ((Number) values[3]).intValue());
	}

	/**
	 * Adds a project to the security database with its name as its display name.
	 * The project is not discoverable and not a template, and the user, when given,
	 * is recorded as its creator.
	 *
	 * @param projectId   the new project's id
	 * @param projectName its name, which is its display name too
	 * @param projectType its type, as a {@link IProject.PROJECT_TYPE} name
	 * @param projectCost its cost
	 * @param global      whether it is public
	 * @param user        the signed in user who creates it, or null when the
	 *                    platform registers it
	 */
	public static void addProject(String projectId, String projectName, String projectType, String projectCost,
			boolean global, User user) {
		addProject(projectId, projectName, projectName, projectType, projectCost, global, user);
	}

	/**
	 * Adds a project to the security database with a display name of its own. The
	 * project is not discoverable and not a template, and the user, when given, is
	 * recorded as its creator.
	 *
	 * @param projectId          the new project's id
	 * @param projectName        its name
	 * @param projectDisplayName its display name, or blank for its name
	 * @param projectType        its type, as a {@link IProject.PROJECT_TYPE} name
	 * @param projectCost        its cost
	 * @param global             whether it is public
	 * @param user               the signed in user who creates it, or null when the
	 *                           platform registers it
	 */
	public static void addProject(String projectId, String projectName, String projectDisplayName, String projectType,
			String projectCost, boolean global, User user) {
		addProject(projectId, projectName, projectDisplayName, projectType, projectCost, global, false, user);
	}

	/**
	 * Adds a new project to the security database. The project is not discoverable,
	 * and the user, when given, is recorded as its creator.
	 *
	 * <p>
	 * A user needs the creation rules: the publisher rule, the admin only rule for
	 * the project's type, and for a public project the admin only rule for making
	 * one public. A user, admins included, never creates a project with the id of
	 * an engine. With no user, the platform registers the project, which gives no
	 * one access to it.
	 *
	 * @param projectId          the new project's id
	 * @param projectName        its name
	 * @param projectDisplayName its display name, or blank for its name
	 * @param projectType        its type, as a {@link IProject.PROJECT_TYPE} name
	 * @param projectCost        its cost
	 * @param global             whether it is public
	 * @param isTemplate         whether it is a template
	 * @param user               the signed in user who creates it, or null when the
	 *                           platform registers it
	 * @throws IllegalArgumentException when the user may not create the project, or
	 *                                  an engine has its id
	 */
	public static void addProject(String projectId, String projectName, String projectDisplayName, String projectType,
			String projectCost, boolean global, boolean isTemplate, User user) {
		if (user != null) {
			requireNoEngineWithId(projectId);
		}
		ResourceWriteAccess.requireProjectCreation(user, projectTypeOf(projectType), global);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				insertProject(connection, securityDb.getQueryUtil(), projectId, projectName, projectDisplayName,
						projectType, projectCost, global, isTemplate, user);
				return null;
			});
			// The access check asks whether a project exists and whether it is public.
			// With a user, addProjectOwner marks the change once they hold the project:
			// until then the check lets them use it as one being created
			if (user == null) {
				AccessChangeVersion.markChanged();
			}
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to create the project and initialize project security records", e);
		}
	}

	/**
	 * Inserts a project's PROJECT row on the caller's connection, in its
	 * transaction. The project is not discoverable, has no login page of its own,
	 * was created and last edited now, and the user, when given, is recorded as its
	 * creator. A blank display name gives the project's name as its display name.
	 *
	 * @param connection         the security database connection, in the caller's
	 *                           transaction
	 * @param queryUtil          the security database's query util, for its binders
	 * @param projectId          the new project's id
	 * @param projectName        its name
	 * @param projectDisplayName its display name, or blank for its name
	 * @param projectType        its type, as a {@link IProject.PROJECT_TYPE} name
	 * @param projectCost        its cost
	 * @param global             whether it is public
	 * @param isTemplate         whether it is a template
	 * @param user               the user whose primary login is recorded as the
	 *                           creator, or null for a project with no creator
	 * @throws Exception when the row cannot be inserted
	 */
	private static void insertProject(Connection connection, AbstractSqlQueryUtil queryUtil, String projectId,
			String projectName, String projectDisplayName, String projectType, String projectCost, boolean global,
			boolean isTemplate, User user) throws Exception {
		QueryExecutionUtility.executeUpdate(connection, INSERT_PROJECT, ps -> {
			int parameterIndex = 1;
			ps.setString(parameterIndex++, projectId);
			queryUtil.setNullableString(ps, parameterIndex++, projectName);
			queryUtil.setNullableString(ps, parameterIndex++, projectType);
			queryUtil.setNullableString(ps, parameterIndex++, projectCost);
			ps.setBoolean(parameterIndex++, global);
			// DISCOVERABLE, IS_TEMPLATE and HAS_CUSTOM_LOGIN
			ps.setBoolean(parameterIndex++, false);
			ps.setBoolean(parameterIndex++, isTemplate);
			ps.setBoolean(parameterIndex++, false);
			// The creator is the user's primary login, or no one when the platform
			// registers the project
			if (user != null) {
				AuthProvider ap = user.getPrimaryLogin();
				AccessToken token = user.getAccessToken(ap);
				ps.setString(parameterIndex++, token.getId());
				ps.setString(parameterIndex++, ap.toString());
			} else {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			}
			ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
			ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
			if (projectDisplayName == null || projectDisplayName.trim().isEmpty()) {
				queryUtil.setNullableString(ps, parameterIndex++, projectName);
			} else {
				ps.setString(parameterIndex++, projectDisplayName);
			}
		});
	}

	/**
	 * The project type a type name stands for: a blank name is an INSIGHTS project,
	 * as in an smss, and a name that is no type is none.
	 *
	 * @param projectType the type name, or null
	 * @return the type, or null when the name is no project type
	 */
	private static IProject.PROJECT_TYPE projectTypeOf(String projectType) {
		if (projectType == null || projectType.isBlank()) {
			return IProject.PROJECT_TYPE.INSIGHTS;
		}
		try {
			return IProject.PROJECT_TYPE.valueOf(projectType.trim());
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * Makes the user who created a new project its owner, with an OWNER row for
	 * each of their logins that records them as the person who gave it. The project
	 * must be new: created by this user, with no one given access to it yet. In an
	 * admin operation, or the platform's own work, the user is made the owner of
	 * any project.
	 *
	 * @param user      the signed in user who created the project
	 * @param projectId the project
	 * @throws IllegalArgumentException when there is no user, the project already
	 *                                  has access given out, or the user did not
	 *                                  create it
	 */
	public static void addProjectOwner(User user, String projectId) {
		if (user == null) {
			throw new IllegalArgumentException("A signed in user is needed to own project " + projectId);
		}
		ResourceWriteAccess.requireNewOwner(user, PermissionTargetResource.project(projectId));
		Pair<String, String> userDetails = User.getPrimaryUserIdAndTypePair(user);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "INSERT INTO PROJECTPERMISSION (USERID, TYPE, PERMISSION, PROJECTID, PERMISSIONGRANTEDBY, "
				+ "PERMISSIONGRANTEDBYTYPE, DATEADDED) VALUES (?,?,?,?,?,?,?)";
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			try {
				QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, login.getValue0());
					ps.setString(parameterIndex++, login.getValue1());
					ps.setInt(parameterIndex++, AccessPermissionEnum.OWNER.getId());
					ps.setString(parameterIndex++, projectId);
					ps.setString(parameterIndex++, userDetails.getValue0());
					ps.setString(parameterIndex++, userDetails.getValue1());
					ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
				});
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to add project owner", e);
			}
		}
		// The owner's grant decides what they can use, so the access and limits
		// cached on this server are read again
		AccessChangeVersion.markChanged();
	}

	/**
	 * Updates a project's name, type, cost and global flag in the security
	 * database, in a transaction of its own, and has the cached access and the kept
	 * dependency links read again. A failure of the database is logged, not thrown.
	 *
	 * @param projectID   the project
	 * @param projectName its name
	 * @param projectType its type, as a {@link IProject.PROJECT_TYPE} name
	 * @param projectCost its cost
	 * @param global      whether it is public
	 */
	static void updateProject(String projectID, String projectName, String projectType, String projectCost,
			boolean global) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				updateProject(connection, securityDb.getQueryUtil(), projectID, projectName, projectType, projectCost,
						global);
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update project properties in the security database", e);
		} finally {
			// A new project type is written on every link the project is part of, so the
			// kept links are read again
			CatalogDependencyLinks.markChanged();
			// Anyone can read a public project, so the cached access is read again
			AccessChangeVersion.markChanged();
		}
	}

	/**
	 * Updates a project's name, type, cost and global flag on the caller's
	 * connection, in its transaction. A project type is kept current on the
	 * project's dependency links too, the links it has and the links to it
	 * ({@link SecurityCatalogDependencyUtils#updateProjectType}), and the caller
	 * marks the links changed once its transaction has committed
	 * ({@link CatalogDependencyLinks#markChanged()}).
	 *
	 * @param connection  the security database connection, in the caller's
	 *                    transaction
	 * @param queryUtil   the security database's query util, for its binders
	 * @param projectId   the project
	 * @param projectName its name
	 * @param projectType its type, as a {@link IProject.PROJECT_TYPE} name
	 * @param projectCost its cost
	 * @param global      whether it is public
	 * @throws Exception when the project or its links cannot be updated
	 */
	private static void updateProject(Connection connection, AbstractSqlQueryUtil queryUtil, String projectId,
			String projectName, String projectType, String projectCost, boolean global) throws Exception {
		QueryExecutionUtility.executeUpdate(connection, UPDATE_PROJECT, ps -> {
			int parameterIndex = 1;
			queryUtil.setNullableString(ps, parameterIndex++, projectName);
			queryUtil.setNullableString(ps, parameterIndex++, projectType);
			queryUtil.setNullableString(ps, parameterIndex++, projectCost);
			ps.setBoolean(parameterIndex++, global);
			ps.setString(parameterIndex++, projectId);
		});
		SecurityCatalogDependencyUtils.updateProjectType(connection, projectId, projectType);
	}

	/**
	 * Records that a project was last edited now. A failure of the database is
	 * logged, not thrown.
	 *
	 * @param projectID the project
	 */
	public static void updateProjectLastEditedDate(String projectID) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "UPDATE PROJECT SET DATELASTEDITED=? WHERE PROJECTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
				int parameterIndex = 1;
				ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
				ps.setString(parameterIndex++, projectID);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update project last edited date", e);
		}
	}

	/**
	 * Builds a new insights database for the project in the given folder from the
	 * insights and insight metadata stored in the security database, and returns
	 * its file once the database is closed.
	 *
	 * <p>
	 * The new insights database is a separate engine, so it cannot share a
	 * transaction with the security database. It is created first; then the
	 * project's insights and their metadata are read from the security database
	 * together, in one read transaction, before anything is written to it. The
	 * insights are written in one write, then the metadata in another. When that
	 * read fails, or an insight cannot be written, no insight is saved, the new
	 * database is closed, its file is deleted, and an
	 * {@link IllegalArgumentException} is thrown. An insight with no recipe is
	 * skipped. When the metadata cannot be written, none of it is saved, the
	 * failure is logged and the file is returned without it.
	 * </p>
	 *
	 * @param user       the signed in user, who needs to be able to edit the
	 *                   project, or null for the platform's own work
	 * @param projectId  the project
	 * @param folderPath the folder the new insights database is made in
	 * @return the new insights database's file
	 * @throws IllegalArgumentException when the user cannot edit the project
	 * @throws Exception                when the new insights database cannot be
	 *                                  made
	 */
	public static File createInsightsDatabase(User user, String projectId, String folderPath) throws Exception {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		IProject project = Utility.getProject(projectId);
		RdbmsTypeEnum insightType = project.getInsightDatabase().getQueryUtil().getDbType();

		IRDBMSEngine newInsightDatabase = InsightsRDBMSUtils.generateInsightsDatabase(projectId, insightType,
				folderPath);
		InsightsRDBMSUtils.runInsightCreateTableQueries(newInsightDatabase);

		InsightAdministrator admin = new InsightAdministrator(newInsightDatabase);
		StoredProjectInsights stored;
		try {
			// the insights and their metadata are read together, before anything is
			// written to the new database
			stored = QueryExecutionUtility.read(securityDb,
					connection -> readStoredInsights(connection, securityDb.getDatabaseZoneId(), projectId));
			List<StoredInsight> insights = stored.insights();

			// every insight is written in one write, so a failure writes none of them
			QueryExecutionUtility.write(newInsightDatabase, connection -> {
				try (PreparedStatement insertPs = connection.prepareStatement(admin.getAddInsightSql())) {
					for (StoredInsight insight : insights) {
						String pixelRecipe = insight.recipe();
						List<String> pixelList = null;

						// The recipe is a JSON list of pixel strings, or empty or the text null
						// when there is none; each string is split into its single steps
						if (pixelRecipe != null && !pixelRecipe.isEmpty() && !pixelRecipe.equals("null")) {
							List<Object> pixel = securityGson.fromJson(pixelRecipe, new TypeToken<List<Object>>() {
							}.getType());
							int pixelSize = pixel.size();
							pixelList = new ArrayList<>(pixelSize);
							for (int i = 0; i < pixelSize; i++) {
								String pixelString = pixel.get(i).toString();
								List<String> breakdown;
								try {
									breakdown = PixelUtility.parsePixel(pixelString);
									pixelList.addAll(breakdown);
								} catch (ParserException | LexerException | IOException e) {
									classLogger.error("Failed to parse a recipe step of insight {} in project {}",
											insight.insightId(), projectId, e);
									throw new IllegalArgumentException("Error occurred parsing the pixel expression");
								}
							}
						} else {
							classLogger.warn("Cannot write insight id '{}' with no pixel recipe", insight.insightId());
							continue;
						}

						admin.batchInsight(insertPs, insight.insightId(), insight.insightName(), insight.layout(),
								pixelList, insight.global(), insight.cacheable(), insight.cacheMinutes(),
								insight.cacheCron(), insight.cachedOn(), insight.cacheEncrypt(), insight.schemaName());
					}
					insertPs.executeBatch();
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to build the insights database of project {}", projectId, e);
			try {
				newInsightDatabase.close();
			} catch (Exception closeException) {
				classLogger.error("Failed to close the insights database of project {} after a failed build", projectId,
						closeException);
			}
			// The new database's file path is the HOSTNAME of its smss, and the file of a
			// failed build is deleted
			String databaseFileLocation = newInsightDatabase.getSmssProp().getProperty(AbstractSqlQueryUtil.HOSTNAME);
			File databaseFile = new File(databaseFileLocation);
			if (databaseFile.exists() && databaseFile.isFile()) {
				databaseFile.delete();
			}
			throw new IllegalArgumentException("Error occurred creating the insights database");
		}

		// The metadata is written in a write of its own: it is not as important as the
		// insights, so a failure is logged and the database is kept without it
		List<StoredInsightMeta> metadata = stored.metadata();
		try {
			QueryExecutionUtility.write(newInsightDatabase, connection -> {
				try (PreparedStatement insertPs = connection.prepareStatement(admin.getAddInsightMetaSql())) {
					for (StoredInsightMeta meta : metadata) {
						admin.batchInsightMetadata(insertPs, meta.insightId(), meta.metaKey(), meta.metaValue(),
								meta.metaOrder());
					}
					insertPs.executeBatch();
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to write the insight metadata to the new insights database of project {}",
					projectId, e);
		}

		// close the db so we can move it
		newInsightDatabase.close();

		String databaseFileLocation = newInsightDatabase.getSmssProp().getProperty(AbstractSqlQueryUtil.HOSTNAME);
		File databaseFile = new File(databaseFileLocation);
		return databaseFile;
	}

	/**
	 * Reads a project's insights and their metadata on the caller's connection, in
	 * its transaction, with each value converted as a query of the security
	 * database converts it.
	 *
	 * @param connection     the security database connection
	 * @param databaseZoneId the security database's time zone, for when an insight
	 *                       was cached
	 * @param projectId      the project whose insights are read
	 * @return the project's insights and their metadata
	 * @throws Exception when either query fails
	 */
	private static StoredProjectInsights readStoredInsights(Connection connection, ZoneId databaseZoneId,
			String projectId) throws Exception {
		List<StoredInsight> insights = QueryExecutionUtility.queryList(connection, SELECT_STORED_INSIGHTS,
				ps -> ps.setString(1, projectId), rs -> {
					Timestamp cachedOn = rs.getTimestamp(8);
					return new StoredInsight(rs.getString(1), rs.getString(2), rs.getString(3), rs.getBoolean(4),
							rs.getBoolean(5), rs.getInt(6), rs.getString(7),
							cachedOn == null ? null
									: new SemossDate(cachedOn, databaseZoneId, "yyyy-MM-dd HH:mm:ss")
											.getLocalDateTime(),
							rs.getBoolean(9), rs.getString(10), rs.getString(11));
				});
		List<StoredInsightMeta> metadata = QueryExecutionUtility.queryList(connection, SELECT_STORED_INSIGHT_META,
				ps -> ps.setString(1, projectId),
				rs -> new StoredInsightMeta(rs.getString(1), rs.getString(2), rs.getString(3), rs.getInt(4)));
		return new StoredProjectInsights(insights, metadata);
	}

	/**
	 * Get the name of a project, which its smss file calls the project alias.
	 *
	 * @param id the project id
	 * @return the project name, or null when there is no project with the id
	 */
	public static String getProjectAliasForId(String id) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// String query = "SELECT PROJECTNAME FROM PROJECT WHERE PROJECTID='" + id +
		// "'";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb, query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", id));
		List<String> results = QueryExecutionUtility.flushToListString(securityDb, qs);
		if (results.isEmpty()) {
			return null;
		}
		return results.get(0);
	}

	/**
	 * Get the display name for a project id. Falls back to canonical name
	 * (PROJECTNAME) if display name is null or blank.
	 *
	 * @param id the project id
	 * @return the display name, or the project name when the display name is blank;
	 *         null when there is no project with the id
	 */
	public static String getProjectDisplayNameForId(String id) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", id));
		List<Object[]> results = QueryExecutionUtility.flushRsToListOfObjArray(securityDb, qs);
		if (results.isEmpty()) {
			return null;
		}
		Object[] row = results.get(0);
		String displayName = row[0] != null ? row[0].toString() : null;
		String canonicalName = row[1] != null ? row[1].toString() : null;
		if (displayName == null || displayName.trim().isEmpty()) {
			return canonicalName;
		}
		return displayName;
	}

	/**
	 * Get the catalog type (PROJECT.TYPE, e.g. SKILL / WORKSPACE / CODE) for a
	 * project id. Returns null when the project row does not exist. This is a
	 * single securitydb query - unlike {@code Utility.getProject(id)} it never
	 * force-loads the project, so it is safe for validation loops.
	 *
	 * @param id project id
	 * @return the PROJECT.TYPE value, or null when the project is not cataloged
	 */
	public static String getProjectTypeForId(String id) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", id));
		List<String> results = QueryExecutionUtility.flushToListString(securityDb, qs);
		if (results.isEmpty()) {
			return null;
		}
		return results.get(0);
	}

	/**
	 * Set the display name for a project. Only a user who is the project owner on a
	 * grant of their own can perform this action.
	 *
	 * @param user           the signed in user
	 * @param projectId      the project
	 * @param newDisplayName the display name, which cannot be blank
	 * @return true when the display name is saved
	 * @throws IllegalAccessException when the user is not an owner of the project
	 */
	public static boolean setProjectDisplayName(User user, String projectId, String newDisplayName)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to change the project display name. Only the owner can perform this action.");
		}
		if (newDisplayName == null || newDisplayName.trim().isEmpty()) {
			throw new IllegalArgumentException("Display name cannot be null or blank.");
		}

		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET PROJECTDISPLAYNAME=? WHERE PROJECTID=?",
					ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, newDisplayName);
						ps.setString(parameterIndex++, projectId);
					});
		} catch (Exception e) {
			classLogger.error("Failed to update project display name", e);
			throw new IllegalArgumentException("An error occurred updating the project display name");
		}

		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_DISPLAY_NAME_UPDATE, projectId,
				newDisplayName, Map.of("field", "displayName", "displayName", newDisplayName));
		return true;
	}

	/**
	 * Lists the projects one of the user's logins holds a grant on, together with
	 * every public project. Team grants are not counted.
	 *
	 * @param user the user; their logins come from the session
	 * @return the project ids, each once and in order
	 */
	public static List<String> getFullUserProjectIds(User user) {
		List<String> databaseList = SecurityUserProjectUtils.getFullUserProjectIds(user);
		databaseList.addAll(getGlobalProjectIds());
		return databaseList.stream().distinct().sorted().collect(Collectors.toList());
	}

	/**
	 * Lists every public project.
	 *
	 * @return the project ids, or an empty set when no project is public
	 */
	public static Set<String> getGlobalProjectIds() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		return QueryExecutionUtility.flushToSetString(securityDb, qs, false);
	}

	/**
	 * Lists the ids of every project on the server, of every type.
	 *
	 * @return the project ids
	 */
	public static List<String> getAllProjectIds() {
		return getAllProjectIds(null);
	}

	/**
	 * Lists the ids of every project on the server that has one of the given
	 * project types.
	 *
	 * @param projectTypes the project types to list, as PROJECT.TYPE holds them;
	 *                     null or empty lists the projects of every type
	 * @return the project ids
	 */
	public static List<String> getAllProjectIds(List<String> projectTypes) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__TYPE", "==", projectTypes));
		}
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Reads the project's portal details: whether the project is published, and the
	 * URL of its portal folder.
	 *
	 * @param projectId the project, which is loaded if it is not already
	 * @return {@code project_is_published}, whether the project is published, and
	 *         {@code project_portal_url}, the URL of the portal folder
	 */
	public static Map<String, Object> getProjectPortalDetailsMap(String projectId) {
		Map<String, Object> portalDetails = new HashMap<>();

		IProject project = Utility.getProject(projectId);
		portalDetails.put("project_is_published", project.isPublished());
		String url = Utility.getApplicationUrl() + "/" + Utility.getPublicHomeFolder() + "/" + projectId + "/"
				+ Constants.PORTALS_FOLDER + "/";
		portalDetails.put("project_portal_url", url);
		return portalDetails;
	}

	/**
	 * Reads the markdown page of a project from its metadata. It is given to
	 * everyone who can view the project, on a grant of their own, through a team or
	 * because it is public, and to anyone when the project is discoverable or has
	 * no discoverable flag.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @return the markdown, or null when the project has none or the user may not
	 *         read it
	 */
	public static String getProjectMarkdown(User user, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", Constants.MARKDOWN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__PROJECTID", "==", projectId));
		// Someone who cannot view the project reads the page only when the project is
		// discoverable, where no flag counts as discoverable
		if (!userCanViewProject(user, projectId)) {
			SelectQueryStruct discoverable = new SelectQueryStruct();
			discoverable.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
			discoverable.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__DISCOVERABLE", "==",
					Arrays.asList(true, null), PixelDataType.BOOLEAN));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECTMETA__PROJECTID", "==", discoverable));
		}
		return QueryExecutionUtility.flushToString(securityDb, qs);
	}

	/**
	 * Get one login's own grant level on a project: the grant with its id and its
	 * login type that has not ended.
	 *
	 * @param userId    the login's id
	 * @param userType  the login's type, such as {@code NATIVE}; null matches the
	 *                  id under any type
	 * @param projectId the project
	 * @return the level's id, or null when the login holds no grant
	 */
	public static Integer getUserProjectPermission(String userId, String userType, String projectId) {
		return SecurityUserProjectUtils.getUserProjectPermission(userId, userType, projectId);
	}

	/**
	 * Reads the level each login holds on a project, from the grant with its id and
	 * its login type that has not ended.
	 *
	 * @param logins    the logins, each its id and its login type; a null type
	 *                  matches the id under any type
	 * @param projectId the project
	 * @return each login's level id, for the logins with a grant
	 */
	public static Map<Pair<String, String>, Integer> getUserProjectPermissions(List<Pair<String, String>> logins,
			String projectId) {
		try (IRawSelectWrapper wrapper = getUserProjectPermissionsWrapper(logins, projectId)) {
			return readLevelsOfLogins(logins, wrapper);
		} catch (Exception e) {
			classLogger.error("Failed to retrieve user project permissions", e);
		}
		return new HashMap<>();
	}

	/**
	 * Reads the grants that some logins hold on a project.
	 *
	 * @param logins    the logins, each its id and its login type; a null type
	 *                  matches the id under any type
	 * @param projectId the project
	 * @return rows of USERID, TYPE and PERMISSION
	 * @throws Exception when the query fails
	 */
	public static IRawSelectWrapper getUserProjectPermissionsWrapper(List<Pair<String, String>> logins,
			String projectId) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__USERID"));
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__TYPE"));
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(getLoginsGrantsFilter("PROJECTPERMISSION", logins));
		IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		return wrapper;
	}

	/**
	 * Whether the security database has a project with this id.
	 *
	 * @param projectId the project id to look for
	 * @return whether the project exists; false as well when the lookup fails
	 */
	public static boolean projectExists(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to check whether project exists", e);
		}
		return exists;
	}

	/**
	 * Whether a project is public, so that anyone on this instance can view it.
	 *
	 * @param projectId the project
	 * @return whether the project is public; false as well when it does not exist
	 *         or the lookup fails
	 */
	public static boolean projectIsGlobal(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// String query = "SELECT ENGINEID FROM ENGINE WHERE GLOBAL=TRUE and ENGINEID='"
		// + engineId + "'";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb, query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		boolean isGlobal = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			isGlobal = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to determine whether project is global", e);
		}
		return isGlobal;
	}

	/**
	 * Determine whether a project has been explicitly enabled as a template.
	 *
	 * @param projectId project identifier
	 * @return {@code true} only when the persisted template flag is true
	 */
	public static boolean projectIsTemplate(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__IS_TEMPLATE", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		boolean isTemplate = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			isTemplate = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to determine whether project is enabled as a template", e);
		}
		return isTemplate;
	}

	/**
	 * Whether a project has a login page of its own in its portal, so its portal is
	 * served to signed out visitors for them to sign in there. A project without
	 * one is served only to signed in users who can view it.
	 *
	 * @param projectId the project
	 * @return true only when the project's custom login flag is true; false when
	 *         the flag cannot be read
	 */
	public static boolean projectHasCustomLogin(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__HAS_CUSTOM_LOGIN", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			return wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Could not read whether project {} has a custom login page",
					Utility.cleanLogString(projectId), e);
			return false;
		}
	}

	/**
	 * Determine whether a user may clone a project. The project's owners can always
	 * clone it; anyone else must be able to view the project, and its owner must
	 * have enabled it as a template.
	 *
	 * @param user      current user
	 * @param projectId project identifier
	 * @return whether the user may clone the project
	 */
	public static boolean userCanCloneProject(User user, String projectId) {
		return userIsOwner(user, projectId) || (userCanViewProject(user, projectId) && projectIsTemplate(projectId));
	}

	/**
	 * Reads back a PROJECT timestamp column that holds a timestamp.
	 *
	 * The columns these queries target are written with
	 * {@link Utility#getCurrentSqlTimestampUTC()}, which stores the UTC wall clock
	 * with no offset attached to it. Reading the value straight off the result set
	 * returns those same fields, so what comes back compares directly against
	 * another UTC wall clock with no zone applied on either side. Going through a
	 * query wrapper instead would attach a zone on the way out and shift the value
	 * by that zone's offset.
	 *
	 * @param projectId project to read the timestamp for
	 * @param selectQ   single column select taking the project id as its only
	 *                  parameter
	 * @param label     name of the timestamp, used when logging a failure
	 * @return the stored UTC wall clock, or null when the project has no row or the
	 *         column is empty
	 */
	private static LocalDateTime getProjectUtcTimestamp(String projectId, String selectQ, String label) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			return QueryExecutionUtility.queryOne(securityDb, selectQ, ps -> ps.setString(1, projectId), rs -> {
				Timestamp storedValue = rs.getTimestamp(1);
				if (storedValue != null) {
					return storedValue.toLocalDateTime();
				}
				return null;
			});
		} catch (Exception e) {
			classLogger.error("Failed to retrieve the {} timestamp for project '{}'", label, projectId, e);
		}
		return null;
	}

	/**
	 * The cluster timestamp for this project's portal: when a container last
	 * reported changing the portal content.
	 *
	 * @param projectId project to read the timestamp for
	 * @return the UTC wall clock of the last reported change, or null when no
	 *         container has reported one
	 */
	public static LocalDateTime getPortalPublishedTimestamp(String projectId) {
		String selectQ = "SELECT PORTALPUBLISHED FROM PROJECT WHERE PROJECTID=?";
		return getProjectUtcTimestamp(projectId, selectQ, "portal published");
	}

	/**
	 * Gives a project a cluster timestamp for its portal when it does not have one.
	 *
	 * A container works out whether the portal copy it serves is current by
	 * comparing the cluster timestamp against its own local timestamp, so the
	 * comparison needs both to exist. A project that has never had a content change
	 * reported has no cluster timestamp, and nothing about the folder itself
	 * records when it last changed, which leaves every container free to keep
	 * serving whatever it published first. Recording the current time supplies the
	 * reference point that later comparisons work from, and reads as a change to
	 * any container whose local timestamp is older, resyncing those containers
	 * once.
	 *
	 * Only PORTALPUBLISHED is written. The user columns stay empty because no user
	 * asked for this, and DATELASTEDITED is untouched because nothing was edited.
	 * The IS NULL guard leaves the value to whichever container gets there first,
	 * so containers racing to record it settle on one time rather than overwriting
	 * each other.
	 *
	 * @param projectId project to give a cluster timestamp
	 * @return true when the project carries a cluster timestamp afterwards,
	 *         including when another container recorded it first, false when it
	 *         could not be written
	 */
	public static boolean initPortalPublishedTimestamp(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String updateQ = "UPDATE PROJECT SET PORTALPUBLISHED=? WHERE PROJECTID=? AND PORTALPUBLISHED IS NULL";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, updateQ, ps -> {
				ps.setTimestamp(1, Utility.getCurrentSqlTimestampUTC());
				ps.setString(2, projectId);
			});
			return true;
		} catch (Exception e) {
			classLogger.error("Failed to record an initial cluster timestamp for project '{}'", projectId, e);
			return false;
		}
	}

	/**
	 * Moves the cluster timestamp for this project's portal to now, recording that
	 * the portal content changed.
	 *
	 * Every other container compares this against its own local timestamp for when
	 * it last published the portal into public_home, to decide whether the copy it
	 * serves is still current. This is the db write on its own; routes reporting a
	 * write go through ProjectPortalsHelper, which owns when a change counts as
	 * one.
	 *
	 * @param user      user performing the write, who needs to be able to edit the
	 *                  project
	 * @param projectId project that was written to
	 * @throws IllegalArgumentException when the user cannot edit the project
	 */
	public static void setPortalPublish(User user, String projectId) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		AccessToken token = user.getAccessToken(user.getPrimaryLogin());
		String updateQ = "UPDATE PROJECT SET DATELASTEDITED=?, PORTALPUBLISHED=?, PORTALPUBLISHEDUSER=?, PORTALPUBLISHEDTYPE=? WHERE PROJECTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, updateQ, ps -> {
				int i = 1;
				ps.setTimestamp(i++, Utility.getCurrentSqlTimestampUTC());
				ps.setTimestamp(i++, Utility.getCurrentSqlTimestampUTC());
				ps.setString(i++, token.getId());
				ps.setString(i++, token.getProvider().toString());
				ps.setString(i++, projectId);
			});
		} catch (Exception e) {
			classLogger.error("Failed to update project portal published status", e);
		}
	}

	/**
	 * The cluster timestamp for this project's custom reactors: when a container
	 * last reported compiling them.
	 *
	 * @param projectId project to read the timestamp for
	 * @return the UTC wall clock of the last reported compilation, or null when no
	 *         container has reported one
	 */
	public static LocalDateTime getReactorCompilationTimestamp(String projectId) {
		String selectQ = "SELECT REACTORSCOMPILED FROM PROJECT WHERE PROJECTID=?";
		return getProjectUtcTimestamp(projectId, selectQ, "reactor compilation");
	}

	/**
	 * Records that the project's reactors were compiled now, by the user's primary
	 * login. The user needs to be able to edit the project.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @throws IllegalArgumentException when the user cannot edit the project
	 */
	public static void setReactorCompilation(User user, String projectId) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		AccessToken token = user.getAccessToken(user.getPrimaryLogin());
		String updateQ = "UPDATE PROJECT SET REACTORSCOMPILED=?, REACTORSCOMPILEDUSER=?, REACTORSCOMPILEDTYPE=? WHERE PROJECTID=?";
		try {
			QueryExecutionUtility.executeUpdate(securityDb, updateQ, ps -> {
				int i = 1;
				ps.setTimestamp(i++, Utility.getCurrentSqlTimestampUTC());
				ps.setString(i++, token.getId());
				ps.setString(i++, token.getProvider().toString());
				ps.setString(i++, projectId);
			});
		} catch (Exception e) {
			classLogger.error("Failed to update project reactor compilation timestamp", e);
		}
	}

	/**
	 * Whether the user is an owner of the project, which the UI calls Author.
	 * Grants that have ended do not count.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return whether the user is an owner of the project now, directly or through
	 *         a team; see {@link CurrentPermissionLevel}
	 */
	public static boolean userIsOwner(User user, String projectId) {
		return CurrentPermissionLevel.isOwner(user, PermissionTargetResource.project(projectId));
	}

	/**
	 * Whether the user can view the project: it is public, or the user or one of
	 * their teams holds a grant on it.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return whether the user can view the project
	 */
	public static boolean userCanViewProject(User user, String projectId) {
		return SecurityUserProjectUtils.userCanViewProject(user, projectId)
				|| SecurityGroupProjectUtils.userGroupCanViewProject(user, projectId);
	}

	/**
	 * The user's access level on the project now, for a request that checks several
	 * things against one reading of it. It is the highest level among the grants in
	 * effect, given to the user directly or to a team they are in, as
	 * {@link #userCanEditProject} reads it, or read-only on a public project they
	 * have no grant on, as {@link #userCanViewProject} allows. A grant that has
	 * ended does not count, and is not removed.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return the level, or null when the user has no access to the project
	 */
	public static AccessPermissionEnum getCurrentUserProjectLevel(User user, String projectId) {
		UserAccess access = getCurrentUserProjectAccess(user, projectId);
		return access == null ? null : access.level();
	}

	/**
	 * The level a person holds on the project now, for a person who need not be
	 * signed in: the highest among their own grant and the grants of the custom
	 * teams they are in. Login provider groups are known only from a signed in
	 * session, so their grants are not counted, and neither is the project being
	 * public.
	 *
	 * @param userId    the person's login id
	 * @param userType  the login's type, such as NATIVE
	 * @param projectId the project
	 * @return the level, or null when the person holds none now
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	public static AccessPermissionEnum getCurrentProjectLevelOfPerson(String userId, String userType,
			String projectId) {
		Integer levelId = CurrentPermissionLevel.levelIdOf(userId, userType,
				PermissionTargetResource.project(projectId));
		return levelId == null ? null : AccessPermissionEnum.getLevelByIdOrNull(levelId);
	}

	/**
	 * The user's access on the project now, as {@link #getCurrentUserProjectLevel}
	 * reads it, and where it comes from: their own grant, the team whose grant
	 * gives the highest level, or the project being public.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return the access, or null when the user has no access to the project
	 */
	public static UserAccess getCurrentUserProjectAccess(User user, String projectId) {
		if (user == null) {
			return null;
		}
		return CurrentPermissionLevel.toUserAccess(
				CurrentPermissionLevel.levelAndTeamOfOrNullOnError(user, PermissionTargetResource.project(projectId)),
				() -> projectIsGlobal(projectId));
	}

	/**
	 * Whether the user can edit the project, as an editor or an owner. Grants that
	 * have ended do not count.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return whether the user is an editor or an owner of the project now,
	 *         directly or through a team; see {@link CurrentPermissionLevel}
	 */
	public static boolean userCanEditProject(User user, String projectId) {
		return CurrentPermissionLevel.canEdit(user, PermissionTargetResource.project(projectId));
	}

	/**
	 * The level a person asked for on the project, in their request that waits for
	 * a decision.
	 *
	 * @param userId    the person's id
	 * @param userType  the person's login type, or null to match the id alone
	 * @param projectId the project
	 * @return the level's id, or null when no request of theirs waits
	 */
	public static Integer getUserAccessRequestProjectPermission(String userId, String userType, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__PERMISSION"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__REQUEST_USERID", "==", userId));
		if (!ValueUtils.isBlank(userType)) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__REQUEST_TYPE", "==", userType));
		}
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__PROJECTID", "==", projectId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		return QueryExecutionUtility.flushToInteger(securityDb, qs);
	}

	/**
	 * The highest level the user's own grants give on a project, across all their
	 * logins. Team grants are not counted, and a user with no grant counts as
	 * Read-Only.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project
	 * @return the level's id; Read-Only when the user has no grant or the lookup
	 *         fails
	 */
	static int getMaxUserProjectPermission(User user, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
		// Ascending ids put the highest level first, and a user with no grant counts
		// as Read-Only
		qs.addOrderBy(new QueryColumnOrderBySelector("PROJECTPERMISSION__PERMISSION"));
		int maxPermission = AccessPermissionEnum.READ_ONLY.getId();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object val = wrapper.next().getValues()[0];
				if (val != null) {
					maxPermission = ((Number) val).intValue();
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to retrieve project permission from user access request", e);
		}
		return maxPermission;
	}

	/**
	 * Lists the people a project is shared with directly, owners first, then
	 * editors, then read-only users. Grants that have ended are listed with their
	 * end date.
	 *
	 * @param user        the signed in user, who must be able to view the project,
	 *                    and to edit it when it is a Digital Twin
	 * @param projectId   the project
	 * @param searchParam keep only the people whose id, name, username or email
	 *                    contains this text; null or blank for everyone
	 * @param permission  keep only the grants of this level, by name, where an
	 *                    unknown name counts as Read-Only; null or blank for every
	 *                    level
	 * @param limit       the most people to return; 0 or less for no limit
	 * @param offset      how many people to skip; 0 or less for none
	 * @return one map per grant, with the login's {@code id}, {@code type}, {@code
	 *         name} and {@code email}, the {@code permission} name, the
	 *         {@code end_date}, and who granted it and when
	 * @throws IllegalAccessException when the user may not see who the project is
	 *                                shared with
	 */
	public static List<Map<String, Object>> getProjectUsers(User user, String projectId, String searchParam,
			String permission, long limit, long offset) throws IllegalAccessException {
		if (!userCanSeeProjectPeople(user, projectId)) {
			throw new IllegalAccessException("The user does not have access to view this project");
		}
		return SecurityUserProjectUtils.getProjectUsers(projectId, searchParam, permission, limit, offset);
	}

	/**
	 * Whether a user may see who a project is shared with, and who it is not:
	 * anyone who can view it, except on a Digital Twin, whose people are for those
	 * who can change it. Someone a twin is only shared with is not told who else
	 * has it, and gets the answer they would get for a project they cannot view.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @return whether the user may see the project's people
	 */
	private static boolean userCanSeeProjectPeople(User user, String projectId) {
		return userCanViewProject(user, projectId)
				&& (!isDigitalTwin(projectId) || userCanEditProject(user, projectId));
	}

	/**
	 * Counts the people a project is shared with directly, with the same filters as
	 * {@link #getProjectUsers}.
	 *
	 * @param user        the signed in user, who must be able to view the project,
	 *                    and to edit it when it is a Digital Twin
	 * @param projectId   the project
	 * @param searchParam count only the people whose id, name, username or email
	 *                    contains this text; null or blank for everyone
	 * @param permission  count only the grants of this level, by name, where an
	 *                    unknown name counts as Read-Only; null or blank for every
	 *                    level
	 * @return the number of grants that match
	 * @throws IllegalAccessException when the user may not see who the project is
	 *                                shared with
	 */
	public static long getProjectUsersCount(User user, String projectId, String searchParam, String permission)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!userCanSeeProjectPeople(user, projectId)) {
			throw new IllegalAccessException("The user does not have access to view this project");
		}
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
	 * Gives a person access to a project, as a permission batch. The project's
	 * editors can; only its owners give Author access.
	 *
	 * @param user        the user giving access
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param projectId   the project
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param endDate     when the access ends, or null
	 * @throws IllegalAccessException when the user cannot give the access
	 */
	public static void addProjectUser(User user, String newUserId, String newUserType, String projectId,
			String permission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.add(
						PermissionSubject.ofUser(newUserId, newUserType), new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"This user already has access to this project. Please edit the existing permission level.")
						.illegalAccess(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"Cannot give owner level access to this project since you are not currently an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding user permissions for this project"));
	}

	/**
	 * Changes a person's level, end date or both on a project, as a permission
	 * batch, and tells them of a new level. The project's editors can; only its
	 * owners change an Author's access or give Author access.
	 *
	 * @param user             the user changing the access
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, for the notification
	 * @param projectId        the project
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 * @throws IllegalAccessException when the user cannot change the access, or the
	 *                                person has none
	 */
	public static void editProjectUserPermission(User user, String existingUserId, String existingUserType,
			String projectId, String newPermission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.change(PermissionSubject.ofUser(existingUserId, existingUserType),
						new PermissionGrant(newPermission, endDate))),
				PermissionBatchOptions.userMode().notifying(false, true).keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalAccess(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify project permission for a user who does not currently have access to the project")
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR, NOT_HIGH_ENOUGH)
						.illegalAccess(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"Cannot give owner level access to this project since you are not currently an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this project"));
	}

	/**
	 * Changes many people's access to a project together, as a permission batch,
	 * and tells them of a new level. Each request has {@code userid}, {@code type}
	 * and {@code permission}, and one without a permission keeps the person's
	 * level; every row gets the same end date.
	 *
	 * @param user      the user changing the access
	 * @param projectId the project
	 * @param requests  the changes
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date each person has
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void editProjectUserPermissions(User user, String projectId, List<Map<String, String>> requests,
			String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.CHANGE, requests, endDate),
				PermissionBatchOptions.userMode().notifying(false, true).keepingLevels().keepingEndDates(),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify user permission for the following users who do not currently have access to the project: ")
						.illegalArgument(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
								"As a non-owner, you cannot edit access of an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"As a non-owner, you cannot give a user access as an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this project"));
	}

	/**
	 * Deletes a project's rows from the security database: the project and the
	 * people and teams who can use it, its insights with the people and teams who
	 * can use each, their metadata, frames and access requests, people's
	 * preferences for the project and its insights (their favorites and what they
	 * hid), the project's metadata, asset engines, access requests, dependencies,
	 * the engines and projects it was given, the apps and agents it was given to,
	 * its GitHub link and its usage limits. The user needs to own the project; the
	 * user who created it can also delete it before anyone is given access to it,
	 * which is how a failed creation is cleaned up.
	 *
	 * @param user      the signed in user, or null for the platform's own work
	 * @param projectId the project
	 * @throws IllegalArgumentException when the user may not delete the project
	 */
	public static void deleteProject(User user, String projectId) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.OWNER);
		if (user != null) {
			requireNotTwinForDeletion(projectId);
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<String> deletes = new ArrayList<>();
		deletes.add("DELETE FROM PROJECT WHERE PROJECTID=?");
		deletes.add("DELETE FROM INSIGHT WHERE PROJECTID=?");
		deletes.add("DELETE FROM PROJECTPERMISSION WHERE PROJECTID=?");
		deletes.add("DELETE FROM GROUPPROJECTPERMISSION WHERE PROJECTID=?");
		deletes.add("DELETE FROM USERINSIGHTPERMISSION WHERE PROJECTID=?");
		deletes.add("DELETE FROM GROUPINSIGHTPERMISSION WHERE PROJECTID=?");
		deletes.add("DELETE FROM USERPROJECTPREFERENCE WHERE PROJECTID=?");
		deletes.add("DELETE FROM USERINSIGHTPREFERENCE WHERE PROJECTID=?");
		deletes.add("DELETE FROM PROJECTMETA WHERE PROJECTID=?");
		deletes.add("DELETE FROM INSIGHTMETA WHERE PROJECTID=?");
		deletes.add("DELETE FROM INSIGHTFRAMES WHERE PROJECTID=?");
		deletes.add("DELETE FROM ASSETENGINE WHERE PROJECTID=?");
		deletes.add("DELETE FROM PROJECTACCESSREQUEST WHERE PROJECTID=?");
		deletes.add("DELETE FROM INSIGHTACCESSREQUEST WHERE PROJECTID=?");
		deletes.add("DELETE FROM GITHUB_PROJECT_LINK WHERE PROJECT_ID=?");
		// The permissions given to this project as a grantee, then those it gives
		deletes.add("DELETE FROM ENGINE2ENGINEPERMISSION WHERE GRANTEEENGINEID=? AND GRANTEEENGINETYPE='"
				+ PermissionSubject.PROJECT_TYPE + "'");
		deletes.add("DELETE FROM ENGINE2ENGINEPERMISSION WHERE ENGINEID=? AND ENGINETYPE='"
				+ PermissionSubject.PROJECT_TYPE + "'");
		for (String deleteQuery : deletes) {
			try {
				QueryExecutionUtility.executeUpdate(securityDb, deleteQuery, ps -> ps.setString(1, projectId));
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to delete project", e);
			}
		}
		SecurityCatalogDependencyUtils.deleteAllDependencies(projectId);
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				SecurityModelUsageLimitUtils.deleteGranteeLimits(connection, projectId, PermissionSubject.PROJECT_TYPE);
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to delete the project's model usage limits", e);
		} finally {
			// The project and its grants are gone even when the limits are not, so the
			// cached access and limits are read again
			AccessChangeVersion.markChanged();
		}
	}

	/**
	 * Gives an app or an agent a permission on a project, or changes the level, the
	 * end date or both of the one it has, as a permission batch. An app's custom
	 * reactors or an agent's runs use the permission in place of the signed in
	 * user's own, so an agent can use a skill its users cannot open, or an app can
	 * work with another app. A project gives access to apps and agents only, never
	 * to an engine. Only the project's owners can, and where only admins give
	 * access to the project, only in admin mode
	 * ({@link SecurityAdminUtils#setProjectDelegatedPermission}).
	 *
	 * @param user              the user giving the access
	 * @param granteeEngineId   the app or agent given the access
	 * @param granteeEngineType its catalog type, {@code PROJECT}
	 * @param projectId         the project
	 * @param permission        the level, READ_ONLY or EDIT; null or blank keeps
	 *                          the one it has
	 * @param endDate           when the access ends, an ISO date and time with a
	 *                          zone; blank for never, and null keeps the end date
	 *                          it has, or gives new access that never ends
	 * @throws IllegalAccessException when the user is not an owner of the project
	 */
	public static void setProjectDelegatedPermission(User user, String granteeEngineId, String granteeEngineType,
			String projectId, String permission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(projectDelegatedPermissionChange(granteeEngineId, granteeEngineType, projectId,
						new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.bulkAccessManagement(false), projectGranteeErrorRules(endDate));
	}

	/**
	 * Takes away the permission a project gives an app, an agent or an engine, as a
	 * permission batch. Only the project's owners can.
	 *
	 * @param user              the user taking the access away
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app or an
	 *                          agent
	 * @param projectId         the project
	 * @throws IllegalAccessException when the user is not an owner of the project
	 */
	public static void removeProjectDelegatedPermission(User user, String granteeEngineId, String granteeEngineType,
			String projectId) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.remove(PermissionSubject.ofGrantee(granteeEngineId, granteeEngineType))),
				PermissionBatchOptions.bulkAccessManagement(false), projectGranteeRemovalErrorRules());
	}

	/**
	 * Reads the apps, agents and engines a project gives a permission to, for the
	 * project's editors and owners: each with its subject, the grantee's id,
	 * catalog type, name (its display name when it has one) and subtype (an app's
	 * project type or an engine's subtype), and its access, the level and the end
	 * date.
	 *
	 * @param user      the user asking
	 * @param projectId the project
	 * @return one entry for each app and engine, ordered by catalog type and id
	 * @throws IllegalAccessException when the user cannot edit the project
	 */
	public static List<Map<String, Object>> getProjectDelegatedPermissions(User user, String projectId)
			throws IllegalAccessException {
		if (projectId == null || projectId.isBlank()) {
			throw new IllegalArgumentException("The project id must not be null or blank");
		}
		String id = projectId.trim();
		if (!PermissionBatchUtils.canViewGrantees(user, PermissionTargetResource.project(id), false)) {
			throw new IllegalAccessException(
					"Only this project's editors and owners can see which apps and engines can use it");
		}
		return PermissionBatchUtils.readProjectGrantees(id);
	}

	/**
	 * The messages the single methods for a permission a project gives throw.
	 *
	 * @param endDate the end date given, named when it cannot be read
	 * @return the rules
	 */
	static PermissionErrorRules projectGranteeErrorRules(String endDate) {
		return new PermissionErrorRules(endDate)
				.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, PROJECT_GRANTEES_NEED_OWNER)
				.illegalArgument(PermissionProblem.ErrorCode.SUBJECT_MISSING,
						SecurityEngineUtils.GRANTEE_DOES_NOT_EXIST)
				.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED, PROJECT_GRANTEE_WRITE_FAILED);
	}

	/**
	 * The messages the single methods throw when the permission a project gives is
	 * taken away.
	 *
	 * @return the rules
	 */
	static PermissionErrorRules projectGranteeRemovalErrorRules() {
		return new PermissionErrorRules()
				.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, PROJECT_GRANTEES_NEED_OWNER)
				.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS, PROJECT_GRANTEE_HAS_NO_ACCESS)
				.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED, PROJECT_GRANTEE_WRITE_FAILED);
	}

	/**
	 * Builds the change that leaves an app, an agent or an engine with a grant on a
	 * project: an add when the project gives it none now, otherwise a change
	 * ({@link SecurityEngineUtils#granteeChange}).
	 *
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app or an
	 *                          agent
	 * @param projectId         the project
	 * @param grant             the level, READ_ONLY or EDIT, and the end date
	 * @return the change
	 */
	static PermissionChange projectDelegatedPermissionChange(String granteeEngineId, String granteeEngineType,
			String projectId, PermissionGrant grant) {
		return SecurityEngineUtils.granteeChange(granteeEngineId, granteeEngineType, projectId, true, grant);
	}

	/**
	 * Takes a person's access to a project away, with their permissions on its
	 * insights, as a permission batch. The project's editors can, and anyone can
	 * leave; only its owners take away an Author's access.
	 *
	 * @param user             the user taking the access away
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param projectId        the project
	 * @throws IllegalAccessException when the user cannot take the access away
	 */
	public static void removeProjectUser(User user, String existingUserId, String existingUserType, String projectId)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				List.of(PermissionChange.remove(PermissionSubject.ofUser(existingUserId, existingUserType))),
				PermissionBatchOptions.userMode().allowingSelfRemoval().removingInsightPermissions(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify user permission for a user who does not currently have access to the project")
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR, NOT_HIGH_ENOUGH)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the user permissions for the project and insights of this project"));
	}

	/**
	 * Set if the project is public to all users on this instance. Only a user who
	 * owns the project on a grant of their own can, and a Digital Twin cannot be
	 * made public.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @param global    true to make the project public, false to keep it to those
	 *                  with access
	 * @return true once the setting is saved
	 * @throws IllegalAccessException   when the user is not an owner of the project
	 * @throws IllegalArgumentException when the project is a Digital Twin and is
	 *                                  made public, or the setting cannot be saved
	 */
	public static boolean setProjectGlobal(User user, String projectId, boolean global) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to set this project as global. Only the owner or an admin can perform this action.");
		}
		if (global) {
			requireNotDigitalTwin(projectId);
		}

		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET GLOBAL=? WHERE PROJECTID=?", ps -> {
				ps.setBoolean(1, global);
				ps.setString(2, projectId);
			});
			// Anyone can read a public project, so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update project global visibility setting", e);
			IllegalArgumentException failure = new IllegalArgumentException(
					"An error occurred saving whether the project is public", e);
			UserAuditTrailUtils.recordFailure(user, AuditEventType.PROJECT_GLOBAL_UPDATE, AuditTargetType.PROJECT,
					projectId, failure, null);
			throw failure;
		}
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_GLOBAL_UPDATE, projectId, null,
				Map.of("field", "global", "global", global));
		return true;
	}

	/**
	 * Set whether viewers may clone a project as a template.
	 *
	 * @param user       current user
	 * @param projectId  project identifier
	 * @param isTemplate whether the project is a template
	 * @return {@code true} when the flag is updated
	 * @throws IllegalAccessException when the user is not the project owner
	 */
	public static boolean setProjectTemplate(User user, String projectId, boolean isTemplate)
			throws IllegalAccessException {
		if (!SecurityUserProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalAccessException(
					"The user doesn't have permission to set this project as a template. Only the owner or an admin can perform this action.");
		}
		if (isTemplate) {
			// a template can be cloned by anyone who can view it
			requireNotDigitalTwin(projectId);
		}
		boolean updated = setProjectTemplate(projectId, isTemplate);
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_TEMPLATE_UPDATE, projectId, null,
				Map.of("field", "template", "template", isTemplate));
		return updated;
	}

	/**
	 * System variant of {@link #setProjectTemplate(User, String, boolean)} with no
	 * permission check. Used at boot to heal the template flag on platform projects
	 * from their smss; must never be exposed to user input.
	 *
	 * @param projectId  project identifier
	 * @param isTemplate whether the project is a template
	 * @return {@code true} when the flag is updated
	 */
	public static boolean setProjectTemplate(String projectId, boolean isTemplate) {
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
		return true;
	}

	/**
	 * Sets whether a project has a login page of its own in its portal. With it,
	 * the portal is served to signed out visitors so they can sign in there;
	 * without it, only signed in users who can view the project get the portal.
	 * Only the project's owners can change it, and a Digital Twin never has one,
	 * since it is shared with named people only.
	 *
	 * @param user           the signed in user
	 * @param projectId      the project
	 * @param hasCustomLogin whether the project has its own login page
	 * @throws IllegalAccessException   when the user is not an owner of the project
	 * @throws IllegalArgumentException when the project is a Digital Twin, or does
	 *                                  not exist
	 */
	public static void setProjectCustomLogin(User user, String projectId, boolean hasCustomLogin)
			throws IllegalAccessException {
		if (!userIsOwner(user, projectId)) {
			throw new IllegalAccessException("Only this project's owners can change whether it has its own login page");
		}
		if (hasCustomLogin) {
			requireNotDigitalTwin(projectId);
		}
		updateProjectCustomLogin(projectId, hasCustomLogin);
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_CUSTOM_LOGIN_UPDATE, projectId, null,
				Map.of("field", "customLogin", "customLogin", hasCustomLogin));
	}

	/**
	 * Writes a project's custom login flag, with no permission check. The callers
	 * check who may change it first: {@link #setProjectCustomLogin} for the
	 * project's owners, and {@link SecurityAdminUtils#setProjectCustomLogin} for
	 * admins.
	 *
	 * @param projectId      the project
	 * @param hasCustomLogin whether the project has its own login page
	 * @throws IllegalArgumentException when the project does not exist, or the flag
	 *                                  cannot be written
	 */
	static void updateProjectCustomLogin(String projectId, boolean hasCustomLogin) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				try (PreparedStatement ps = connection
						.prepareStatement("UPDATE PROJECT SET HAS_CUSTOM_LOGIN=? WHERE PROJECTID=?")) {
					ps.setBoolean(1, hasCustomLogin);
					ps.setString(2, projectId);
					if (ps.executeUpdate() != 1) {
						throw new IllegalArgumentException("Project " + projectId + " does not exist");
					}
				}
				return null;
			});
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Could not set whether project {} has a custom login page",
					Utility.cleanLogString(projectId), e);
			throw new IllegalArgumentException("Could not set whether the project has its own login page", e);
		}
	}

	/**
	 * Makes a project and all its insights public. Only the platform's own work
	 * does, inside a platform operation, such as seeding the platform's own
	 * projects.
	 *
	 * @param projectId the project
	 * @throws IllegalArgumentException when the call is not the platform's own work
	 */
	public static void setProjectCompletelyGlobal(String projectId) {
		ResourceWriteAccess.requirePlatform("make project " + projectId + " and its insights public");
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				{
					String update1 = "UPDATE PROJECT SET GLOBAL=? WHERE PROJECTID=?";

					QueryExecutionUtility.executeUpdate(connection, update1, ps -> {
						int parameterIndex = 1;
						ps.setBoolean(parameterIndex++, true);
						ps.setString(parameterIndex++, projectId);
					});

				}

				{
					String update1 = "UPDATE INSIGHT SET GLOBAL=? WHERE PROJECTID=?";

					QueryExecutionUtility.executeUpdate(connection, update1, ps -> {
						int parameterIndex = 1;
						ps.setBoolean(parameterIndex++, true);
						ps.setString(parameterIndex++, projectId);
					});

				}
				return null;
			});
			// Anyone can read a public project, so the cached access is read again
			AccessChangeVersion.markChanged();
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to set project visibility to globally accessible", e);
		}
	}

	/**
	 * Set whether people without access can see the project and ask for access.
	 * Only an owner of the project can, directly or through a team, and a Digital
	 * Twin cannot be made discoverable.
	 *
	 * @param user         the signed in user
	 * @param projectId    the project
	 * @param discoverable true to make the project discoverable, false to stop it
	 *                     being so
	 * @return true once the setting is saved
	 * @throws IllegalAccessException   when the user is not an owner of the project
	 * @throws IllegalArgumentException when the project is a Digital Twin and is
	 *                                  made discoverable, or the setting cannot be
	 *                                  saved
	 */
	public static boolean setProjectDiscoverable(User user, String projectId, boolean discoverable)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to set this project as discoverable. Only the owner or an admin can perform this action.");
		}
		if (discoverable) {
			requireNotDigitalTwin(projectId);
		}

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
			IllegalArgumentException failure = new IllegalArgumentException(
					"An error occurred saving whether the project is discoverable", e);
			UserAuditTrailUtils.recordFailure(user, AuditEventType.PROJECT_DISCOVERABLE_UPDATE, AuditTargetType.PROJECT,
					projectId, failure, null);
			throw failure;
		}
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_DISCOVERABLE_UPDATE, projectId, null,
				Map.of("field", "discoverable", "discoverable", discoverable));
		return true;
	}

	/**
	 * Renames a project. Only a user who owns the project on a grant of their own
	 * can. The display name is left as it is.
	 *
	 * @param user           the signed in user
	 * @param projectId      the project
	 * @param newProjectName the project's name
	 * @return true when the name is saved
	 * @throws IllegalAccessException when the user is not an owner of the project
	 */
	public static boolean setProjectName(User user, String projectId, String newProjectName)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to change the project name. Only the owner or an admin can perform this action.");
		}
		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET PROJECTNAME=? WHERE PROJECTID=?",
					ps -> {
						int parameterIndex = 1;
						// SET
						ps.setString(parameterIndex++, newProjectName);
						// WHERE
						ps.setString(parameterIndex++, projectId);
					});
		} catch (Exception e) {
			classLogger.error("Failed to update project name", e);
			throw new IllegalArgumentException("An error occurred updating the project name");
		}
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_RENAME, projectId, newProjectName,
				Map.of("field", "name", "name", newProjectName));
		return true;
	}

	/*
	 * Project Metadata
	 */

	/**
	 * Update the project metadata Will delete existing values and then perform a
	 * bulk insert. The Digital Twin mark is left as it is, whatever the metadata
	 * says about it.
	 *
	 * The user needs to be able to edit the project.
	 *
	 * @param user      the signed in user, or null for the platform's own work
	 * @param projectId the project
	 * @param metadata  the values by metadata key
	 * @throws IllegalArgumentException when the user cannot edit the project
	 */
	public static void updateProjectMetadata(User user, String projectId, Map<String, Object> metadata) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// the mark is not metadata: nothing that sets a project's metadata, an
		// uploaded project's metadata file included, may set or clear it
		Map<String, Object> writable = new HashMap<>(metadata);
		writable.remove(DIGITAL_TWIN_METAKEY);
		writable.remove(EXTERNAL_AGENT_METAKEY);
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first do a delete
				String deleteQ = "DELETE FROM PROJECTMETA WHERE METAKEY=? AND PROJECTID=?";

				// Only the keys being set are cleared, so other keys keep their values
				QueryExecutionUtility.executeBatch(connection, deleteQ, writable.keySet(), (deletePs, field) -> {
					int parameterIndex = 1;
					deletePs.setString(parameterIndex++, field);
					deletePs.setString(parameterIndex++, projectId);
				});

				// now we do the new insert with the order of the tags
				String query = securityDb.getQueryUtil().createInsertPreparedStatementString("PROJECTMETA",
						new String[] { "PROJECTID", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					for (String field : writable.keySet()) {
						Object val = writable.get(field);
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
			classLogger.error("Failed to update project metadata", e);
			throw new IllegalStateException("Unable to update project metadata", e);
		}
	}

	/**
	 * Queries the metadata of projects, one row per value.
	 *
	 * @param projectId      the ids of the projects to read; null or empty for
	 *                       every project
	 * @param metaKeys       the metadata keys to read; null or empty for every key
	 * @param ignoreMarkdown whether to leave out the markdown value, which can be
	 *                       large
	 * @return an open wrapper with rows of PROJECTID, METAKEY, METAVALUE and
	 *         METAORDER, sorted by METAORDER, which the caller closes
	 * @throws Exception when the query fails
	 */
	public static IRawSelectWrapper getProjectMetadataWrapper(Collection<String> projectId, List<String> metaKeys,
			boolean ignoreMarkdown) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAORDER"));
		// filters
		if (projectId != null && !projectId.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__PROJECTID", "==", projectId));
		}
		if (metaKeys != null && !metaKeys.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", metaKeys));
		}
		// exclude markdown metadata due to potential large data size
		if (ignoreMarkdown) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "!=", Constants.MARKDOWN));
		}
		// order
		qs.addOrderBy(new QueryColumnOrderBySelector("PROJECTMETA__METAORDER"));
		IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		return wrapper;
	}

	/**
	 * Ids of the projects with a metadata value, such as every project tagged
	 * {@code collaboration}. METAVALUE is a CLOB, which not every database compares
	 * with =, so the values are matched here.
	 *
	 * @param metaKey   the metadata key
	 * @param metaValue the value to match in full, case included, against each
	 *                  stored value with its surrounding spaces trimmed
	 * @return the project ids, each once, or an empty list when no project has the
	 *         value
	 */
	public static List<String> getProjectIdsWithMetaValue(String metaKey, String metaValue) {
		try {
			List<String[]> rows = QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
					"SELECT PROJECTID, METAVALUE FROM PROJECTMETA WHERE METAKEY = ?", ps -> ps.setString(1, metaKey),
					rs -> new String[] { rs.getString(1), rs.getString(2) });
			Set<String> ids = new LinkedHashSet<>();
			for (String[] row : rows) {
				if (row[1] != null && metaValue.equals(row[1].trim())) {
					ids.add(row[0]);
				}
			}
			return new ArrayList<>(ids);
		} catch (Exception e) {
			classLogger.error("Failed to read projects by metadata value", e);
			throw new IllegalStateException("Unable to read project metadata", e);
		}
	}

	/**
	 * Whether a project is a Digital Twin, by the presence of its mark. Only the
	 * key is matched, since METAVALUE is a CLOB.
	 *
	 * @param projectId the project
	 * @return whether the project is a Digital Twin
	 * @throws IllegalStateException when the mark cannot be read, so a check that
	 *                               depends on it never passes by mistake
	 */
	public static boolean isDigitalTwin(String projectId) {
		return hasMark(projectId, DIGITAL_TWIN_METAKEY);
	}

	/**
	 * Whether a project is an external agent, by the presence of its mark.
	 *
	 * @param projectId the project
	 * @return true when the agent runs outside the platform
	 * @throws IllegalStateException when the mark cannot be read
	 */
	public static boolean isExternalAgent(String projectId) {
		return hasMark(projectId, EXTERNAL_AGENT_METAKEY);
	}

	/** Whether a project carries one of the platform's own marks. */
	private static boolean hasMark(String projectId, String metaKey) {
		try {
			return !QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
					"SELECT PROJECTID FROM PROJECTMETA WHERE METAKEY = ? AND PROJECTID = ?", ps -> {
						ps.setString(1, metaKey);
						ps.setString(2, projectId);
					}, rs -> rs.getString(1)).isEmpty();
		} catch (Exception e) {
			classLogger.error("Failed to read the {} mark of a project", metaKey, e);
			throw new IllegalStateException("Unable to read project metadata", e);
		}
	}

	/**
	 * Marks a project as an external agent, or takes the mark off.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @param external  whether the project is an external agent
	 * @throws IllegalArgumentException when the user cannot edit the project
	 */
	public static void setExternalAgent(User user, String projectId, boolean external) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.EDIT);
		try {
			QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), security -> {
				int changed = QueryExecutionUtility.executeUpdate(security,
						"DELETE FROM PROJECTMETA WHERE METAKEY = ? AND PROJECTID = ?", ps -> {
							ps.setString(1, EXTERNAL_AGENT_METAKEY);
							ps.setString(2, projectId);
						});
				if (!external) {
					return changed;
				}
				return QueryExecutionUtility.executeUpdate(security,
						"INSERT INTO PROJECTMETA (PROJECTID, METAKEY, METAVALUE, METAORDER) VALUES (?, ?, ?, ?)",
						ps -> {
							ps.setString(1, projectId);
							ps.setString(2, EXTERNAL_AGENT_METAKEY);
							ps.setString(3, "true");
							ps.setInt(4, 0);
						});
			});
		} catch (Exception e) {
			classLogger.error("Failed to mark a project as an external agent", e);
			throw new IllegalStateException("Unable to mark the project as an external agent", e);
		}
	}

	/**
	 * The display name of the person who created a project, such as the person a
	 * Digital Twin answers about. A user is an id and a login type, so both are
	 * matched; a project stored without its creator's login type matches the id
	 * alone.
	 *
	 * @param projectId the project
	 * @return the name, or null when the project has no creator on record, the
	 *         creator has no name, or the lookup fails
	 */
	public static String getProjectCreatorName(String projectId) {
		try {
			List<String> names = QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
					"SELECT SMSS_USER.NAME FROM PROJECT INNER JOIN SMSS_USER ON SMSS_USER.ID = PROJECT.CREATEDBY "
							+ "AND (PROJECT.CREATEDBYTYPE IS NULL OR SMSS_USER.TYPE = PROJECT.CREATEDBYTYPE) "
							+ "WHERE PROJECT.PROJECTID = ?",
					ps -> ps.setString(1, projectId), rs -> rs.getString(1));
			for (String name : names) {
				if (name != null && !name.isBlank()) {
					return name.trim();
				}
			}
			return null;
		} catch (Exception e) {
			// the name only words a prompt, so a failed lookup is not an error
			classLogger.warn("Could not read who created project {}", projectId, e);
			return null;
		}
	}

	/**
	 * Whether a user created a project, such as whether they are the person a
	 * Digital Twin answers about. A user is an id and a login type, so both are
	 * matched against any of the user's logins; a project stored without its
	 * creator's login type matches the id alone.
	 *
	 * @param user      the user, or null, who created nothing
	 * @param projectId the project
	 * @return false as well when the project has no creator on record or the lookup
	 *         fails, so what is kept for a creator is never given by mistake
	 */
	public static boolean isProjectCreator(User user, String projectId) {
		Pair<String, String> creator = user == null ? null : getProjectCreator(projectId);
		if (creator == null) {
			return false;
		}
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			if (login.getValue0().equals(creator.getValue0())
					&& (creator.getValue1() == null || login.getValue1().equals(creator.getValue1()))) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Who created a project, as the id and login type on its row.
	 *
	 * @param projectId the project, or null, which has no creator
	 * @return the id with its login type, which is null where the project was
	 *         stored without one; null when the project has no creator on record or
	 *         the lookup fails
	 */
	public static Pair<String, String> getProjectCreator(String projectId) {
		if (projectId == null) {
			return null;
		}
		try {
			List<String[]> creators = QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
					"SELECT CREATEDBY, CREATEDBYTYPE FROM PROJECT WHERE PROJECTID = ?",
					ps -> ps.setString(1, projectId), rs -> new String[] { rs.getString(1), rs.getString(2) });
			for (String[] creator : creators) {
				if (creator[0] != null && !creator[0].isBlank()) {
					return Pair.with(creator[0], creator[1]);
				}
			}
			return null;
		} catch (Exception e) {
			classLogger.warn("Could not read who created project {}", projectId, e);
			return null;
		}
	}

	/**
	 * Refuses a way of sharing a Digital Twin beyond named people, such as making
	 * it public, discoverable or a template, serving its portal to signed out
	 * visitors, or giving a team or everyone access.
	 *
	 * @param projectId the project about to be shared
	 * @throws IllegalArgumentException when the project is a Digital Twin
	 */
	public static void requireNotDigitalTwin(String projectId) {
		if (isDigitalTwin(projectId)) {
			throw new IllegalArgumentException(DIGITAL_TWIN_PEOPLE_ONLY);
		}
	}

	/**
	 * Protects the Collaboration Agent behind the personal Digital Twin and every
	 * persona, including inactive ones. Call after checking access and before
	 * deleting any workspace data or replacing project files.
	 *
	 * @param projectId the project about to be deleted or replaced
	 * @throws IllegalArgumentException when the project is the Collaboration Agent
	 *                                  or a persona
	 */
	public static void requireNotTwinForDeletion(String projectId) {
		if (Constants.AGENT_COLLABORATION.equals(projectId)) {
			throw new IllegalArgumentException("The Digital Twin cannot be deleted or replaced.");
		}
		if (isDigitalTwin(projectId)) {
			throw new IllegalArgumentException(
					"Personas cannot be deleted or replaced. Deactivate the persona instead.");
		}
	}

	/**
	 * Marks a new project as a Digital Twin. The mark stays with the project even
	 * when it is deactivated. Recheck the limit under the same account lock used by
	 * reactivation in case the last slot was taken during creation.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @throws IllegalArgumentException when the user does not own the project or is
	 *                                  at the limit
	 */
	public static void markDigitalTwin(User user, String projectId) {
		ResourceWriteAccess.requireProject(user, projectId, AccessPermissionEnum.OWNER);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, security -> {
				PersonaWorkspaces.lockAndCheckCapacity(security, user);
				return QueryExecutionUtility.executeUpdate(security,
						"INSERT INTO PROJECTMETA (PROJECTID, METAKEY, METAVALUE, METAORDER) VALUES (?, ?, ?, ?)",
						ps -> {
							ps.setString(1, projectId);
							ps.setString(2, DIGITAL_TWIN_METAKEY);
							ps.setString(3, "true");
							ps.setInt(4, 0);
						});
			});
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to mark a project as a Digital Twin", e);
			throw new IllegalStateException("Unable to mark the project as a persona", e);
		}
	}

	/**
	 * Get the metadata for a specific project, with the values of each key gathered
	 * together.
	 *
	 * @param projectId      the project
	 * @param metaKeys       the metadata keys to read; null or empty for every key
	 * @param ignoreMarkdown whether to leave out the markdown value, which can be
	 *                       large
	 * @return each key's value, as a string for one value or a list for several;
	 *         empty when the project has no metadata, and what was read so far when
	 *         the query fails
	 */
	public static Map<String, Object> getAggregateProjectMetadata(String projectId, List<String> metaKeys,
			boolean ignoreMarkdown) {
		Map<String, Object> retMap = new HashMap<String, Object>();

		List<String> projectIds = new ArrayList<>();
		projectIds.add(projectId);

		try (IRawSelectWrapper wrapper = getProjectMetadataWrapper(projectIds, metaKeys, ignoreMarkdown)) {
			while (wrapper.hasNext()) {
				Object[] data = wrapper.next().getValues();
				String metaKey = (String) data[1];
				String metaValue = (String) data[2];

				// always send as array
				// if multi, send as array
				if (retMap.containsKey(metaKey)) {
					Object obj = retMap.get(metaKey);
					if (obj instanceof List) {
						((List) obj).add(metaValue);
					} else {
						List<Object> newList = new ArrayList<>();
						newList.add(obj);
						newList.add(metaValue);
						retMap.put(metaKey, newList);
					}
				} else {
					retMap.put(metaKey, metaValue);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to aggregate project metadata values", e);
		}

		return retMap;
	}

	/**
	 * Checks whether a login holds a grant on a project: one with its id and its
	 * login type that has not ended.
	 *
	 * @param projectId the project
	 * @param userId    the login's id
	 * @param userType  the login's type, such as {@code NATIVE}; null matches the
	 *                  id under any type
	 * @return whether the login holds a grant
	 * @throws Exception when the query fails
	 */
	public static boolean checkUserHasAccessToProject(String projectId, String userId, String userType)
			throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__USERID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(getLoginGrantsFilter("PROJECTPERMISSION", userId, userType));
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			return wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to verify user access to the project", e);
			throw e;
		}
	}

	/**
	 * Lists the logins that hold no grant of their own on a project, sorted by
	 * name, such as to choose who to share it with. A login whose grant has ended
	 * is listed too.
	 *
	 * @param user       the signed in user, who must be able to view the project,
	 *                   and to edit it when it is a Digital Twin
	 * @param projectId  the project
	 * @param searchTerm keep only the logins whose id, name, username or email
	 *                   contains this text; null or blank for everyone
	 * @param limit      the most logins to return; 0 or less for no limit
	 * @param offset     how many logins to skip; 0 or less for none
	 * @return one map per login, with its {@code id}, {@code type}, {@code
	 *         username}, {@code name} and {@code email}
	 * @throws IllegalAccessException when the user may not see who the project is
	 *                                shared with
	 */
	public static List<Map<String, Object>> getProjectUsersNoCredentials(User user, String projectId, String searchTerm,
			long limit, long offset) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		/*
		 * Security check to make sure that the user can view the application provided,
		 * and its people: who is not on a Digital Twin's list says who is.
		 */
		if (!userCanSeeProjectPeople(user, projectId)) {
			throw new IllegalAccessException("The user does not have access to view this project");
		}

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
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__NAME"));
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__EMAIL"));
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
	 * Get the projects the user can see, sorted by name: the public ones, and those
	 * the user or one of their teams holds a grant on, leaving out any the user has
	 * hidden.
	 *
	 * @param user                  the user; their ids come from every login in the
	 *                              session
	 * @param projectTypes          keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectIdFilters      keep only these project ids; null or empty for
	 *                              every project
	 * @param favoritesOnly         keep only the user's favorites
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param permissionFilters     keep only the projects on which the user's own
	 *                              grant is one of these
	 *                              {@link prerna.auth.AccessPermissionEnum} ids,
	 *                              ignoring team grants; null or empty for no
	 *                              filter
	 * @param searchTerm            keep only the projects whose id, name, or
	 *                              display name matches; null or blank for no
	 *                              search
	 * @param limit                 the most projects to return; null or empty for
	 *                              no limit
	 * @param offset                how many projects to skip; null or empty for
	 *                              none
	 * @return one map per project, with its details, the user's and their teams'
	 *         grants, and the effective {@code permission}
	 */
	public static List<Map<String, Object>> getUserProjectList(User user, List<String> projectTypes,
			List<String> projectIdFilters, boolean favoritesOnly, Map<String, Object> projectMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset) {
		return getUserProjectList(user, projectTypes, projectIdFilters, favoritesOnly, projectMetadataFilter,
				permissionFilters, searchTerm, limit, offset, null);
	}

	/**
	 * Get the projects the user can see, in the order asked for: the public ones,
	 * and those the user or one of their teams holds a grant on, leaving out any
	 * the user has hidden.
	 *
	 * @param user                  the user; their ids come from every login in the
	 *                              session
	 * @param projectTypes          keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectIdFilters      keep only these project ids; null or empty for
	 *                              every project
	 * @param favoritesOnly         keep only the user's favorites
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param permissionFilters     keep only the projects on which the user's own
	 *                              grant is one of these
	 *                              {@link prerna.auth.AccessPermissionEnum} ids,
	 *                              ignoring team grants; null or empty for no
	 *                              filter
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
	 * @return one map per project, with its details, the user's and their teams'
	 *         grants, and the effective {@code permission}
	 */
	public static List<Map<String, Object>> getUserProjectList(User user, List<String> projectTypes,
			List<String> projectIdFilters, boolean favoritesOnly, Map<String, Object> projectMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset,
			Map<String, String> sortFields) {
		return getUserProjectList(user, projectTypes, projectIdFilters, favoritesOnly, projectMetadataFilter,
				permissionFilters, searchTerm, limit, offset, sortFields, false);
	}

	/**
	 * Get the projects the user can see, or only the templates among them: the
	 * public ones, and those the user or one of their teams holds a grant on,
	 * leaving out any the user has hidden.
	 *
	 * @param user                  the user; their ids come from every login in the
	 *                              session
	 * @param projectTypes          keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectIdFilters      keep only these project ids; null or empty for
	 *                              every project
	 * @param favoritesOnly         keep only the user's favorites
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param permissionFilters     keep only the projects on which the user's own
	 *                              grant is one of these
	 *                              {@link prerna.auth.AccessPermissionEnum} ids,
	 *                              ignoring team grants; null or empty for no
	 *                              filter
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
	 * @param onlyTemplates         keep only the template projects
	 * @return one map per project, with its details, the user's and their teams'
	 *         grants, and the effective {@code permission}
	 */
	public static List<Map<String, Object>> getUserProjectList(User user, List<String> projectTypes,
			List<String> projectIdFilters, boolean favoritesOnly, Map<String, Object> projectMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset,
			Map<String, String> sortFields, boolean onlyTemplates) {
		return getUserProjectList(user, projectTypes, projectIdFilters, favoritesOnly, projectMetadataFilter,
				permissionFilters, searchTerm, limit, offset, sortFields, onlyTemplates, null, null);
	}

	/**
	 * Get the projects the user can see: the global ones, and those the user or one
	 * of their groups holds a grant on, leaving out any the user has hidden.
	 *
	 * @param user                  the user; their ids come from every login in the
	 *                              session
	 * @param projectTypes          keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectIdFilters      keep only these project ids; null or empty for
	 *                              every project
	 * @param favoritesOnly         keep only the user's favorites
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param permissionFilters     keep only the projects on which the user's own
	 *                              grant is one of these
	 *                              {@link prerna.auth.AccessPermissionEnum} ids,
	 *                              ignoring group grants; null or empty for no
	 *                              filter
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
	 * @param onlyTemplates         keep only the template projects
	 * @param effectivePermissions  keep only the projects whose effective
	 *                              permission is one of these
	 *                              {@link prerna.auth.AccessPermissionEnum} ids:
	 *                              the better of the user's own grant and their
	 *                              groups' grant, with a global project the user
	 *                              holds no grant on counting as read only; null or
	 *                              empty for no filter
	 * @param createdBy             keep only the projects created by one of these
	 *                              (login id, login type) pairs, as
	 *                              {@link User#getUserIdAndType(User)} returns
	 *                              them; null or empty for no filter
	 * @return one map per project, with its details, the user's and their groups'
	 *         grants, and the effective {@code permission}
	 * @throws IllegalArgumentException when a level in {@code effectivePermissions}
	 *                                  is not an
	 *                                  {@link prerna.auth.AccessPermissionEnum} id
	 */
	public static List<Map<String, Object>> getUserProjectList(User user, List<String> projectTypes,
			List<String> projectIdFilters, boolean favoritesOnly, Map<String, Object> projectMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset,
			Map<String, String> sortFields, boolean onlyTemplates, Collection<Integer> effectivePermissions,
			Collection<Pair<String, String>> createdBy) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		String groupProjectPermission = "GROUPPROJECTPERMISSION__";
		String projectPrefix = "PROJECT__";

		SelectQueryStruct qs1 = new SelectQueryStruct();
		// selectors
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID", "project_id"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTNAME", "project_name"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTDISPLAYNAME", "project_display_name"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "TYPE", "project_type"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "COST", "project_cost"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "GLOBAL", "project_global"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "DISCOVERABLE", "project_discoverable"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "IS_TEMPLATE", "project_is_template"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "HAS_CUSTOM_LOGIN", "project_has_custom_login"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "CATALOGNAME", "project_catalog_name"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "CREATEDBY", "project_created_by"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "CREATEDBYTYPE", "project_created_by_type"));
		boolean personas = projectMetadataFilter != null && projectMetadataFilter.containsKey(DIGITAL_TWIN_METAKEY);
		if (personas) {
			// The Digital Twin's owner name, given only when exactly one account
			// matches the creator
			// A legacy untyped creator id may identify people on more than one provider.
			qs1.addSelector(new QueryOpaqueSelector(
					"(SELECT CASE WHEN COUNT(*) = 1 THEN MIN(creator.NAME) END "
							+ "FROM SMSS_USER creator WHERE creator.ID = PROJECT.CREATEDBY "
							+ "AND (PROJECT.CREATEDBYTYPE IS NULL OR creator.TYPE = PROJECT.CREATEDBYTYPE))",
					"digital_twin_owner_name"));
		}
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "DATECREATED", "project_date_created"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "DATELASTEDITED", "project_date_last_edited"));

		// dont forget reactors/portal information
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHED", "project_portal_published_date"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHEDUSER", "project_published_user"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PORTALPUBLISHEDTYPE", "project_published_user_type"));
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "REACTORSCOMPILED", "project_reactors_compiled_date"));
		qs1.addSelector(
				new QueryColumnSelector(projectPrefix + "REACTORSCOMPILEDUSER", "project_reactors_compiled_user"));
		qs1.addSelector(
				new QueryColumnSelector(projectPrefix + "REACTORSCOMPILEDTYPE", "project_reactors_compiled_user_type"));
		// back to the others
		qs1.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("PROJECT__PROJECTDISPLAYNAME", "PROJECT__PROJECTNAME", "display_name"),
				"low_project_name"));
		qs1.addSelector(
				QueryFunctionSelector.makeCol2ValCoalesceSelector("USER_PREFERENCES__FAVORITE", 0, "project_favorite"));
		qs1.addSelector(new QueryColumnSelector("USER_PERMISSIONS__PERMISSION", "user_permission"));
		qs1.addSelector(new QueryColumnSelector("GROUP_PERMISSIONS__PERMISSION", "group_permission"));

		// description from project metadata
		qs1.addSelector(new QueryColumnSelector("PROJECT_DESCRIPTION__DESCRIPTION", "project_description"));

		// this block is for max permissions
		// If both null - return null
		// if either not null - return the permission value that is not null
		// if both not null - return the max permissions (I.E lowest number)
		{
			AndQueryFilter and = new AndQueryFilter();
			and.addFilter(SimpleQueryFilter.makeColToValFilter("GROUP_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));
			and.addFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));

			AndQueryFilter and1 = new AndQueryFilter();
			and1.addFilter(SimpleQueryFilter.makeColToValFilter("GROUP_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			and1.addFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));

			AndQueryFilter and2 = new AndQueryFilter();
			and2.addFilter(SimpleQueryFilter.makeColToValFilter("GROUP_PERMISSIONS__PERMISSION", "==", null,
					PixelDataType.CONST_INT));
			and2.addFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));

			SimpleQueryFilter maxPermFilter = SimpleQueryFilter.makeColToColFilter("USER_PERMISSIONS__PERMISSION", "<",
					"GROUP_PERMISSIONS__PERMISSION");

			QueryIfSelector qis3 = QueryIfSelector.makeQueryIfSelector(maxPermFilter,
					new QueryColumnSelector("USER_PERMISSIONS__PERMISSION"),
					new QueryColumnSelector("GROUP_PERMISSIONS__PERMISSION"), "permission");

			QueryIfSelector qis2 = QueryIfSelector.makeQueryIfSelector(and2,
					new QueryColumnSelector("USER_PERMISSIONS__PERMISSION"), qis3, "permission");

			QueryIfSelector qis1 = QueryIfSelector.makeQueryIfSelector(and1,
					new QueryColumnSelector("GROUP_PERMISSIONS__PERMISSION"), qis2, "permission");

			QueryIfSelector qis = QueryIfSelector.makeQueryIfSelector(and,
					new QueryColumnSelector("USER_PERMISSIONS__PERMISSION"), qis1, "permission");

			qs1.addSelector(qis);
		}

		// add a join to get the user permission level
		{
			// One row per project with the highest level among the grants of the
			// user's logins, since MIN takes the lowest id
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID", "PROJECTID"));
			qs2.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					"PROJECTPERMISSION__PERMISSION", "PERMISSION"));
			qs2.addGroupBy(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID", "PROJECTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			IRelation subQuery = new SubqueryRelationship(qs2, "USER_PERMISSIONS", "left.outer.join",
					new String[] { "USER_PERMISSIONS__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs1.addRelation(subQuery);
		}

		// add a join to get if favorite and the visibility
		qs1.addRelation(getUserPreferencesSubquery(securityDb, user));

		// add a join to get the group permission level
		{
			// One row per project with the highest level among the grants of the
			// user's teams that have not ended
			SelectQueryStruct qs3 = new SelectQueryStruct();
			qs3.addSelector(new QueryColumnSelector(groupProjectPermission + "PROJECTID", "PROJECTID"));
			qs3.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					groupProjectPermission + "PERMISSION", "PERMISSION"));
			qs3.addGroupBy(new QueryColumnSelector(groupProjectPermission + "PROJECTID", "PROJECTID"));

			qs3.addExplicitFilter(getUserGroupPermissionFilter(user, groupProjectPermission));

			IRelation subQuery = new SubqueryRelationship(qs3, "GROUP_PERMISSIONS", "left.outer.join",
					new String[] { "GROUP_PERMISSIONS__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs1.addRelation(subQuery);
		}

		// add a join to get the project description from metadata
		{
			SelectQueryStruct descQs = new SelectQueryStruct();
			descQs.addSelector(new QueryColumnSelector("PROJECTMETA__PROJECTID", "PROJECTID"));
			descQs.addSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE", "DESCRIPTION"));
			descQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", "description"));
			IRelation descSubQuery = new SubqueryRelationship(descQs, "PROJECT_DESCRIPTION", "left.outer.join",
					new String[] { "PROJECT_DESCRIPTION__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs1.addRelation(descSubQuery);
		}

		// filters
		OrQueryFilter orFilter = new OrQueryFilter();
		{
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter(projectPrefix + "GLOBAL", "==", true, PixelDataType.BOOLEAN));
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUP_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			qs1.addExplicitFilter(orFilter);
		}

		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "TYPE", "==", projectTypes));
		}

		if (onlyTemplates) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "IS_TEMPLATE", "==", true,
					PixelDataType.BOOLEAN));
		}

		if (projectIdFilters != null && !projectIdFilters.isEmpty()) {
			qs1.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(projectPrefix + "PROJECTID", "==", projectIdFilters));
		}

		// filter based on permission filters
		if (permissionFilters != null && !permissionFilters.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "==",
					permissionFilters, PixelDataType.CONST_INT));
		}
		if (effectivePermissions != null && !effectivePermissions.isEmpty()) {
			qs1.addExplicitFilter(getEffectivePermissionFilter("USER_PERMISSIONS__PERMISSION",
					"GROUP_PERMISSIONS__PERMISSION", projectPrefix + "GLOBAL", effectivePermissions));
		}
		if (createdBy != null && !createdBy.isEmpty()) {
			qs1.addExplicitFilter(
					getCreatedByFilter(projectPrefix + "CREATEDBY", projectPrefix + "CREATEDBYTYPE", createdBy));
		}

		// Owners need to see every persona they created to manage their limit,
		// including those they have hidden from the ordinary agent directory.
		boolean managingPersonas = personas && createdBy != null && !createdBy.isEmpty()
				&& User.getUserIdAndType(user).containsAll(createdBy)
				&& List.of(AccessPermissionEnum.OWNER.getId()).equals(effectivePermissions);
		Set<String> inactive = personas || (projectTypes != null && projectTypes.contains("WORKSPACE"))
				? PersonaWorkspaces.inactiveFor(user)
				: Set.of();
		if (!managingPersonas) {
			if (!inactive.isEmpty()) {
				qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "PROJECTID", "!=",
						new ArrayList<>(inactive)));
			}
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PREFERENCES__VISIBILITY", "==",
					Arrays.asList(new Object[] { 1, null }), PixelDataType.CONST_INT));
		}
		// favorites only
		// remember, user preferences cast this to int
		if (favoritesOnly) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PREFERENCES__FAVORITE", "==", 1,
					PixelDataType.CONST_INT));
		}

		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTID", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTNAME", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter(projectPrefix + "PROJECTDISPLAYNAME", searchTerm));
			qs1.addExplicitFilter(searchFilter);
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
				qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "==", subQs));
			}
		}

		// add the sort
		if (sortFields == null || sortFields.isEmpty()) {
			qs1.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));
		} else {
			for (Map.Entry<String, String> sortEntry : sortFields.entrySet()) {
				String sortKey = sortEntry.getKey();
				String sortDirection = sortEntry.getValue();
				if (sortKey == null || sortDirection == null) {
					throw new SemossPixelException("Sort parameters cannot contain null keys or values");
				}
				// Underscores and case are ignored, so project_name matches PROJECTNAME
				String normalizedKey = sortKey.replace("_", "").toUpperCase();
				if ("PROJECTNAME".equals(normalizedKey)) {
					qs1.addOrderBy("low_project_name", sortDirection);
				} else if ("DATECREATED".equals(normalizedKey)) {
					qs1.addOrderBy(projectPrefix + "DATECREATED", sortDirection);
				} else if ("DATELASTEDITED".equals(normalizedKey)) {
					qs1.addOrderBy(projectPrefix + "DATELASTEDITED", sortDirection);
				} else {
					throw new SemossPixelException(
							"Invalid Sort Parameters passed: Only \"PROJECTNAME\", \"DATECREATED\", and \"DATELASTEDITED\" are supported");
				}
			}
		}
		// always add a secondary sort by project_id
		qs1.addOrderBy(new QueryColumnOrderBySelector("project_id"));

		// -1 adds no limit or offset to the query; the text is parsed as a double so
		// a value such as 10.0 is read too
		Long long_limit = -1L;
		Long long_offset = -1L;
		if (limit != null && !limit.trim().isEmpty()) {
			long_limit = ((Number) Double.parseDouble(limit)).longValue();
		}
		if (offset != null && !offset.trim().isEmpty()) {
			long_offset = ((Number) Double.parseDouble(offset)).longValue();
		}
		qs1.setLimit(long_limit);
		qs1.setOffSet(long_offset);

		List<Map<String, Object>> projects = QueryExecutionUtility.flushRsToMap(securityDb, qs1);
		if (managingPersonas) {
			for (Map<String, Object> row : projects) {
				row.put("digital_twin_active", !inactive.contains(row.get("project_id")));
			}
		}
		return projects;
	}

	/**
	 * Lists the ids of the projects the user or one of their teams holds a grant
	 * on, and of the public and discoverable ones when asked for. Without existing
	 * access it lists the projects neither the user nor their teams hold a grant on
	 * that are discoverable, or public when those are asked for too.
	 *
	 * @param user                  the user; their logins and teams come from the
	 *                              session
	 * @param projectTypes          keep only the projects of these types; null or
	 *                              empty for every type
	 * @param includeGlobal         whether to list public projects
	 * @param includeDiscoverable   whether to list discoverable projects; required
	 *                              when {@code includeExistingAccess} is false
	 * @param includeExistingAccess true to list the projects the user or one of
	 *                              their teams holds a grant on, false to leave
	 *                              them out
	 * @return the project ids
	 * @throws IllegalArgumentException when both {@code includeDiscoverable} and
	 *                                  {@code includeExistingAccess} are false
	 */
	public static List<String> getUserProjectIdList(User user, List<String> projectTypes, boolean includeGlobal,
			boolean includeDiscoverable, boolean includeExistingAccess) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String projectPrefix = "PROJECT__";
		String projectPermissionPrefix = "PROJECTPERMISSION__";
		String groupProjectPermissionPrefix = "GROUPPROJECTPERMISSION__";

		SelectQueryStruct qs1 = new SelectQueryStruct();

		// selectors
		qs1.addSelector(new QueryColumnSelector(projectPrefix + "PROJECTID", "project_id"));

		// filters
		OrQueryFilter orFilter = new OrQueryFilter();
		if (includeGlobal) {
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter(projectPrefix + "GLOBAL", "==", true, PixelDataType.BOOLEAN));
		}
		if (includeDiscoverable) {
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "DISCOVERABLE", "==", true,
					PixelDataType.BOOLEAN));
		}
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPrefix + "TYPE", "==", projectTypes));
		}
		// Without existing access, the grant subqueries below become NOT IN filters
		// every project must pass, rather than more ways for a project to match
		String existingAccessComparator = "==";
		if (!includeExistingAccess) {
			existingAccessComparator = "!=";
		}
		if (!includeExistingAccess && !includeDiscoverable) {
			throw new IllegalArgumentException(
					"Filter combinations can result in ids that the user does not have access to. Please adjust your parameters");
		}
		{
			// user access
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector(projectPermissionPrefix + "PROJECTID", "PROJECTID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			qs2.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(projectPermissionPrefix + "PERMISSION", "!=",
					null, PixelDataType.CONST_INT));
			IQueryFilter directAccess = SimpleQueryFilter.makeColToSubQuery(projectPrefix + "PROJECTID",
					existingAccessComparator, qs2);
			if (includeExistingAccess) {
				orFilter.addFilter(directAccess);
			} else {
				qs1.addExplicitFilter(directAccess);
			}
		}
		{
			SelectQueryStruct qs3 = new SelectQueryStruct();
			qs3.addSelector(new QueryColumnSelector(groupProjectPermissionPrefix + "PROJECTID", "PROJECTID"));
			qs3.addExplicitFilter(getUserGroupPermissionFilter(user, groupProjectPermissionPrefix));
			IQueryFilter groupAccess = SimpleQueryFilter.makeColToSubQuery(projectPrefix + "PROJECTID",
					existingAccessComparator, qs3);
			if (includeExistingAccess) {
				orFilter.addFilter(groupAccess);
			} else {
				qs1.addExplicitFilter(groupAccess);
			}
		}

		qs1.addExplicitFilter(orFilter);

		return QueryExecutionUtility.flushToListString(securityDb, qs1);
	}

	/**
	 * Get the public projects and the projects one of the user's logins holds a
	 * grant on, whether or not the user has hidden them.
	 *
	 * @param user the user; their logins come from the session
	 * @return one map per project, with its {@code project_id}, {@code
	 *         project_name}, {@code project_type} and {@code project_cost}
	 */
	public static List<Map<String, Object>> getAllUserProjectList(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__COST", "project_cost"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		List<Map<String, Object>> allGlobalEnginesMap = QueryExecutionUtility.flushRsToMap(securityDb, qs);

		SelectQueryStruct qs2 = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__COST", "project_cost"));
		qs2.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
		qs.addRelation("PROJECT", "PROJECTPERMISSION", "left.outer.join");

		List<Map<String, Object>> engineMap = QueryExecutionUtility.flushRsToMap(securityDb, qs2);
		engineMap.addAll(allGlobalEnginesMap);
		return engineMap;
	}

	/**
	 * Get the details of the projects the user can see, or of one of them: the
	 * public ones, and those the user or one of their teams holds a grant on.
	 * Projects the user has hidden are included.
	 *
	 * @param user          the user; their logins and teams come from the session
	 * @param projectFilter the id of the one project to get; null or empty for
	 *                      every project
	 * @return one map per project, with its details and {@code project_favorite},
	 *         sorted by display name; empty when the user cannot see the project
	 *         asked for
	 */
	public static List<Map<String, Object>> getUserProjectList(User user, String projectFilter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME", "project_display_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__COST", "project_cost"));
		qs.addSelector(new QueryColumnSelector("PROJECT__GLOBAL", "project_global"));
		qs.addSelector(new QueryColumnSelector("PROJECT__DISCOVERABLE", "project_discoverable"));
		qs.addSelector(new QueryColumnSelector("PROJECT__IS_TEMPLATE", "project_is_template"));
		qs.addSelector(new QueryColumnSelector("PROJECT__HAS_CUSTOM_LOGIN", "project_has_custom_login"));
		qs.addSelector(new QueryColumnSelector("PROJECT__CATALOGNAME", "project_catalog_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__CREATEDBY", "project_created_by"));
		qs.addSelector(new QueryColumnSelector("PROJECT__CREATEDBYTYPE", "project_created_by_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__DATECREATED", "project_date_created"));
		qs.addSelector(new QueryColumnSelector("PROJECT__DATELASTEDITED", "project_date_last_edited"));

		// dont forget reactors/portal information
		qs.addSelector(new QueryColumnSelector("PROJECT__PORTALPUBLISHED", "project_portal_published_date"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PORTALPUBLISHEDUSER", "project_published_user"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PORTALPUBLISHEDTYPE", "project_published_user_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__REACTORSCOMPILED", "project_reactors_compiled_date"));
		qs.addSelector(new QueryColumnSelector("PROJECT__REACTORSCOMPILEDUSER", "project_reactors_compiled_user"));
		qs.addSelector(new QueryColumnSelector("PROJECT__REACTORSCOMPILEDTYPE", "project_reactors_compiled_user_type"));
		qs.addSelector(
				QueryFunctionSelector.makeCol2ValCoalesceSelector("USER_PREFERENCES__FAVORITE", 0, "project_favorite"));
		// for sorting
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("PROJECT__PROJECTDISPLAYNAME", "PROJECT__PROJECTNAME", "display_name"),
				"low_project_name"));
		// back to the others
		if (projectFilter != null && !projectFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectFilter));
		}
		{
			OrQueryFilter orFilter = new OrQueryFilter();
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
			AndQueryFilter directAccess = new AndQueryFilter();
			directAccess.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			directAccess.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			orFilter.addFilter(directAccess);

			SelectQueryStruct groupAccess = new SelectQueryStruct();
			groupAccess.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__PROJECTID"));
			groupAccess.addExplicitFilter(getUserGroupPermissionFilter(user, "GROUPPROJECTPERMISSION__"));
			orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "==", groupAccess));
			qs.addExplicitFilter(orFilter);
		}
		qs.addRelation("PROJECT", "PROJECTPERMISSION", "left.outer.join");
		qs.addRelation(getUserPreferencesSubquery(securityDb, user));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * A left join, as USER_PREFERENCES, to the user's preferences on each project:
	 * FAVORITE is 1 when any of the user's logins favorited it, and VISIBILITY is 1
	 * when any of them shows it and 0 when they all hide it, both cast to int. A
	 * project the user has no preferences on joins to null.
	 *
	 * @param securityDb the security database
	 * @param user       the user; their logins come from the session
	 * @return the join to add to a query on PROJECT
	 */
	private static IRelation getUserPreferencesSubquery(IRDBMSEngine securityDb, User user) {
		SelectQueryStruct prefQs = new SelectQueryStruct();
		prefQs.addSelector(new QueryColumnSelector("USERPROJECTPREFERENCE__PROJECTID", "PROJECTID"));

		QueryFunctionSelector castFavorite = QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.CAST,
				"USERPROJECTPREFERENCE__FAVORITE", "castFavorite");
		castFavorite.setDataType(securityDb.getQueryUtil().getIntegerDataTypeName());
		prefQs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX, castFavorite, "FAVORITE"));
		QueryFunctionSelector castVisibility = QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.CAST,
				"USERPROJECTPREFERENCE__VISIBILITY", "castVisibility");
		castVisibility.setDataType(securityDb.getQueryUtil().getIntegerDataTypeName());
		prefQs.addSelector(
				QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX, castVisibility, "VISIBILITY"));
		prefQs.addGroupBy(new QueryColumnSelector("USERPROJECTPREFERENCE__PROJECTID", "PROJECTID"));
		prefQs.addExplicitFilter(
				getUserIdAndTypeFilter(user, "USERPROJECTPREFERENCE__USERID", "USERPROJECTPREFERENCE__TYPE"));
		return new SubqueryRelationship(prefQs, "USER_PREFERENCES", "left.outer.join",
				new String[] { "USER_PREFERENCES__PROJECTID", "PROJECT__PROJECTID", "=" });
	}

	/**
	 * Whether a project is discoverable, so that people without access can see it
	 * and ask for access.
	 *
	 * @param projectId the project
	 * @return whether the project is discoverable; false as well when it does not
	 *         exist or the lookup fails
	 */
	public static boolean projectIsDiscoverable(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		boolean isDiscoverable = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			// if you are here, you can request
			isDiscoverable = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to determine whether project is discoverable", e);
		}
		return isDiscoverable;
	}

	/**
	 * Get the details of the discoverable projects, or of one of them, whether or
	 * not anyone in particular already has access.
	 *
	 * @param projectFilter     the id of the one project to get; null or empty for
	 *                          every project
	 * @param projectTypeFilter keep only the projects of these types; null or empty
	 *                          for every type
	 * @return one map per project, with its details, sorted by project name; empty
	 *         when the project asked for is not discoverable
	 */
	public static List<Map<String, Object>> getDiscoverableProjectList(String projectFilter,
			List<String> projectTypeFilter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME", "project_display_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__COST", "project_cost"));
		qs.addSelector(new QueryColumnSelector("PROJECT__GLOBAL", "project_global"));
		qs.addSelector(new QueryColumnSelector("PROJECT__DISCOVERABLE", "project_discoverable"));
		qs.addSelector(new QueryColumnSelector("PROJECT__IS_TEMPLATE", "project_is_template"));
		qs.addSelector(new QueryColumnSelector("PROJECT__HAS_CUSTOM_LOGIN", "project_has_custom_login"));
		qs.addSelector(new QueryColumnSelector("PROJECT__CATALOGNAME", "project_catalog_name"));
		qs.addSelector(new QueryColumnSelector("PROJECT__CREATEDBY", "project_created_by"));
		qs.addSelector(new QueryColumnSelector("PROJECT__CREATEDBYTYPE", "project_created_by_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__DATECREATED", "project_date_created"));
		qs.addSelector(new QueryColumnSelector("PROJECT__DATELASTEDITED", "project_date_last_edited"));
		// dont forget reactors/portal information
		qs.addSelector(new QueryColumnSelector("PROJECT__PORTALPUBLISHED", "project_portal_published_date"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PORTALPUBLISHEDUSER", "project_published_user"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PORTALPUBLISHEDTYPE", "project_published_user_type"));
		qs.addSelector(new QueryColumnSelector("PROJECT__REACTORSCOMPILED", "project_reactors_compiled_date"));
		qs.addSelector(new QueryColumnSelector("PROJECT__REACTORSCOMPILEDUSER", "project_reactors_compiled_user"));
		qs.addSelector(new QueryColumnSelector("PROJECT__REACTORSCOMPILEDTYPE", "project_reactors_compiled_user_type"));
		// for storting
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, "PROJECT__PROJECTNAME",
				"low_project_name"));
		if (projectFilter != null && !projectFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectFilter));
		}
		if (projectTypeFilter != null && !projectTypeFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__TYPE", "==", projectTypeFilter));
		}
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get the details of the discoverable projects the user can ask for access to:
	 * those that are not public and that the user has no access to now, on a grant
	 * of their own or through a login provider group or custom team they are in.
	 *
	 * @param user                  the user; their logins and login provider groups
	 *                              come from the session
	 * @param projectTypes          keep only the projects of these types; null or
	 *                              empty for every type
	 * @param projectFilters        keep only these project ids; null or empty for
	 *                              every project
	 * @param projectMetadataFilter keep only the projects whose metadata holds each
	 *                              of these key and value pairs; null or empty for
	 *                              no filter
	 * @param searchTerm            keep only the projects whose id, name, or
	 *                              display name matches; null or blank for no
	 *                              search
	 * @param limit                 the most projects to return; null or blank for
	 *                              no limit
	 * @param offset                how many projects to skip; null or blank for
	 *                              none
	 * @return one map per project, with its details, sorted by project name
	 */
	public static List<Map<String, Object>> getUserDiscoverableProjectList(User user, List<String> projectTypes,
			List<String> projectFilters, Map<String, Object> projectMetadataFilter, String searchTerm, String limit,
			String offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		SelectQueryStruct qs1 = new SelectQueryStruct();
		// selectors
		qs1.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "project_id"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "project_name"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME", "project_display_name"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__TYPE", "project_type"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__COST", "project_cost"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__GLOBAL", "project_global"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__DISCOVERABLE", "project_discoverable"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__CATALOGNAME", "project_catalog_name"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__CREATEDBY", "project_created_by"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__CREATEDBYTYPE", "project_created_by_type"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__DATECREATED", "project_date_created"));
		qs1.addSelector(new QueryColumnSelector("PROJECT__DATELASTEDITED", "project_date_last_edited"));
		qs1.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, "PROJECT__PROJECTNAME",
				"low_project_name"));
		// only care about discoverable engines
		qs1.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		// A public project is one the user can view already
		qs1.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", false, PixelDataType.BOOLEAN));
		// remove user permission access
		{
			SelectQueryStruct subQsUser = new SelectQueryStruct();
			subQsUser.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID"));
			subQsUser.addExplicitFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "!=", subQsUser));
		}
		// remove team permission access; with no teams there is nothing to leave out
		SelectQueryStruct teamProjectIds = CurrentPermissionLevel
				.teamResourceIdsQuery(PermissionTargetResource.TargetResourceType.PROJECT, user);
		if (teamProjectIds != null) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "!=", teamProjectIds));
		}
		// filters
		if (projectFilters != null && !projectFilters.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectFilters));
		}
		if (projectTypes != null && !projectTypes.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__TYPE", "==", projectTypes));
		}
		// optional word filter on the engine name
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("PROJECT__PROJECTID", searchTerm));
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("PROJECT__PROJECTNAME", searchTerm));
			searchFilter.addFilter(
					securityDb.getQueryUtil().getSearchRegexFilter("PROJECT__PROJECTDISPLAYNAME", searchTerm));
			qs1.addExplicitFilter(searchFilter);
		}
		// filtering by enginemeta key-value pairs (i.e. <tag>:value): for each pair,
		// add in-filter against engineids from subquery
		if (projectMetadataFilter != null && !projectMetadataFilter.isEmpty()) {
			for (String k : projectMetadataFilter.keySet()) {
				SelectQueryStruct subQs = new SelectQueryStruct();
				subQs.addSelector(new QueryColumnSelector("PROJECTMETA__PROJECTID"));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", k));
				subQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAVALUE", "==",
						projectMetadataFilter.get(k)));
				qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("PROJECT__PROJECTID", "==", subQs));
			}
		}

		// add the sort
		qs1.addOrderBy(new QueryColumnOrderBySelector("low_project_name"));

		Long long_limit = -1L;
		Long long_offset = -1L;
		if (limit != null && !limit.trim().isEmpty()) {
			long_limit = ((Number) Double.parseDouble(limit)).longValue();
		}
		if (offset != null && !offset.trim().isEmpty()) {
			long_offset = ((Number) Double.parseDouble(offset)).longValue();
		}
		qs1.setLimit(long_limit);
		qs1.setOffSet(long_offset);

		return QueryExecutionUtility.flushRsToMap(securityDb, qs1);
	}

	/**
	 * Show or hide a project in the user's lists, for each of their logins. The
	 * visibility is saved in USERPROJECTPREFERENCE, apart from the user's
	 * permissions, and changes only this project.
	 *
	 * @param user       the user
	 * @param projectId  the project
	 * @param visibility true to show the project, false to hide it
	 * @throws IllegalAccessException when the user cannot view the project
	 * @throws Exception              when the visibility cannot be saved
	 */
	public static void setProjectVisibility(User user, String projectId, boolean visibility) throws Exception {
		if (!userCanViewProject(user, projectId)) {
			throw new IllegalAccessException("The user doesn't have the permission to show or hide this project.");
		}
		setUserPreference(user, "USERPROJECTPREFERENCE", List.of(Pair.with("PROJECTID", projectId)), "VISIBILITY",
				visibility);
	}

	/**
	 * Favorite or unfavorite a project for each of the user's logins. The favorite
	 * is saved in USERPROJECTPREFERENCE, apart from the user's permissions, so a
	 * user can favorite a public project they have no direct access to.
	 *
	 * @param user       the user
	 * @param projectId  the project
	 * @param isFavorite true to favorite the project, false to unfavorite it
	 * @throws IllegalAccessException when the project is not public and the user
	 *                                cannot view it
	 * @throws Exception              when the favorite cannot be saved
	 */
	public static void setProjectFavorite(User user, String projectId, boolean isFavorite) throws Exception {
		if (!projectIsGlobal(projectId) && !userCanViewProject(user, projectId)) {
			throw new IllegalAccessException("The user doesn't have the permission to favorite this project.");
		}
		setUserPreference(user, "USERPROJECTPREFERENCE", List.of(Pair.with("PROJECTID", projectId)), "FAVORITE",
				isFavorite);
	}

	///////////////////////////////////////////////
	///////////////////////////////////////////////
	///////////////// PROJECTS/////////////////////

	/**
	 * Lists the projects one of the user's logins holds a grant on, together with
	 * every public project. Team grants are not counted.
	 *
	 * @param user the user; their logins come from the session
	 * @return the project ids
	 */
	public static Set<String> getProjectsUserHasExplicitAccess(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		OrQueryFilter orFilter = new OrQueryFilter();
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		orFilter.addFilter(getUserGrantsFilter(user, "PROJECTPERMISSION"));
		qs.addExplicitFilter(orFilter);
		qs.addRelation("PROJECT", "PROJECTPERMISSION", "left.outer.join");
		return QueryExecutionUtility.flushToSetString(securityDb, qs, false);
	}

	/**
	 * Whether one of the user's logins holds a level on the project on a grant that
	 * has not ended. Being public or shared with a team does not count.
	 *
	 * @param user      the user; their logins come from the session
	 * @param projectId the project
	 * @return whether the user holds a grant of their own on the project
	 */
	public static boolean userHasExplicitAccess(User user, String projectId) {
		return SecurityUserProjectUtils.getUserProjectPermission(user, projectId) != null;
	}

	/**
	 * Reads the name of each of the given projects.
	 *
	 * @param dbFilter the project ids
	 * @return one map per project found, with its {@code PROJECTID} and {@code
	 *         PROJECTNAME}
	 */
	public static List<Map<String, Object>> getProjectInfo(Collection dbFilter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", dbFilter));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Get the list of projects the user does not have access to but can request,
	 * which are the discoverable projects outside the given ones.
	 *
	 * @param allUserProjects the ids of the projects the user has access to, which
	 *                        are left out
	 * @return one map per project, with its {@code PROJECTID} and {@code
	 *         PROJECTNAME}
	 */
	public static List<Map<String, Object>> getUserRequestableProjects(Collection<String> allUserProjects) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "!=", allUserProjects));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Whether people without access can ask for access to a project, which is when
	 * it is discoverable.
	 *
	 * @param projectId the project
	 * @return whether access to the project can be asked for; false as well when it
	 *         does not exist or the lookup fails
	 */
	public static boolean canRequestProject(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECT__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		boolean canRequest = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			// if you are here, you can request
			canRequest = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to determine whether the user can request project access", e);
		}
		return canRequest;
	}

	/**
	 * Lists the emails of the people who own a project on a grant of their own,
	 * such as to write to them about a request for access. Owners through a team
	 * are not listed, and neither is an owner with no email.
	 *
	 * @param projectId the project
	 * @return the owners' emails, in the order of their user ids, or an empty list
	 *         when no one with an email owns the project directly
	 */
	public static List<String> getProjectOwners(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PERMISSION__ID", "==", AccessPermissionEnum.OWNER.getId()));
		qs.addRelation("SMSS_USER", "PROJECTPERMISSION", "inner.join");
		qs.addRelation("PROJECTPERMISSION", "PERMISSION", "inner.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));
		return readUserEmails(securityDb, qs);
	}

	/**
	 * Lists every metadata key defined for projects.
	 *
	 * @return the metadata keys
	 */
	public static List<String> getAllMetakeys() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTMETAKEYS__METAKEY"));
		List<String> metakeys = QueryExecutionUtility.flushToListString(securityDb, qs);
		return metakeys;
	}

	/**
	 * Reads the settings of the project metadata keys: whether each takes one value
	 * or many, its display order and options, and its default values. Reads only
	 * the given key when one is passed, or every key otherwise.
	 *
	 * @param metakey the metadata key to read; null or empty for every key
	 * @return one map per key, with its {@code metakey}, {@code single_multi},
	 *         {@code display_order} and {@code display_options}, and its default
	 *         values as {@code display_values}
	 */
	public static List<Map<String, Object>> getMetakeyOptions(String metakey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTMETAKEYS__METAKEY", "metakey"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETAKEYS__SINGLEMULTI", "single_multi"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETAKEYS__DISPLAYORDER", "display_order"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETAKEYS__DISPLAYOPTIONS", "display_options"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETAKEYS__DEFAULTVALUES", "display_values"));
		if (metakey != null && !metakey.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETAKEYS__METAKEY", "==", metakey));
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Replaces every project metadata key definition with the given ones, by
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
		return replaceMetakeyOptions(Constants.PROJECT_METAKEYS, metaoptions);
	}

	/**
	 * Get the metadata values the projects have for the given keys, with how many
	 * times each is used.
	 *
	 * @param projectFilters count only the metadata of these project ids; null or
	 *                       empty for every project
	 * @param metaKeys       the metadata keys to read
	 * @return one map per key and value, with its {@code METAKEY}, {@code
	 *         METAVALUE} and {@code count}
	 */
	public static List<Map<String, Object>> getAvailableMetaValues(List<String> projectFilters, List<String> metaKeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE"));
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE"));
		qs.addSelector(fSelector);
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", metaKeys));
		if (projectFilters != null && !projectFilters.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__PROJECTID", "==", projectFilters));
		}
		// group
		qs.addGroupBy(new QueryColumnSelector("PROJECTMETA__METAKEY"));
		qs.addGroupBy(new QueryColumnSelector("PROJECTMETA__METAVALUE"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Saves a person's request for access to a project, to wait for a decision. An
	 * earlier request of theirs on the project that still waits is marked old, in
	 * the same transaction.
	 *
	 * @param userId        the login id of the person the access is for
	 * @param userType      that person's login type
	 * @param projectId     the project
	 * @param requestReason why the access is asked for, or null
	 * @param permission    the level asked for, as an {@link AccessPermissionEnum}
	 *                      id
	 * @param user          the signed in user, whose primary login is recorded as
	 *                      the one who submitted the request
	 * @throws IllegalArgumentException when the request cannot be saved
	 */
	public static void setUserAccessRequest(String userId, String userType, String projectId, String requestReason,
			int permission, User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first mark previously undecided requests as old
				String updateQ = "UPDATE PROJECTACCESSREQUEST SET APPROVER_DECISION = 'OLD' WHERE REQUEST_USERID=? AND REQUEST_TYPE=? AND PROJECTID=? AND APPROVER_DECISION='NEW_REQUEST'";
				AbstractSqlQueryUtil securityQueryUtil = securityDb.getQueryUtil();
				try {
					int index = 1;
					try (PreparedStatement updatePs = connection.prepareStatement(updateQ)) {
						updatePs.setString(index++, userId);
						updatePs.setString(index++, userType);
						updatePs.setString(index++, projectId);
						updatePs.execute();

					}
				} catch (Exception e) {
					classLogger.error("Failed to mark the earlier access requests of user {} for project {} as old",
							Utility.cleanLogString(userId), Utility.cleanLogString(projectId), e);
					throw new IllegalArgumentException(
							"An error occurred while marking old user access request with detailed message = "
									+ e.getMessage());
				}

				// grab user info who is submitting request
				Pair<String, String> requesterDetails = User.getPrimaryUserIdAndTypePair(user);

				// now we do the new insert
				String insertQ = "INSERT INTO PROJECTACCESSREQUEST "
						+ "(ID, REQUEST_USERID, REQUEST_TYPE, REQUEST_TIMESTAMP, REQUEST_REASON, PROJECTID, PERMISSION, SUBMITTED_BY_USERID, SUBMITTED_BY_TYPE, APPROVER_DECISION) "
						+ "VALUES (?,?,?,?,?,?,?,?,?,'NEW_REQUEST')";
				try {
					java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

					int index = 1;
					try (PreparedStatement insertPs = connection.prepareStatement(insertQ)) {
						insertPs.setString(index++, UUID.randomUUID().toString());
						insertPs.setString(index++, userId);
						insertPs.setString(index++, userType);
						insertPs.setTimestamp(index++, timestamp);
						securityQueryUtil.setNullableLargeText(insertPs, index++, requestReason);
						insertPs.setString(index++, projectId);
						insertPs.setInt(index++, permission);
						insertPs.setString(index++, requesterDetails.getValue0());
						insertPs.setString(index++, requesterDetails.getValue1());
						insertPs.execute();

					}
				} catch (Exception e) {
					classLogger.error("Failed to add the access request of user {} for project {}",
							Utility.cleanLogString(userId), Utility.cleanLogString(projectId), e);
					throw new IllegalArgumentException(
							"An error occurred while adding user access request detailed message = " + e.getMessage());
				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to save the access request of user {} for project {}",
					Utility.cleanLogString(userId), Utility.cleanLogString(projectId), e);
			throw new IllegalArgumentException(
					"An error occurred while saving the user access request with detailed message = " + e.getMessage());
		}
	}

	/**
	 * The level the user asked for in their access request on the project that
	 * waits for a decision, from their primary login's newest one, or -1 when none
	 * waits.
	 *
	 * @param user      the signed in user, whose primary login the request is
	 *                  matched on
	 * @param projectId the project
	 * @return the level's id, or -1 when there is no such request or the lookup
	 *         fails
	 */
	public static int getUserPendingAccessRequest(User user, String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// grab user info who is submitting request
		Pair<String, String> requesterDetails = User.getPrimaryUserIdAndTypePair(user);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__REQUEST_USERID", "==",
				requesterDetails.getValue0()));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__REQUEST_TYPE", "==",
				requesterDetails.getValue1()));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__PROJECTID", "==", projectId));
		// a request waits only while it is NEW_REQUEST: it is approved, denied,
		// withdrawn by the person who made it, or marked old by a newer one
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		qs.addOrderBy("PROJECTACCESSREQUEST__REQUEST_TIMESTAMP", "desc");
		int requestedPermission = -1;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				requestedPermission = ((Number) wrapper.next().getValues()[0]).intValue();
			}
		} catch (Exception e) {
			classLogger.error("Failed to retrieve pending user access requests", e);
		}

		return requestedPermission;
	}

	/**
	 * Lists the access requests on a project that wait for a decision, with the
	 * name, email and username of the person each is for. A request is listed only
	 * when that person's id and login type have an account.
	 *
	 * @param projectId the project
	 * @return one map per request, with its {@code ID}, the person's {@code
	 *         REQUEST_USERID}, {@code REQUEST_TYPE}, {@code NAME}, {@code EMAIL}
	 *         and {@code USERNAME}, when it was made, the {@code PERMISSION} asked
	 *         for as a level id, and the approver columns
	 */
	public static List<Map<String, Object>> getUserAccessRequestsByProject(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__ID"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__REQUEST_USERID"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__REQUEST_TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__REQUEST_TIMESTAMP"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__PROJECTID"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__PERMISSION"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__APPROVER_USERID"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__APPROVER_TYPE"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__APPROVER_DECISION"));
		qs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__APPROVER_TIMESTAMP"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__PROJECTID", "==", projectId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		qs.addRelation("PROJECTACCESSREQUEST__REQUEST_USERID", "SMSS_USER__ID", "inner.join");
		qs.addRelation("PROJECTACCESSREQUEST__REQUEST_TYPE", "SMSS_USER__TYPE", "inner.join");
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * The signed in user's own access request on a project that waits for a
	 * decision, made with any of their logins. Asking again replaces it, so there
	 * is at most one.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @return the request: {@code id}, {@code permission} (the level asked for),
	 *         {@code comment} and {@code requestedAt} (UTC, ISO 8601); null when
	 *         the user has none waiting
	 */
	public static Map<String, Object> getUserWaitingAccessRequest(User user, String projectId) {
		return OwnAccessRequests.waiting(OwnAccessRequests.PROJECT, projectId, user);
	}

	/**
	 * Withdraws the signed in user's own access request on a project that waits for
	 * a decision. The request is kept, marked withdrawn by the user.
	 *
	 * @param user      the signed in user
	 * @param projectId the project
	 * @return true when a waiting request was withdrawn, false when the user had
	 *         none
	 */
	public static boolean withdrawUserAccessRequest(User user, String projectId) {
		return OwnAccessRequests.withdraw(OwnAccessRequests.PROJECT, projectId, user);
	}

	/**
	 * Approves access requests, as a permission batch: each person gets the level
	 * they asked for, and the project's own requests are marked approved in the
	 * same transaction, so either the access and the approvals are all saved or
	 * none of them is. The project's editors can; only its owners give or change
	 * Author access.
	 *
	 * <p>
	 * Once the save has committed, each requester is sent a notification and an
	 * email, which say when the access ends. Each is sent on its own, and a failure
	 * is logged and does not undo the save; nothing is sent when the save fails.
	 * </p>
	 *
	 * @param user      the user approving
	 * @param projectId the project
	 * @param requests  the requests, each with {@code requestid}, {@code userid},
	 *                  {@code type} and {@code permission}
	 * @param endDate   when the access ends, blank for never, or null to keep the
	 *                  end date of the people who have access and give the others
	 *                  access that never ends
	 *
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void approveProjectUserAccessRequests(User user, String projectId, List<Map<String, String>> requests,
			String endDate) throws IllegalAccessException {
		PermissionTargetResource target = PermissionTargetResource.project(projectId);
		PermissionBatchUtils.saveChanges(user, target, PermissionBatchUtils.approvalChanges(target, requests, endDate),
				PermissionBatchOptions.userMode().approving(target, requests),
				PermissionErrorRules.forApprovals(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION,
						"Insufficient privileges to modify this project's permissions."));

		// notifications and emails go out after the save, and a failure does not
		// undo it
		if (Utility.isNotificationDatabaseEnabled()) {
			for (Map<String, String> request : requests) {
				try {
					// read back from the save, which may have kept the end date they had
					String accessEndsAt = PermissionBatchUtils.readPersonEndDate(target, request.get("userid"),
							request.get("type"));
					NotificationDbUtils.createNotification(user, request.get("userid"), request.get("type"), projectId,
							NotificationConstants.Type.REQUEST_APPROVAL, NotificationConstants.APP_CATALOG,
							NotificationConstants.Priority.MEDIUM, null, request.get("permission"), accessEndsAt,
							NotificationConstants.DisplaySurface.BELL);
					EmailUtility.sendAccessRequestApprovalEmailNotification(user, request.get("userid"),
							request.get("type"), projectId, request.get("permission"), accessEndsAt,
							EmailUtility.RESOURCE_TYPE.PROJECT);
				} catch (Exception e) {
					classLogger.warn("Could not tell {} their request for project {} was approved",
							request.get("userid"), projectId, e);
				}
			}
		}
	}

	/**
	 * Denies access requests to a project: each of the project's own requests is
	 * marked denied, by the user, and its requester is read back, in one
	 * transaction. Only the project's owners can, directly or through a team.
	 *
	 * <p>
	 * Once the denials have committed, each requester is sent a notification, from
	 * the requesters read in that transaction. Each is sent on its own, and a
	 * failure is logged and does not undo the denials; nothing is sent when the
	 * denials fail.
	 * </p>
	 *
	 * @param user          the user denying
	 * @param projectId     the project
	 * @param requestIdList the requests' ids
	 * @throws IllegalAccessException when the user is not an editor or not an owner
	 *                                of the project
	 */
	public static void denyProjectUserAccessRequests(User user, String projectId, List<String> requestIdList)
			throws IllegalAccessException {
		List<Map<String, Object>> denied = PermissionBatchUtils.denyRequests(user,
				PermissionTargetResource.project(projectId), requestIdList, PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalAccess(PermissionProblem.ErrorCode.OWNERS_ONLY,
								"Insufficient privileges to deny user access requests.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred while updating user access request"));

		// notifications go out after the save, and a failure does not undo it
		if (Utility.isNotificationDatabaseEnabled()) {
			for (Map<String, Object> request : denied) {
				Integer permission = (Integer) request.get("permission");
				if (permission == null) {
					// the notification names the level asked for, so a request with none
					// gets no notification
					continue;
				}
				try {
					NotificationDbUtils.createNotification(user, (String) request.get("userId"),
							(String) request.get("type"), projectId, NotificationConstants.Type.REQUEST_DENIAL,
							NotificationConstants.APP_CATALOG, NotificationConstants.Priority.MEDIUM, null,
							AccessPermissionEnum.getLevelNameByIdOrReadOnly(permission),
							NotificationConstants.DisplaySurface.BELL);
				} catch (Exception e) {
					classLogger.warn("Could not tell the requester that request {} for project {} was denied",
							request.get("requestId"), projectId, e);
				}
			}
		}
	}

	/**
	 * Gives many people access to a project together, as a permission batch, and
	 * tells them. Each entry has {@code userid}, {@code permission} and, when
	 * known, {@code type}; every row gets the same end date.
	 *
	 * @param user       the user giving access
	 * @param projectId  the project
	 * @param permission the people and their levels
	 * @param endDate    when the access ends, or null
	 * @throws IllegalAccessException when the user cannot give access
	 */
	public static void addProjectUserPermissions(User user, String projectId, List<Map<String, String>> permission,
			String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				PermissionBatchUtils.peopleChanges(PermissionChange.Action.ADD, permission, endDate),
				PermissionBatchOptions.userMode().notifying(true, false),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"The following users already have access to this project. Please edit the existing permission level: ")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"As a non-owner, you cannot add owner user access.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding user permissions for this project"));
	}

	/**
	 * Takes many people's access to a project away together, as a permission batch.
	 * Their permissions on its insights stay.
	 *
	 * @param user           the user taking the access away
	 * @param existingLogins the people, each by user id and login type; a null type
	 *                       takes the type of the id's sole login
	 * @param projectId      the project
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void removeProjectUsers(User user, List<Pair<String, String>> existingLogins, String projectId)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.project(projectId),
				PermissionChange.forPeople(PermissionChange.Action.REMOVE, existingLogins, null),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify user permission for the following users who do not currently have access to the project: ")
						.illegalArgument(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
								"As a non-owner, you cannot remove access of an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the users from this project"));
	}

	/**
	 * Lists the logins that own a project on a grant of their own, such as to
	 * notify them about the project. Owners through a team are not listed.
	 *
	 * @param projectId the project
	 * @return one map per owner, with the login's {@code userId} and {@code
	 *         userType}
	 */
	public static List<Map<String, Object>> getProjectAuthors(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "userId"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "userType"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PROJECTID", "==", projectId));
		// 1 is OWNER, which the UI calls Author
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__PERMISSION", "==", 1));
		qs.addRelation("SMSS_USER", "PROJECTPERMISSION", "inner.join");

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Maps each of the given project ids to its project name. Ids with no project
	 * are left out, and no ids give an empty map.
	 *
	 * @param projectIds the project ids, or null or empty for none
	 * @return the name of each project found, by project id
	 */
	public static Map<String, String> getProjectNamesByIds(Collection<String> projectIds) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Map<String, String> projectMap = new HashMap<>();
		if (projectIds == null || projectIds.isEmpty()) {
			return projectMap;
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "id"));
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "name"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectIds));

		List<Map<String, Object>> resultList = QueryExecutionUtility.flushRsToMap(securityDb, qs);
		if (resultList != null) {
			for (Map<String, Object> row : resultList) {
				projectMap.put(String.valueOf(row.get("id")), String.valueOf(row.get("name")));
			}
		}
		return projectMap;
	}

	/**
	 * Maps each of the given project ids to the name its project shows: the display
	 * name, or the project name when the project has no display name. Ids with no
	 * project are left out, and no ids give an empty map. The ids are looked up
	 * {@link #PROJECT_IDS_PER_READ} at a time.
	 *
	 * @param projectIds the project ids
	 * @return the shown name of each project found, by project id
	 */
	public static Map<String, String> getProjectDisplayNamesByIds(Collection<String> projectIds) {
		Map<String, String> projectMap = new HashMap<>();
		if (projectIds == null || projectIds.isEmpty()) {
			return projectMap;
		}

		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<String> ids = new ArrayList<>(projectIds);
		for (int start = 0; start < ids.size(); start += PROJECT_IDS_PER_READ) {
			List<String> part = ids.subList(start, Math.min(start + PROJECT_IDS_PER_READ, ids.size()));
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID", "id"));
			qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTDISPLAYNAME", "displayName"));
			qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTNAME", "name"));
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", new ArrayList<>(part)));

			List<Map<String, Object>> resultList = QueryExecutionUtility.flushRsToMap(securityDb, qs);
			if (resultList != null) {
				for (Map<String, Object> row : resultList) {
					String displayName = ValueUtils.trimToNull(row.get("displayName"));
					String name = displayName != null ? displayName : ValueUtils.trimToNull(row.get("name"));
					if (name != null) {
						projectMap.put(String.valueOf(row.get("id")), name);
					}
				}
			}
		}
		return projectMap;
	}

}
