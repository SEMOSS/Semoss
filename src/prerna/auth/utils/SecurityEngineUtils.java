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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.access.UserAccess;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.notifications.NotificationDbUtils;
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
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.EmailUtility;
import prerna.util.InternalUtility;
import prerna.util.NotificationConstants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;

public class SecurityEngineUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityEngineUtils.class);

	private static final String INSUFFICIENT_PRIVILEGES = "Insufficient privileges to modify this engine's permissions.";
	private static final String NOT_HIGH_ENOUGH = "The user doesn't have the high enough permissions to modify this users engine permission.";
	private static final String CANNOT_GIVE_OWNER = "Cannot give owner level access to this engine since you are not currently an owner.";
	static final String GRANTEES_NEED_OWNER = "Only this engine's owners can change which apps and engines can use "
			+ "it.";
	static final String GRANTEE_HAS_NO_ACCESS = "This app or engine does not currently have access to the engine.";
	static final String GRANTEE_DOES_NOT_EXIST = "This app or engine does not exist.";
	static final String GRANTEE_WRITE_FAILED = "An error occurred saving this access to the engine";
	private static final String INSERT_ENGINE = "INSERT INTO ENGINE (ENGINEID, ENGINENAME, ENGINETYPE, ENGINESUBTYPE, "
			+ "COST, GLOBAL, DISCOVERABLE, CREATEDBY, CREATEDBYTYPE, DATECREATED, ENGINEDISPLAYNAME) "
			+ "VALUES (?,?,?,?,?,?,?,?,?,?,?)";

	/**
	 * Adds an engine to the security database as one that is not public, or updates
	 * the type and subtype of one that is there already. A caller that knows
	 * whether the engine is public says so with
	 * {@link #addEngine(String, boolean, User)}, whose rules for the user apply
	 * here too.
	 *
	 * @param engineId the engine; nothing is done for the platform's own databases
	 *                 and for asset engines
	 * @param user     the signed in user, or null when the platform registers the
	 *                 engine
	 */
	@Deprecated
	public static void addEngine(String engineId, User user) {
		if (ignoreDatabase(engineId)) {
			// dont add local master or security db to security db
			return;
		}
		// default engine is not global
		addEngine(engineId, false, user);
	}

	/**
	 * Adds an engine to the security database from its smss, or updates the type
	 * and subtype of one that is there already.
	 *
	 * <p>
	 * With a user, a new engine needs the creation rules of
	 * {@link #addEngine(String, String, String, IEngine.CATALOG_TYPE, String, String, boolean, User)},
	 * and an engine that is there already needs the user to be able to edit it.
	 * With no user, the platform registers the engine as its smss describes it,
	 * which gives no one access to it.
	 *
	 * @param engineId the engine
	 * @param global   whether a new engine is public
	 * @param user     the signed in user, or null when the platform registers the
	 *                 engine
	 * @throws IllegalArgumentException when the user may not add or update the
	 *                                  engine
	 */
	public static void addEngine(String engineId, boolean global, User user) {
		if (ignoreDatabase(engineId)) {
			// dont add local master or security db to security db
			return;
		}
		String smssFile = InternalUtility.getEngineSmssPath(engineId) + "";
		Properties prop = Utility.loadProperties(smssFile);

		String engineName = prop.getProperty(Constants.ENGINE_ALIAS);
		if (engineName == null) {
			engineName = engineId;
		}

		String displayName = prop.getProperty(Constants.ENGINE_DISPLAY_NAME);
		if (displayName == null || displayName.trim().isEmpty()) {
			displayName = engineName;
		}

		Object[] typeAndCost = getEngineTypeAndSubTypeAndCost(prop);
		IEngine.CATALOG_TYPE engineType = (IEngine.CATALOG_TYPE) typeAndCost[0];
		boolean engineExists = containsEngineId(engineId);
		if (engineExists) {
			// An engine already listed keeps its name, access and public setting;
			// only its type and subtype are read again from the smss
			if (user != null) {
				ResourceWriteAccess.requireEngine(user, engineId, AccessPermissionEnum.EDIT);
			}
			updateEngineTypeAndSubType(engineId, engineType, (String) typeAndCost[1]);
			classLogger.info("Security database already contains engine of type {} with unique id = {}", typeAndCost[0],
					Utility.cleanLogString(SmssUtilities.getUniqueName(prop)));
		} else {
			addEngine(engineId, engineName, displayName, engineType, (String) typeAndCost[1], (String) typeAndCost[2],
					global, user);
		}

		// A model's metadata is saved from its smss whether the engine is new or
		// already listed; a failure there leaves the engine cataloged without it
		if (engineType == IEngine.CATALOG_TYPE.MODEL) {
			try {
				SecurityModelMetadataUtils.upsertModelMetadata(engineId, prop);
			} catch (Exception e) {
				classLogger.error("Failed to save model metadata for engine {}. The engine is cataloged without it",
						Utility.cleanLogString(engineId), e);
			}
		}

		classLogger.info("Finished adding engine = {}", Utility.cleanLogString(engineId));
	}

	/**
	 * Reads an engine's type, subtype and cost for the catalog from its smss. The
	 * type and subtype come from the engine class the smss names, with the type as
	 * the enum {@link IEngine.CATALOG_TYPE} and not the text it is stored as. The
	 * cost is always {@code $}.
	 *
	 * @param smssProp the engine's smss properties, which must name its class under
	 *                 {@link Constants#ENGINE_TYPE}
	 * @return the type, the subtype and the cost, in that order; a type or subtype
	 *         that cannot be read from the class is null
	 */
	public static Object[] getEngineTypeAndSubTypeAndCost(Properties smssProp) {
		IEngine.CATALOG_TYPE engineType = null;
		String engineSubType = null;
		String engineCost = "$";

		String rawType = smssProp.get(Constants.ENGINE_TYPE).toString();
		// The engine class the smss names is built with its no-argument
		// constructor only to ask it for its catalog type and subtype; on a
		// failure, whatever was not read stays null
		try {
			IEngine emptyClass = (IEngine) Class.forName(rawType).getConstructor().newInstance();
			engineType = emptyClass.getCatalogType();
			engineSubType = emptyClass.getCatalogSubType(smssProp);
		} catch (Exception e) {
			classLogger.warn("Unknown class name = {}", rawType);
		}

		return new Object[] { engineType, engineSubType, engineCost };
	}

	/**
	 * Reads an engine's type from the security database, as the enum
	 * {@link IEngine.CATALOG_TYPE} and not the text it is stored as.
	 *
	 * @param engineId the engine's id
	 * @return the engine's type
	 * @throws IllegalArgumentException when no engine has the id, or its stored
	 *                                  type is not a catalog type
	 */
	public static IEngine.CATALOG_TYPE getEngineType(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineId));
		List<Object[]> results = QueryExecutionUtility.flushRsToListOfObjArray(securityDb, qs);
		if (results == null || results.isEmpty()) {
			throw new IllegalArgumentException("Could not find engine with id " + engineId);
		}
		Object[] result = results.get(0);
		return IEngine.CATALOG_TYPE.valueOf(result[0] + "");
	}

	/**
	 * Reads an engine's type and subtype from the security database, with the type
	 * as the enum {@link IEngine.CATALOG_TYPE} and not the text it is stored as.
	 *
	 * @param engineId the engine's id
	 * @return the type, then the subtype as text, which is null when the engine has
	 *         none
	 * @throws IllegalArgumentException when no engine has the id, or its stored
	 *                                  type is not a catalog type
	 */
	public static Object[] getEngineTypeAndSubtype(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineId));
		List<Object[]> results = QueryExecutionUtility.flushRsToListOfObjArray(securityDb, qs);
		if (results == null || results.isEmpty()) {
			throw new IllegalArgumentException("Could not find engine with id " + engineId);
		}
		Object[] result = results.get(0);
		result[0] = IEngine.CATALOG_TYPE.valueOf(result[0] + "");
		return results.get(0);
	}

	/**
	 * Adds an engine to the security database with its name as its display name.
	 * The engine is not discoverable, and the user, when given, is recorded as its
	 * creator.
	 *
	 * @param engineId      the new engine's id
	 * @param engineName    its name, also used as its display name
	 * @param engineType    its type
	 * @param engineSubType its subtype
	 * @param engineCost    its cost
	 * @param global        whether it is public
	 * @param user          the signed in user who creates it, or null when the
	 *                      platform registers it
	 */
	public static void addEngine(String engineId, String engineName, IEngine.CATALOG_TYPE engineType,
			String engineSubType, String engineCost, boolean global, User user) {
		addEngine(engineId, engineName, engineName, engineType, engineSubType, engineCost, global, user);
	}

	/**
	 * Adds a new engine to the security database. The engine is not discoverable,
	 * and the user, when given, is recorded as its creator.
	 *
	 * <p>
	 * A user needs the creation rules: the publisher rule, the admin only rule for
	 * the engine's type, and for a public engine the admin only rule for making one
	 * public. A user, admins included, never creates an engine with the id of a
	 * project. With no user, the platform registers the engine, which gives no one
	 * access to it.
	 *
	 * @param engineId          the new engine's id
	 * @param engineName        its name
	 * @param engineDisplayName its display name, or blank for its name
	 * @param engineType        its type
	 * @param engineSubType     its subtype
	 * @param engineCost        its cost
	 * @param global            whether it is public
	 * @param user              the signed in user who creates it, or null when the
	 *                          platform registers it
	 * @throws IllegalArgumentException when the user may not create the engine, or
	 *                                  a project has its id
	 */
	public static void addEngine(String engineId, String engineName, String engineDisplayName,
			IEngine.CATALOG_TYPE engineType, String engineSubType, String engineCost, boolean global, User user) {
		if (user != null) {
			requireNoProjectWithId(engineId);
		}
		ResourceWriteAccess.requireEngineCreation(user, engineType, global);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				insertEngine(connection, securityDb.getQueryUtil(), engineId, engineName, engineDisplayName, engineType,
						engineSubType, engineCost, global, user);
				return null;
			});
			// The access check asks whether an engine exists and whether it is public.
			// With a user, addEngineOwner marks the change once they hold the engine:
			// until then the check lets them use it as one being created
			if (user == null) {
				AccessChangeVersion.markChanged();
			}
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to create the engine record in the security database", e);
		}
	}

	/**
	 * Inserts an engine's ENGINE row on the caller's connection, in its
	 * transaction. The engine is not discoverable, it was created now, and the
	 * user, when given, is recorded as its creator. A blank display name gives the
	 * engine's name as its display name.
	 *
	 * @param connection        the security database connection, in the caller's
	 *                          transaction
	 * @param queryUtil         the security database's query util, for its binders
	 * @param engineId          the new engine's id
	 * @param engineName        its name
	 * @param engineDisplayName its display name, or blank for its name
	 * @param engineType        its type
	 * @param engineSubType     its subtype, or null
	 * @param engineCost        its cost, or null
	 * @param global            whether it is public
	 * @param user              the user recorded as its creator, or null for none
	 * @throws Exception when the row cannot be inserted
	 */
	private static void insertEngine(Connection connection, AbstractSqlQueryUtil queryUtil, String engineId,
			String engineName, String engineDisplayName, IEngine.CATALOG_TYPE engineType, String engineSubType,
			String engineCost, boolean global, User user) throws Exception {
		QueryExecutionUtility.executeUpdate(connection, INSERT_ENGINE, ps -> {
			int parameterIndex = 1;
			ps.setString(parameterIndex++, engineId);
			queryUtil.setNullableString(ps, parameterIndex++, engineName);
			ps.setString(parameterIndex++, engineType.toString());
			queryUtil.setNullableString(ps, parameterIndex++, engineSubType);
			queryUtil.setNullableString(ps, parameterIndex++, engineCost);
			ps.setBoolean(parameterIndex++, global);
			ps.setBoolean(parameterIndex++, false);
			// The creator is the user's primary login: its id and its provider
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
			if (engineDisplayName == null || engineDisplayName.trim().isEmpty()) {
				queryUtil.setNullableString(ps, parameterIndex++, engineName);
			} else {
				ps.setString(parameterIndex++, engineDisplayName);
			}
		});
	}

	/**
	 * Saves the type and subtype of an engine that is in the security database, as
	 * its smss gives them now. A database error is logged and not thrown.
	 *
	 * @param engineId      the engine
	 * @param engineType    its type
	 * @param engineSubType its subtype, or null when it has none
	 */
	static void updateEngineTypeAndSubType(String engineId, IEngine.CATALOG_TYPE engineType, String engineSubType) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "UPDATE ENGINE SET ENGINETYPE=?, ENGINESUBTYPE=? WHERE ENGINEID=?";

		try {
			QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, engineType.toString());
				ps.setString(parameterIndex++, engineSubType);
				ps.setString(parameterIndex++, engineId);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update engine type and subtype", e);
		}
	}

	/**
	 * Makes the user who created a new engine its owner, with an OWNER row for each
	 * of their logins. The engine must be new: created by this user, with no one
	 * given access to it yet. In an admin operation, or the platform's own work,
	 * the user is made the owner of any engine.
	 *
	 * @param user     the signed in user who created the engine
	 * @param engineId the engine
	 * @throws IllegalArgumentException when there is no user, the engine already
	 *                                  has access given out, or the user did not
	 *                                  create it
	 */
	public static void addEngineOwner(User user, String engineId) {
		if (user == null) {
			throw new IllegalArgumentException("A signed in user is needed to own engine " + engineId);
		}
		ResourceWriteAccess.requireNewOwner(user, PermissionTargetResource.engine(engineId));
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String query = "INSERT INTO ENGINEPERMISSION (USERID, TYPE, PERMISSION, ENGINEID, DATEADDED) "
				+ "VALUES (?,?,?,?,?)";
		// Each row is its own write: a login that already holds a grant stops the
		// call, and the rows written for the logins before it stay
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			if (getUserEnginePermission(login.getValue0(), login.getValue1(), engineId) != null) {
				throw new IllegalArgumentException("This user already has access to this engine");
			}
			try {
				QueryExecutionUtility.executeUpdate(securityDb, query, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, login.getValue0());
					ps.setString(parameterIndex++, login.getValue1());
					ps.setInt(parameterIndex++, AccessPermissionEnum.OWNER.getId());
					ps.setString(parameterIndex++, engineId);
					ps.setTimestamp(parameterIndex++, Utility.getCurrentSqlTimestampUTC());
				});
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to add engine owner", e);
			}
		}
		// The owner's grant decides what they can use and which usage limit applies,
		// so the cached access and limits are read again
		AccessChangeVersion.markChanged();
	}

	/**
	 * Reads the name of an engine, of any type, by its id.
	 * {@link #getEngineDisplayNameForId} gives the name to show people.
	 *
	 * @param id the engine's id
	 * @return the engine's name, or null when no engine has the id
	 */
	public static String getEngineAliasForId(String id) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// String query = "SELECT ENGINENAME FROM ENGINE WHERE ENGINEID='" + id + "'";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb, query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", id));
		List<String> results = QueryExecutionUtility.flushToListString(securityDb, qs);
		if (results.isEmpty()) {
			return null;
		}
		return results.get(0);
	}

	/**
	 * Reads the names of several engines, of any type, by their ids.
	 *
	 * @param ids the engines' ids
	 * @return each engine's name by its id; an id that no engine has is left out
	 */
	public static Map<Object, Object> getEngineAliasForIds(Collection<String> ids) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", ids));
		return QueryExecutionUtility.flushRsToKeyValueMap(securityDb, qs);
	}

	/**
	 * Get the display name for an engine id. Falls back to canonical name
	 * (ENGINENAME) if display name is null or blank.
	 *
	 * @param id the engine's id
	 * @return the name to show for the engine, or null when no engine has the id
	 */
	public static String getEngineDisplayNameForId(String id) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", id));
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
	 * Set the display name for an engine. Only the engine owner can perform this
	 * action.
	 *
	 * @param user           the signed in user, one of whose logins must hold OWNER
	 *                       on the engine; a team's OWNER grant does not count
	 * @param engineId       the engine
	 * @param newDisplayName the name to show for it, which cannot be blank
	 * @return true once the display name is saved
	 * @throws IllegalAccessException   when none of the user's logins owns the
	 *                                  engine
	 * @throws IllegalArgumentException when the display name is blank or cannot be
	 *                                  saved
	 */
	public static boolean setEngineDisplayName(User user, String engineId, String newDisplayName)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserEngineUtils.userIsOwner(user, engineId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to change the engine display name. Only the owner can perform this action.");
		}
		if (newDisplayName == null || newDisplayName.trim().isEmpty()) {
			throw new IllegalArgumentException("Display name cannot be null or blank.");
		}

		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE ENGINE SET ENGINEDISPLAYNAME=? WHERE ENGINEID=?",
					ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, newDisplayName);
						ps.setString(parameterIndex++, engineId);
					});
		} catch (Exception e) {
			classLogger.error("Failed to update engine display name", e);
			throw new IllegalArgumentException("An error occurred updating the engine display name");
		}

		UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_DISPLAY_NAME_UPDATE,
				getAuditTargetType(engineId), engineId, newDisplayName,
				Map.of("field", "displayName", "displayName", newDisplayName));
		return true;
	}

	/**
	 * Lists the ids of every engine on the server, of any type.
	 *
	 * @return the engines' ids
	 */
	public static List<String> getAllEngineIds() {
		return getAllEngineIds(null);
	}

	/**
	 * Lists the ids of the engines on the server, of every type or only of the
	 * types given.
	 *
	 * @param engineTypes keep only the engines of these types; null or empty for
	 *                    every type
	 * @return the engines' ids
	 */
	public static List<String> getAllEngineIds(List<String> engineTypes) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// String query = "SELECT DISTINCT ENGINEID FROM ENGINE";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb, query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
		}
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Reads the markdown that describes an engine, from its metadata. It is given
	 * to everyone who can view the engine, on a grant of their own, through a team
	 * or because it is public, and to anyone when the engine is discoverable or has
	 * no discoverable flag.
	 *
	 * @param user     the signed in user
	 * @param engineId the engine
	 * @return the markdown, or null when the engine has none or the user cannot
	 *         read it
	 */
	public static String getEngineMarkdown(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", Constants.MARKDOWN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__ENGINEID", "==", engineId));
		// Someone who cannot view the engine reads the markdown only when the engine is
		// discoverable, where no flag counts as discoverable
		if (!userCanViewEngine(user, engineId)) {
			SelectQueryStruct discoverable = new SelectQueryStruct();
			discoverable.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
			discoverable.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__DISCOVERABLE", "==",
					Arrays.asList(true, null), PixelDataType.BOOLEAN));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINEMETA__ENGINEID", "==", discoverable));
		}
		return QueryExecutionUtility.flushToString(securityDb, qs);
	}

	/**
	 * Initialize an engine's markdown metadata without replacing existing content.
	 * The user needs to be able to edit the engine.
	 *
	 * @param user            the signed in user, or null for the platform's own
	 *                        work
	 * @param engineId        engine whose metadata should be initialized
	 * @param defaultMarkdown markdown supplied by the engine implementation
	 * @throws IllegalArgumentException when the user cannot edit the engine
	 */
	public static void setDefaultEngineMarkdown(User user, String engineId, String defaultMarkdown) {
		if (defaultMarkdown == null || defaultMarkdown.trim().isEmpty()) {
			return;
		}
		ResourceWriteAccess.requireEngine(user, engineId, AccessPermissionEnum.EDIT);

		Map<String, Object> metadata = getAggregateEngineMetadata(engineId, List.of(Constants.MARKDOWN), false);
		if (hasMetadataValue(metadata.get(Constants.MARKDOWN))) {
			return;
		}

		Map<String, Object> defaultMetadata = new HashMap<>();
		defaultMetadata.put(Constants.MARKDOWN, defaultMarkdown);
		updateEngineMetadata(user, engineId, defaultMetadata);
	}

	/**
	 * Whether a metadata value holds any text. A collection does when at least one
	 * of its items does.
	 *
	 * @param value the value, or a collection of values; may be null
	 * @return whether there is a value that is not blank
	 */
	private static boolean hasMetadataValue(Object value) {
		if (value == null) {
			return false;
		}
		if (value instanceof Collection) {
			for (Object item : (Collection<?>) value) {
				if (hasMetadataValue(item)) {
					return true;
				}
			}
			return false;
		}
		return !value.toString().trim().isEmpty();
	}

	/**
	 * Get one login's own grant level on an engine: the grant with its id and its
	 * login type that has not ended.
	 *
	 * @param userId   the login's id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 under any type
	 * @param engineId the engine
	 * @return the level's id, or null when the login holds no grant
	 */
	public static Integer getUserEnginePermission(String userId, String userType, String engineId) {
		return SecurityUserEngineUtils.getUserEnginePermission(userId, userType, engineId);
	}

	/**
	 * The level a person asked for on the engine, in their request that waits for a
	 * decision.
	 *
	 * @param userId   the person's id
	 * @param userType the person's login type, or null to match the id alone
	 * @param engineId the engine
	 * @return the level's id, or null when no request of theirs waits
	 */
	public static Integer getUserAccessRequestEnginePermission(String userId, String userType, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__REQUEST_USERID", "==", userId));
		if (!ValueUtils.isBlank(userType)) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__REQUEST_TYPE", "==", userType));
		}
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__ENGINEID", "==", engineId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		return QueryExecutionUtility.flushToInteger(securityDb, qs);
	}

	/**
	 * Approves access requests, as a permission batch: each person gets the level
	 * they asked for, and the engine's own requests are marked approved in the same
	 * transaction, so either the access and the approvals are all saved or none of
	 * them is. The engine's editors can; only its owners give or change Author
	 * access.
	 *
	 * <p>
	 * Once the save has committed, each requester is sent a notification and an
	 * email, which say when the access ends. Each is sent on its own, and a failure
	 * is logged and does not undo the save; nothing is sent when the save fails.
	 * </p>
	 *
	 * @param user     the user approving
	 * @param engineId the engine
	 * @param requests the requests, each with {@code requestid}, {@code userid},
	 *                 {@code type} and {@code permission}
	 * @param endDate  when the access ends, blank for never, or null to keep the
	 *                 end date of the people who have access and give the others
	 *                 access that never ends
	 *
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void approveEngineUserAccessRequests(User user, String engineId, List<Map<String, String>> requests,
			String endDate) throws IllegalAccessException {
		PermissionTargetResource target = PermissionTargetResource.engine(engineId);
		PermissionBatchUtils.saveChanges(user, target, PermissionBatchUtils.approvalChanges(target, requests, endDate),
				PermissionBatchOptions.userMode().approving(target, requests),
				PermissionErrorRules.forApprovals(endDate).illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION,
						"Insufficient privileges to modify this engine's permissions."));

		// notifications and emails go out after the save, and a failure does not
		// undo it
		if (Utility.isNotificationDatabaseEnabled()) {
			String engineType = readEngineTypeForNotifications(engineId);
			if (engineType == null) {
				return;
			}
			for (Map<String, String> request : requests) {
				try {
					// read back from the save, which may have kept the end date they had
					String accessEndsAt = PermissionBatchUtils.readPersonEndDate(target, request.get("userid"),
							request.get("type"));
					NotificationDbUtils.createNotification(user, request.get("userid"), request.get("type"), engineId,
							NotificationConstants.Type.REQUEST_APPROVAL, engineType,
							NotificationConstants.Priority.MEDIUM, null, request.get("permission"), accessEndsAt,
							NotificationConstants.DisplaySurface.BELL);
					EmailUtility.sendAccessRequestApprovalEmailNotification(user, request.get("userid"),
							request.get("type"), engineId, request.get("permission"), accessEndsAt,
							EmailUtility.RESOURCE_TYPE.ENGINE);
				} catch (Exception e) {
					classLogger.warn("Could not tell {} their request for engine {} was approved",
							request.get("userid"), engineId, e);
				}
			}
		}
	}

	/**
	 * Denies access requests to an engine: each of the engine's own requests is
	 * marked denied, by the user, and its requester is read back, in one
	 * transaction. Only the engine's owners can, directly or through a team.
	 *
	 * <p>
	 * Once the denials have committed, each requester is sent a notification, from
	 * the requesters read in that transaction. Each is sent on its own, and a
	 * failure is logged and does not undo the denials; nothing is sent when the
	 * denials fail.
	 * </p>
	 *
	 * @param user       the user denying
	 * @param engineId   the engine
	 * @param requestIds the requests' ids
	 * @throws IllegalAccessException when the user is not an editor of the engine
	 */
	public static void denyEngineUserAccessRequests(User user, String engineId, List<String> requestIds)
			throws IllegalAccessException {
		List<Map<String, Object>> denied = PermissionBatchUtils.denyRequests(user,
				PermissionTargetResource.engine(engineId), requestIds, PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.OWNERS_ONLY,
								"Insufficient privileges to deny user access requests.")
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred while updating user access request"));

		// notifications go out after the save, and a failure does not undo it
		if (Utility.isNotificationDatabaseEnabled()) {
			String engineType = readEngineTypeForNotifications(engineId);
			if (engineType == null) {
				return;
			}
			for (Map<String, Object> request : denied) {
				Integer permission = (Integer) request.get("permission");
				if (permission == null) {
					// the notification names the level asked for, so a request with none
					// gets no notification
					continue;
				}
				try {
					NotificationDbUtils.createNotification(user, (String) request.get("userId"),
							(String) request.get("type"), engineId, NotificationConstants.Type.REQUEST_DENIAL,
							engineType, NotificationConstants.Priority.MEDIUM, null,
							AccessPermissionEnum.getLevelNameByIdOrReadOnly(permission),
							NotificationConstants.DisplaySurface.BELL);
				} catch (Exception e) {
					classLogger.warn("Could not tell the requester that request {} for engine {} was denied",
							request.get("requestId"), engineId, e);
				}
			}
		}
	}

	/**
	 * Reads an engine's type for the notifications sent after a save, in lower
	 * case. The save has committed by then, so a failure to read it is logged, and
	 * no notification is sent, rather than thrown.
	 *
	 * @param engineId the engine
	 * @return the engine's type in lower case, or null when it cannot be read
	 */
	private static String readEngineTypeForNotifications(String engineId) {
		try {
			return String.valueOf(getEngineType(engineId)).toLowerCase();
		} catch (RuntimeException e) {
			classLogger.warn("Could not read the type of engine {} for notifications", engineId, e);
			return null;
		}
	}

	/**
	 * Lists the access requests on an engine that wait for a decision, each with
	 * who made it.
	 *
	 * @param engineId the engine
	 * @return one map per request, with its id, the level asked for, when it was
	 *         made, and the requester's id, login type, name, email and username; a
	 *         request whose requester has no account is left out
	 */
	public static List<Map<String, Object>> getUserAccessRequestsByEngine(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__ID"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__REQUEST_USERID"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__REQUEST_TYPE"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__REQUEST_TIMESTAMP"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__ENGINEID"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__PERMISSION"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__APPROVER_USERID"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__APPROVER_TYPE"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__APPROVER_DECISION"));
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__APPROVER_TIMESTAMP"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__ENGINEID", "==", engineId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		// Joined to SMSS_USER on both the requester's id and login type, so each
		// request is named from its own login
		qs.addRelation("ENGINEACCESSREQUEST__REQUEST_USERID", "SMSS_USER__ID", "inner.join");
		qs.addRelation("ENGINEACCESSREQUEST__REQUEST_TYPE", "SMSS_USER__TYPE", "inner.join");
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * The signed in user's own access request on an engine that waits for a
	 * decision, made with any of their logins. Asking again replaces it, so there
	 * is at most one.
	 *
	 * @param user     the signed in user
	 * @param engineId the engine
	 * @return the request: {@code id}, {@code permission} (the level asked for),
	 *         {@code comment} and {@code requestedAt} (UTC, ISO 8601); null when
	 *         the user has none waiting
	 */
	public static Map<String, Object> getUserWaitingAccessRequest(User user, String engineId) {
		return OwnAccessRequests.waiting(OwnAccessRequests.ENGINE, engineId, user);
	}

	/**
	 * Withdraws the signed in user's own access request on an engine that waits for
	 * a decision. The request is kept, marked withdrawn by the user.
	 *
	 * @param user     the signed in user
	 * @param engineId the engine
	 * @return true when a waiting request was withdrawn, false when the user had
	 *         none
	 */
	public static boolean withdrawUserAccessRequest(User user, String engineId) {
		return OwnAccessRequests.withdraw(OwnAccessRequests.ENGINE, engineId, user);
	}

	/**
	 * Whether the security database has an engine, of any type, with this id.
	 *
	 * @param engineId the engine's id
	 * @return whether the engine exists; false also when the check fails
	 */
	public static boolean engineExists(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineId));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to check whether engine exists", e);
		}
		return exists;
	}

	/**
	 * Whether an engine is public, which lets everyone on this instance read it.
	 *
	 * @param engineId the engine's id
	 * @return whether the engine is public; false also when no engine has the id or
	 *         the check fails
	 */
	public static boolean engineIsGlobal(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// String query = "SELECT ENGINEID FROM ENGINE WHERE GLOBAL=TRUE and ENGINEID='"
		// + databaseId + "'";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb, query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineId));
		boolean global = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			global = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to determine whether engine is global", e);
		}
		return global;
	}

	/**
	 * Whether the user is an owner of the engine, which the UI calls Author. Grants
	 * that have ended do not count.
	 *
	 * @param user       the user
	 * @param databaseId the engine, of any type
	 * @return whether the user is an owner of the engine now, directly or through a
	 *         team; see {@link CurrentPermissionLevel}
	 */
	public static boolean userIsOwner(User user, String databaseId) {
		return CurrentPermissionLevel.isOwner(user, PermissionTargetResource.engine(databaseId));
	}

	/**
	 * Whether the user can edit the engine, as an editor or an owner. Grants that
	 * have ended do not count.
	 *
	 * @param user       the user
	 * @param databaseId the engine, of any type
	 * @return whether the user is an editor or an owner of the engine now, directly
	 *         or through a team; see {@link CurrentPermissionLevel}
	 */
	public static boolean userCanEditEngine(User user, String databaseId) {
		return CurrentPermissionLevel.canEdit(user, PermissionTargetResource.engine(databaseId));
	}

	/**
	 * Whether the user can view an engine: it is public, or one of their logins or
	 * teams holds a grant on it.
	 *
	 * @param user     the user
	 * @param engineId the engine
	 * @return whether the user can view the engine, at any level
	 */
	public static boolean userCanViewEngine(User user, String engineId) {
		return SecurityUserEngineUtils.userCanViewEngine(user, engineId)
				|| SecurityGroupEngineUtils.userGroupCanViewEngine(user, engineId);
	}

	/**
	 * The user's access level on the engine now, for a request that checks several
	 * things against one reading of it. It is the highest level among the grants in
	 * effect, given to the user directly or to a team they are in, as
	 * {@link #userCanEditEngine} reads it, or read-only on a public engine they
	 * have no grant on, as {@link #userCanViewEngine} allows. A grant that has
	 * ended does not count, and is not removed.
	 *
	 * @param user     the user
	 * @param engineId the engine
	 * @return the level, or null when the user has no access to the engine
	 */
	public static AccessPermissionEnum getCurrentUserEngineLevel(User user, String engineId) {
		UserAccess access = getCurrentUserEngineAccess(user, engineId);
		return access == null ? null : access.level();
	}

	/**
	 * The user's access on the engine now, as {@link #getCurrentUserEngineLevel}
	 * reads it, and where it comes from: their own grant, the team whose grant
	 * gives the highest level, or the engine being public.
	 *
	 * @param user     the user
	 * @param engineId the engine
	 * @return the access, or null when the user has no access to the engine
	 */
	public static UserAccess getCurrentUserEngineAccess(User user, String engineId) {
		if (user == null) {
			return null;
		}
		// Whether the engine is public is read only when no grant in effect gives
		// the user a level, or the grants cannot be read
		return CurrentPermissionLevel.toUserAccess(
				CurrentPermissionLevel.levelAndTeamOfOrNullOnError(user, PermissionTargetResource.engine(engineId)),
				() -> engineIsGlobal(engineId));
	}

	/**
	 * The highest level the user's own logins hold on an engine, on grants that
	 * have not ended. A team's grant does not count.
	 *
	 * @param user     the user
	 * @param engineId the engine
	 * @return the level's id, or the id of READ_ONLY when none of the logins holds
	 *         a grant
	 */
	static int getMaxUserEnginePermission(User user, String engineId) {
		return SecurityUserEngineUtils.getMaxUserEnginePermission(user, engineId);
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Query for database users
	 */

	/**
	 * The people to show with the engine: for a global engine, its owners and
	 * editors plus a PUBLIC DATABASE row at Read-Only; otherwise everyone with
	 * access to it.
	 *
	 * @param databaseId the engine, of any type
	 * @return one map per row, each with at least a {@code name} and a {@code
	 *         permission}
	 */
	public static List<Map<String, Object>> getDisplayDatabaseOwnersAndEditors(String databaseId) {
		return SecurityUserEngineUtils.getDisplayEngineOwnersAndEditors(databaseId);
	}

	/**
	 * Lists the people who were given access to an engine, one page at a time, for
	 * a user who can view the engine. Each row has the person's model usage limit
	 * on the engine as {@code usage_limit}, or null for no limit defined.
	 *
	 * @param user        the signed in user
	 * @param engineId    the engine
	 * @param searchParam text to find in the person's id, name, username or email,
	 *                    or null or blank for everyone
	 * @param permission  the level to keep, by name, or null or blank for all; a
	 *                    name that is not a level reads as Read-Only
	 * @param limit       the most rows, or 0 or less for all
	 * @param offset      the rows to skip
	 * @return the people, the highest level first
	 * @throws IllegalAccessException when the user cannot view the engine
	 */
	public static List<Map<String, Object>> getEngineUsers(User user, String engineId, String searchParam,
			String permission, long limit, long offset) throws IllegalAccessException {
		if (!userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user does not have access to view this engine");
		}
		return SecurityUserEngineUtils.getEngineUsers(engineId, searchParam, permission, limit, offset);
	}

	/**
	 * Counts the users who hold a level on the engine, for paging its user list.
	 * The search matches user id, name, username or email, and the permission keeps
	 * only users at that level. The user must be able to view the engine.
	 *
	 * @param user        the signed in user
	 * @param engineId    the engine
	 * @param searchParam text to find in the person's id, name, username or email,
	 *                    or null or blank for everyone
	 * @param permission  the level to count, by name, or null or blank for all; a
	 *                    name that is not a level reads as Read-Only
	 * @return how many users match
	 * @throws IllegalAccessException when the user cannot view the engine
	 */
	public static long getEngineUsersCount(User user, String engineId, String searchParam, String permission)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user does not have access to view this engine");
		}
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
		// Each login counts its own grant
		qs.addRelation("SMSS_USER", "ENGINEPERMISSION", "inner.join");
		qs.addRelation("ENGINEPERMISSION", "PERMISSION", "inner.join");
		return QueryExecutionUtility.flushToLong(securityDb, qs);
	}

	/**
	 * Gives a person access to an engine, as a permission batch. The engine's
	 * editors can; only its owners give Author access, and only its owners give a
	 * usage limit.
	 *
	 * @param user        the user giving access
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param engineId    the engine
	 * @param permission  the level, by name; anything else is Read-Only
	 * @param endDate     when the access ends, or null
	 * @param usageLimit  the person's model usage limit on a model engine, or null
	 *                    for no limit defined
	 * @throws IllegalAccessException when the user cannot give the access, or is
	 *                                not an owner and gives a usage limit
	 */
	public static void addEngineUser(User user, String newUserId, String newUserType, String engineId,
			String permission, String endDate, ModelUsageLimit usageLimit) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.add(PermissionSubject.ofUser(newUserId, newUserType),
						new PermissionGrant(permission, endDate).withUsageLimit(usageLimit))),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"This user already has access to this engine. Please edit the existing permission level.")
						.illegalAccess(PermissionProblem.ErrorCode.GIVES_AUTHOR, CANNOT_GIVE_OWNER)
						.illegalAccess(PermissionProblem.ErrorCode.OWNERS_ONLY, PermissionBatchUtils.OWNERS_SET_LIMITS)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this engine"));
	}

	/**
	 * Gives many people access to an engine together, as a permission batch, and
	 * tells them. Each entry has {@code userid}, {@code permission}, and optionally
	 * {@code type}, {@code endDate} and, on a model, {@code usageLimit}, which only
	 * the engine's owners give; an entry without it gives no limit.
	 *
	 * @param user       the user giving access
	 * @param engineId   the engine
	 * @param permission the people, their levels, end dates and limits
	 * @throws IllegalAccessException when the user cannot give access
	 */
	public static void addEngineUserPermissions(User user, String engineId, List<Map<String, Object>> permission)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				PermissionBatchUtils.engineChanges(PermissionChange.Action.ADD, permission),
				PermissionBatchOptions.userMode().notifying(true, false),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
								"The following users already have access to this engine. Please edit the existing permission level: ")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"As a non-owner, you cannot add owner user access.")
						.illegalArgument(PermissionProblem.ErrorCode.OWNERS_ONLY,
								PermissionBatchUtils.OWNERS_SET_LIMITS)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred adding the user permissions for this engine"));
	}

	/**
	 * Changes a person's level, end date and usage limit on an engine, as a
	 * permission batch, and tells them of a new level. The engine's editors can;
	 * only its owners change an Author's access or give Author access, and only its
	 * owners change a usage limit.
	 *
	 * @param user             the user changing the access
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, for the notification
	 * @param engineId         the engine
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 * @param usageLimit       the person's model usage limit on a model engine, or
	 *                         null for no limit defined
	 * @throws IllegalAccessException when the user cannot change the access, or is
	 *                                not an owner and changes the usage limit
	 */
	public static void editEngineUserPermission(User user, String existingUserId, String existingUserType,
			String engineId, String newPermission, String endDate, ModelUsageLimit usageLimit)
			throws IllegalAccessException {
		saveEngineUserChange(user, existingUserId, existingUserType, engineId,
				new PermissionGrant(newPermission, endDate).withUsageLimit(usageLimit),
				PermissionBatchOptions.userMode().notifying(false, true).keepingLevels().keepingEndDates(), endDate);
	}

	/**
	 * Changes a person's level, end date or both on an engine, as a permission
	 * batch, and tells them of a new level. Their model usage limit stays as it is.
	 * The engine's editors can; only its owners change an Author's access or give
	 * Author access.
	 *
	 * @param user             the user changing the access
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, for the notification
	 * @param engineId         the engine
	 * @param newPermission    the level, by name, or null or blank to keep the one
	 *                         the person has; anything else is Read-Only
	 * @param endDate          when the access ends, blank for never, or null to
	 *                         keep the end date the person has
	 * @throws IllegalAccessException when the user cannot change the access
	 */
	public static void editEngineUserPermission(User user, String existingUserId, String existingUserType,
			String engineId, String newPermission, String endDate) throws IllegalAccessException {
		saveEngineUserChange(user, existingUserId, existingUserType, engineId,
				new PermissionGrant(newPermission, endDate), PermissionBatchOptions.userMode().notifying(false, true)
						.keepingLevels().keepingModelLimits().keepingEndDates(),
				endDate);
	}

	/**
	 * Saves a change to one person's access to an engine, as a permission batch,
	 * with the exceptions and messages the {@code editEngineUserPermission} methods
	 * throw.
	 *
	 * @param user             the user changing the access
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, or null to take the type of
	 *                         the id's sole login
	 * @param engineId         the engine
	 * @param grant            the level, the end date and the usage limit to give
	 * @param options          how the change is checked and saved, such as what a
	 *                         value not given keeps
	 * @param endDate          the end date as the caller gave it, for the message
	 *                         when it cannot be read
	 * @throws IllegalAccessException when the user cannot change people's access,
	 *                                or needs to be an owner to make this change
	 */
	private static void saveEngineUserChange(User user, String existingUserId, String existingUserType, String engineId,
			PermissionGrant grant, PermissionBatchOptions options, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.change(PermissionSubject.ofUser(existingUserId, existingUserType), grant)),
				options,
				new PermissionErrorRules(endDate)
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify engine permission for a user who does not currently have access to the engine")
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR, NOT_HIGH_ENOUGH)
						.illegalAccess(PermissionProblem.ErrorCode.GIVES_AUTHOR, CANNOT_GIVE_OWNER)
						.illegalAccess(PermissionProblem.ErrorCode.OWNERS_ONLY, PermissionBatchUtils.OWNERS_SET_LIMITS)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this engine"));
	}

	/**
	 * Changes many people's access to an engine together, as a permission batch,
	 * and tells them of a new level. Each entry has {@code userid}, and optionally
	 * {@code type}, {@code permission}, {@code endDate} and, on a model,
	 * {@code usageLimit}, which only the engine's owners change. An entry without
	 * one of the last three keeps what the person has, and has to give at least one
	 * of them. A null or blank {@code endDate}, or a null {@code usageLimit},
	 * removes the one the person has.
	 *
	 * @param user       the user changing the access
	 * @param engineId   the engine
	 * @param permission the changes
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void editEngineUserPermissions(User user, String engineId, List<Map<String, Object>> permission)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				PermissionBatchUtils.engineChanges(PermissionChange.Action.CHANGE, permission),
				PermissionBatchOptions.userMode().notifying(false, true).keepingLevels().keepingModelLimits()
						.keepingEndDates(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify user permission for the following users who do not currently have access to the engine: ")
						.illegalArgument(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
								"As a non-owner, you cannot edit access of an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.GIVES_AUTHOR,
								"As a non-owner, you cannot give a user access as an owner.")
						.illegalArgument(PermissionProblem.ErrorCode.OWNERS_ONLY,
								PermissionBatchUtils.OWNERS_SET_LIMITS)
						.illegalArgument(PermissionProblem.ErrorCode.ENDS_LIMITED_ACCESS,
								PermissionBatchUtils.OWNERS_END_LIMITED_ACCESS)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred updating the user permissions for this engine"));
	}

	/**
	 * Deletes an engine's rows from the security database: the engine, the people
	 * and teams who can use it, the engines and projects it depends on, the apps
	 * and engines it was given to, the engines it was given, people's preferences
	 * for it (their favorites and what they hid), metadata, model metadata, access
	 * requests and usage limits. The items that depend on the engine keep their
	 * links to it. The user needs to own the engine; the user who created it can
	 * also delete it before anyone is given access to it, which is how a failed
	 * creation is cleaned up.
	 *
	 * @param user     the signed in user, or null for the platform's own work
	 * @param engineId the engine
	 * @throws IllegalArgumentException when the user may not delete the engine
	 */
	public static void deleteEngine(User user, String engineId) {
		ResourceWriteAccess.requireEngine(user, engineId, AccessPermissionEnum.OWNER);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<String> deletes = new ArrayList<>();
		deletes.add("DELETE FROM ENGINE WHERE ENGINEID=?");
		deletes.add("DELETE FROM ENGINEPERMISSION WHERE ENGINEID=?");
		deletes.add("DELETE FROM GROUPENGINEPERMISSION WHERE ENGINEID=?");
		// The permissions this engine gives; a project with the same id keeps the
		// ones it gives
		deletes.add("DELETE FROM ENGINE2ENGINEPERMISSION WHERE ENGINEID=? AND (ENGINETYPE IS NULL OR ENGINETYPE <> '"
				+ PermissionSubject.PROJECT_TYPE + "')");
		// The permissions this engine was given; an app with the same id keeps
		// the ones it was given
		deletes.add("DELETE FROM ENGINE2ENGINEPERMISSION WHERE GRANTEEENGINEID=? AND GRANTEEENGINETYPE <> '"
				+ PermissionSubject.PROJECT_TYPE + "'");
		deletes.add("DELETE FROM USERENGINEPREFERENCE WHERE ENGINEID=?");
		deletes.add("DELETE FROM ENGINEMETA WHERE ENGINEID=?");
		deletes.add("DELETE FROM MODELMETADATA WHERE ENGINEID=?");
		deletes.add("DELETE FROM ENGINEACCESSREQUEST WHERE ENGINEID=?");

		// Each delete is its own write: one that fails with a checked exception
		// is logged and the rest still run
		for (String deleteQuery : deletes) {
			try {
				QueryExecutionUtility.executeUpdate(securityDb, deleteQuery, ps -> ps.setString(1, engineId));
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Failed to delete engine", e);
			}
		}
		// the model's prices went with its MODELMETADATA row
		ModelUsageCost.clearCache(engineId);
		SecurityCatalogDependencyUtils.deleteAllDependencies(engineId);
		// every model usage limit on the engine: people's, teams', apps', engines',
		// public use and its total, and the limits other models give the engine
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				SecurityModelUsageLimitUtils.deleteEngineLimits(connection, engineId);
				SecurityModelUsageLimitUtils.deleteEngineGranteeLimits(connection, engineId);
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to delete the engine's model usage limits", e);
		} finally {
			// The grants are gone even when the limits are not, so the cached access and
			// limits are read again
			AccessChangeVersion.markChanged();
		}
	}

	/**
	 * Gives an app or another engine a permission on an engine, or changes the
	 * level, the end date or both of the one it has, as a permission batch. An
	 * app's custom reactors, or the other engine's own code, use the permission in
	 * place of the signed in user's own, so an app can write to a database for
	 * people who have no access to it themselves, and a vector database can embed
	 * with the model it is given. Only the engine's owners can, and where only
	 * admins give access to the engine, only in admin mode
	 * ({@link SecurityAdminUtils#setEngineDelegatedPermission}).
	 *
	 * @param user              the user giving the access
	 * @param granteeEngineId   the app or engine given the access
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the engine
	 * @param permission        the level, READ_ONLY or EDIT; null or blank keeps
	 *                          the one it has
	 * @param endDate           when the access ends, an ISO date and time with a
	 *                          zone; blank for never, and null keeps the end date
	 *                          it has, or gives new access that never ends
	 * @throws IllegalAccessException when the user is not an owner of the engine
	 */
	public static void setEngineDelegatedPermission(User user, String granteeEngineId, String granteeEngineType,
			String engineId, String permission, String endDate) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(delegatedPermissionChange(granteeEngineId, granteeEngineType, engineId,
						new PermissionGrant(permission, endDate))),
				PermissionBatchOptions.bulkAccessManagement(false), granteeErrorRules(endDate));
	}

	/**
	 * Gives an app or another engine a permission on a model with its App Limit or
	 * Engine Limit, or changes both, as a permission batch. The limit counts the
	 * calls the app's custom reactors or the engine's own code make to the model
	 * for people with no grant of their own and no team's grant on it: its shared
	 * rules for the app or engine as a whole, and its other rules for each person.
	 * Only the model's owners can.
	 *
	 * @param user              the user giving the access
	 * @param granteeEngineId   the app or engine given the access
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the model
	 * @param permission        the level, READ_ONLY or EDIT; null or blank keeps
	 *                          the one it has
	 * @param endDate           when the access ends, an ISO date and time with a
	 *                          zone; blank for never, and null keeps the end date
	 *                          it has, or gives new access that never ends
	 * @param usageLimit        the App Limit or Engine Limit, or null for no limit
	 *                          defined
	 * @throws IllegalAccessException when the user is not an owner of the model
	 */
	public static void setEngineDelegatedPermission(User user, String granteeEngineId, String granteeEngineType,
			String engineId, String permission, String endDate, ModelUsageLimit usageLimit)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(delegatedPermissionChange(granteeEngineId, granteeEngineType, engineId,
						new PermissionGrant(permission, endDate).withUsageLimit(usageLimit))),
				PermissionBatchOptions.bulkAccessManagement(false), granteeErrorRules(endDate));
	}

	/**
	 * The messages the single methods for an app's or engine's permission throw.
	 *
	 * @param endDate the end date given, named when it cannot be read
	 * @return the rules
	 */
	static PermissionErrorRules granteeErrorRules(String endDate) {
		return new PermissionErrorRules(endDate)
				.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, GRANTEES_NEED_OWNER)
				.illegalArgument(PermissionProblem.ErrorCode.SUBJECT_MISSING, GRANTEE_DOES_NOT_EXIST)
				.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED, GRANTEE_WRITE_FAILED);
	}

	/**
	 * The messages the single methods throw when an app's or engine's permission is
	 * taken away.
	 *
	 * @return the rules
	 */
	static PermissionErrorRules granteeRemovalErrorRules() {
		return new PermissionErrorRules().illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, GRANTEES_NEED_OWNER)
				.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS, GRANTEE_HAS_NO_ACCESS)
				.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED, GRANTEE_WRITE_FAILED);
	}

	/**
	 * Builds the change that leaves an app or another engine with a grant on an
	 * engine: an add when the engine gives it none now, otherwise a change
	 * ({@link #granteeChange}).
	 *
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the engine
	 * @param grant             the level, READ_ONLY or EDIT, the end date and, on a
	 *                          model, the App Limit or Engine Limit when the grant
	 *                          gives one
	 * @return the change
	 */
	static PermissionChange delegatedPermissionChange(String granteeEngineId, String granteeEngineType, String engineId,
			PermissionGrant grant) {
		return granteeChange(granteeEngineId, granteeEngineType, engineId, false, grant);
	}

	/**
	 * Builds the change that leaves an app or an engine with a grant on an engine
	 * or a project. It is a change when the grantee has access now, and an add when
	 * it has none. A grant that has ended stays in its table until
	 * {@link ExpiredAccessRemoval} removes it: it is changed only by a grant that
	 * says when it ends, a blank end date included, and any other gives the access
	 * again.
	 *
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param targetId          the engine or project
	 * @param targetIsProject   whether the target is a project
	 * @param grant             the level, the end date and the usage limit to give
	 * @return the change
	 */
	static PermissionChange granteeChange(String granteeEngineId, String granteeEngineType, String targetId,
			boolean targetIsProject, PermissionGrant grant) {
		PermissionSubject grantee = PermissionSubject.ofGrantee(granteeEngineId, granteeEngineType);
		// The stored row is looked up with the type read as the batch reads it,
		// trimmed and in upper case, and with the id trimmed
		String catalogType = PermissionBatchUtils.catalogTypeOf(granteeEngineType);
		StoredAccess stored = granteeEngineId == null || catalogType == null ? null
				: SecurityEngine2EngineUtils.getStoredAccess(new EngineGrantee(granteeEngineId.trim(), catalogType),
						targetId, targetIsProject);
		boolean isChange = stored != null && stored.levelId() != null
				&& (stored.hasAccessNow() || grant.getEndDate() != null);
		return isChange ? PermissionChange.change(grantee, grant) : PermissionChange.add(grantee, grant);
	}

	/**
	 * Takes away the permission an engine gives an app or another engine, as a
	 * permission batch. Only the engine's owners can.
	 *
	 * @param user              the user taking the access away
	 * @param granteeEngineId   the app or engine
	 * @param granteeEngineType its catalog type, {@code PROJECT} for an app
	 * @param engineId          the engine
	 * @throws IllegalAccessException when the user is not an owner of the engine
	 */
	public static void removeEngineDelegatedPermission(User user, String granteeEngineId, String granteeEngineType,
			String engineId) throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.remove(PermissionSubject.ofGrantee(granteeEngineId, granteeEngineType))),
				PermissionBatchOptions.bulkAccessManagement(false), granteeRemovalErrorRules());
	}

	/**
	 * Reads the apps and engines an engine gives a permission to, for the engine's
	 * editors and owners: each with its subject, the grantee's id, catalog type and
	 * name (its display name when it has one), and its access, the level, the end
	 * date and on a model the App Limit or Engine Limit.
	 *
	 * @param user     the user asking
	 * @param engineId the engine
	 * @return one entry for each app and engine, ordered by catalog type and id
	 * @throws IllegalAccessException when the user cannot edit the engine
	 */
	public static List<Map<String, Object>> getEngineDelegatedPermissions(User user, String engineId)
			throws IllegalAccessException {
		if (engineId == null || engineId.isBlank()) {
			throw new IllegalArgumentException("The engine id must not be null or blank");
		}
		if (!PermissionBatchUtils.canViewGrantees(user, engineId.trim(), false)) {
			throw new IllegalAccessException(
					"Only this engine's editors and owners can see which apps and engines can use it");
		}
		return PermissionBatchUtils.readEngineGrantees(engineId.trim());
	}

	/**
	 * Takes a person's access to an engine away, as a permission batch. The
	 * engine's editors can, and anyone can leave; only its owners take away an
	 * Author's access.
	 *
	 * @param user             the user taking the access away
	 * @param existingUserId   the person
	 * @param existingUserType the person's login type, such as {@code NATIVE}; null
	 *                         takes the type of the id's sole login
	 * @param engineId         the engine
	 * @throws IllegalAccessException when the user cannot take the access away
	 */
	public static void removeEngineUser(User user, String existingUserId, String existingUserType, String engineId)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				List.of(PermissionChange.remove(PermissionSubject.ofUser(existingUserId, existingUserType))),
				PermissionBatchOptions.userMode().allowingSelfRemoval(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgument(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify engine permission for a user who does not currently have access to the engine")
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR, NOT_HIGH_ENOUGH)
						.illegalAccess(PermissionProblem.ErrorCode.ENDS_LIMITED_ACCESS,
								PermissionBatchUtils.OWNERS_END_LIMITED_ACCESS)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the user permissions for this engine"));
	}

	/**
	 * Takes many people's access to an engine away together, as a permission batch.
	 *
	 * @param user           the user taking the access away
	 * @param existingLogins the people, each by user id and login type; a null type
	 *                       takes the type of the id's sole login
	 * @param engineId       the engine
	 * @throws IllegalAccessException when the user cannot change people's access
	 */
	public static void removeEngineUsers(User user, List<Pair<String, String>> existingLogins, String engineId)
			throws IllegalAccessException {
		PermissionBatchUtils.saveChanges(user, PermissionTargetResource.engine(engineId),
				PermissionChange.forPeople(PermissionChange.Action.REMOVE, existingLogins, null),
				PermissionBatchOptions.userMode(),
				new PermissionErrorRules()
						.illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
						.illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS,
								"Attempting to modify engine permission for the following users who do not currently have access to the engine: ")
						.illegalAccess(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
								"As a non-owner, you cannot remove access of an owner.")
						.illegalAccess(PermissionProblem.ErrorCode.ENDS_LIMITED_ACCESS,
								PermissionBatchUtils.OWNERS_END_LIMITED_ACCESS)
						.illegalArgument(PermissionProblem.ErrorCode.WRITE_FAILED,
								"An error occurred removing the users from this engine"));
	}

	/**
	 * Set if the engine is public to all users on this instance
	 *
	 * @param user     the signed in user, one of whose logins must hold OWNER on
	 *                 the engine; a team's OWNER grant does not count
	 * @param engineId the engine
	 * @param global   true to make it public, false to limit it to those given
	 *                 access
	 * @return true once the setting is saved, or when the engine already had it
	 * @throws IllegalAccessException when none of the user's logins owns the engine
	 * @throws IllegalStateException  when the engine does not exist or the setting
	 *                                cannot be saved
	 */
	public static boolean setEngineGlobal(User user, String engineId, boolean global) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserEngineUtils.userIsOwner(user, engineId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to set this engine as global. Only the owner can perform this action.");
		}

		String updateQ = "UPDATE ENGINE SET GLOBAL=? WHERE ENGINEID=? AND (GLOBAL IS NULL OR GLOBAL<>?)";
		try {
			int updated = QueryExecutionUtility.executeUpdate(securityDb, updateQ, ps -> {
				ps.setBoolean(1, global);
				ps.setString(2, engineId);
				ps.setBoolean(3, global);
			});
			// The update skips a row that already has the value, so no row updated
			// means the value was already set or the engine is missing; the select
			// tells the two apart
			if (updated == 0
					&& QueryExecutionUtility.queryOne(securityDb, "SELECT ENGINEID FROM ENGINE WHERE ENGINEID=?",
							ps -> ps.setString(1, engineId), rs -> rs.getString(1)) != null) {
				return true;
			}
			if (updated != 1) {
				throw new IllegalArgumentException("Engine not found");
			}
			// Anyone can read a public engine, and the public use limit applies only on
			// a public model
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update engine global visibility setting", e);
			UserAuditTrailUtils.recordFailure(user, AuditEventType.ENGINE_GLOBAL_UPDATE, AuditTargetType.ENGINE,
					engineId, new IllegalStateException("Unable to update engine global visibility"), null);
			throw new IllegalStateException("Unable to update engine global visibility", e);
		}
		UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_GLOBAL_UPDATE,
				getAuditTargetType(engineId), engineId, getEngineDisplayNameForId(engineId),
				Map.of("field", "global", "global", global));
		return true;
	}

	/**
	 * Set if the engine is discoverable to all users on this instance
	 *
	 * @param user         the signed in user, one of whose logins must hold OWNER
	 *                     on the engine; a team's OWNER grant does not count
	 * @param engineId     the engine
	 * @param discoverable true to let people see the engine and ask for access,
	 *                     false to stop that
	 * @return true once the setting is saved, or when the engine already had it
	 * @throws IllegalAccessException when none of the user's logins owns the engine
	 * @throws IllegalStateException  when the engine does not exist or the setting
	 *                                cannot be saved
	 */
	public static boolean setEngineDiscoverable(User user, String engineId, boolean discoverable)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserEngineUtils.userIsOwner(user, engineId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to set this engine as discoverable. Only the owner or an admin can perform this action.");
		}

		String updateQ = "UPDATE ENGINE SET DISCOVERABLE=? WHERE ENGINEID=? AND (DISCOVERABLE IS NULL OR DISCOVERABLE<>?)";
		try {
			int updated = QueryExecutionUtility.executeUpdate(securityDb, updateQ, ps -> {
				ps.setBoolean(1, discoverable);
				ps.setString(2, engineId);
				ps.setBoolean(3, discoverable);
			});
			if (updated == 0
					&& QueryExecutionUtility.queryOne(securityDb, "SELECT ENGINEID FROM ENGINE WHERE ENGINEID=?",
							ps -> ps.setString(1, engineId), rs -> rs.getString(1)) != null) {
				return true;
			}
			if (updated != 1) {
				throw new IllegalArgumentException("Engine not found");
			}
			// The platform reads a discoverable engine for anyone, so the cached access
			// is read again
			AccessChangeVersion.markChanged();
		} catch (Exception e) {
			classLogger.error("Failed to update engine discoverability setting", e);
			UserAuditTrailUtils.recordFailure(user, AuditEventType.ENGINE_DISCOVERABLE_UPDATE, AuditTargetType.ENGINE,
					engineId, new IllegalStateException("Unable to update engine discoverability"), null);
			throw new IllegalStateException("Unable to update engine discoverability", e);
		}
		UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_DISCOVERABLE_UPDATE,
				getAuditTargetType(engineId), engineId, getEngineDisplayNameForId(engineId),
				Map.of("field", "discoverable", "discoverable", discoverable));
		return true;
	}

	/**
	 * Show or hide an engine in the user's lists, for each of their logins. The
	 * visibility is saved in USERENGINEPREFERENCE, apart from the user's
	 * permissions, and changes only this engine.
	 *
	 * @param user       the user
	 * @param engineId   the engine
	 * @param visibility true to show the engine, false to hide it
	 * @throws IllegalAccessException when the user cannot view the engine
	 * @throws Exception              when the visibility cannot be saved
	 */
	public static void setEngineVisibility(User user, String engineId, boolean visibility) throws Exception {
		if (!userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user doesn't have the permission to show or hide this engine");
		}
		setUserPreference(user, "USERENGINEPREFERENCE", List.of(Pair.with("ENGINEID", engineId)), "VISIBILITY",
				visibility);
		UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_VISIBILITY_UPDATE,
				getAuditTargetType(engineId), engineId, getEngineDisplayNameForId(engineId),
				Map.of("field", "visibility", "visibility", visibility));
	}

	/**
	 * Favorite or unfavorite an engine for each of the user's logins. The favorite
	 * is saved in USERENGINEPREFERENCE, apart from the user's permissions, so a
	 * user can favorite a public engine they have no direct access to.
	 *
	 * @param user       the user
	 * @param engineId   the engine
	 * @param isFavorite true to favorite the engine, false to unfavorite it
	 * @throws IllegalAccessException when the engine is not public and the user
	 *                                cannot view it
	 * @throws Exception              when the favorite cannot be saved
	 */
	public static void setEngineFavorite(User user, String engineId, boolean isFavorite) throws Exception {
		if (!engineIsGlobal(engineId) && !userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user doesn't have the permission to favorite this engine");
		}
		setUserPreference(user, "USERENGINEPREFERENCE", List.of(Pair.with("ENGINEID", engineId)), "FAVORITE",
				isFavorite);
	}

	/**
	 * Renames an engine in the security database. Its display name stays as it is.
	 *
	 * @param user          the signed in user, one of whose logins must hold OWNER
	 *                      on the engine; a team's OWNER grant does not count
	 * @param engineId      the engine
	 * @param newEngineName its name from now on
	 * @return true once the name is saved
	 * @throws IllegalAccessException   when none of the user's logins owns the
	 *                                  engine
	 * @throws IllegalArgumentException when the name cannot be saved
	 */
	public static boolean setEngineName(User user, String engineId, String newEngineName)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!SecurityUserEngineUtils.userIsOwner(user, engineId)) {
			throw new IllegalAccessException(
					"The user doesn't have the permission to change the engine name. Only the owner can perform this action.");
		}

		try {
			QueryExecutionUtility.executeUpdate(securityDb, "UPDATE ENGINE SET ENGINENAME=? WHERE ENGINEID=?", ps -> {
				int parameterIndex = 1;
				// SET
				ps.setString(parameterIndex++, newEngineName);
				// WHERE
				ps.setString(parameterIndex++, engineId);
			});
		} catch (Exception e) {
			classLogger.error("Failed to update engine name", e);
			throw new IllegalArgumentException("An error occurred updating the engine name");
		}
		UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_RENAME, getAuditTargetType(engineId),
				engineId, newEngineName, Map.of("field", "name", "name", newEngineName));
		return true;
	}

	//////////////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////////////

	/*
	 * Database Metadata
	 */

	/**
	 * Lists every metadata key defined for engines.
	 *
	 * @return the metadata keys
	 */
	public static List<String> getAllMetakeys() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEMETAKEYS__METAKEY"));
		List<String> metakeys = QueryExecutionUtility.flushToListString(securityDb, qs);
		return metakeys;
	}

	/**
	 * Replaces the engine's values for the given metadata keys: the existing values
	 * of each key are deleted and the new ones inserted, in one transaction. The
	 * user needs to be able to edit the engine.
	 *
	 * @param user     the signed in user, or null for the platform's own work
	 * @param engineId the engine
	 * @param metadata the values by metadata key
	 * @throws IllegalArgumentException when the user cannot edit the engine
	 */
	public static void updateEngineMetadata(User user, String engineId, Map<String, Object> metadata) {
		ResourceWriteAccess.requireEngine(user, engineId, AccessPermissionEnum.EDIT);
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first do a delete
				String deleteQ = "DELETE FROM ENGINEMETA WHERE METAKEY=? AND ENGINEID=?";

				QueryExecutionUtility.executeBatch(connection, deleteQ, metadata.keySet(), (deletePs, field) -> {
					int parameterIndex = 1;
					deletePs.setString(parameterIndex++, field);
					deletePs.setString(parameterIndex++, engineId);
				});

				// now we do the new insert with the order of the tags
				String query = securityDb.getQueryUtil().createInsertPreparedStatementString("ENGINEMETA",
						new String[] { "ENGINEID", "METAKEY", "METAVALUE", "METAORDER" });

				QueryExecutionUtility.executeBatch(connection, query, ps -> {
					for (String field : metadata.keySet()) {
						Object val = metadata.get(field);
						// A list or other collection gives one row per value, numbered
						// in METAORDER in the order it holds them; any other value is
						// one row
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

							ps.setString(parameterIndex++, engineId);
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
			classLogger.error("Failed to update engine metadata", e);
		}
	}

	/**
	 * Opens a query for the metadata values of engines, with one row per value. The
	 * caller closes it.
	 *
	 * @param engineIds      the engines to read; null or empty for every engine
	 * @param metaKeys       the metadata keys to read; null or empty for every key
	 * @param ignoreMarkdown whether to leave out the markdown, which can be large
	 * @return the open rows of engine id, metadata key, value and order, sorted by
	 *         order
	 * @throws Exception when the query fails
	 */
	public static IRawSelectWrapper getEngineMetadataWrapper(Collection<String> engineIds, List<String> metaKeys,
			boolean ignoreMarkdown) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__ENGINEID"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAORDER"));
		// filters
		if (engineIds != null && !engineIds.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__ENGINEID", "==", engineIds));
		}
		if (metaKeys != null && !metaKeys.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", metaKeys));
		}
		// exclude markdown metadata due to potential large data size
		if (ignoreMarkdown) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "!=", Constants.MARKDOWN));
		}
		// order
		qs.addOrderBy("ENGINEMETA__METAORDER");
		IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs);
		return wrapper;
	}

	/**
	 * Reads one engine's metadata as a map by metadata key. A key with several
	 * values holds them as a list, in their saved order.
	 *
	 * @param engineId       the engine
	 * @param metaKeys       the metadata keys to read; null or empty for every key
	 * @param ignoreMarkdown whether to leave out the markdown, which can be large
	 * @return each key's value, as text or a list of texts; empty when the engine
	 *         has none, and only what was read when the query fails
	 */
	public static Map<String, Object> getAggregateEngineMetadata(String engineId, List<String> metaKeys,
			boolean ignoreMarkdown) {
		Map<String, Object> retMap = new HashMap<String, Object>();

		List<String> engineIds = new ArrayList<>();
		engineIds.add(engineId);

		try (IRawSelectWrapper wrapper = getEngineMetadataWrapper(engineIds, metaKeys, ignoreMarkdown)) {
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
			classLogger.error("Failed to aggregate engine metadata values", e);
		}

		return retMap;
	}

	/**
	 * Checks whether a login holds a grant on an engine: one with its id and its
	 * login type.
	 *
	 * @param engineId the engine
	 * @param userId   the login's id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 under any type
	 * @return whether the login holds a grant
	 * @throws Exception when the query fails
	 */
	public static boolean checkUserHasAccessToDatabase(String engineId, String userId, String userType)
			throws Exception {
		return SecurityUserEngineUtils.checkUserHasAccessToEngine(engineId, userId, userType);
	}

	/////////////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////////////

	/**
	 * Lists the people who were not given access to an engine themselves, so they
	 * can be picked to add, one page at a time. A person whose access has ended is
	 * listed.
	 *
	 * @param user       the signed in user, who must be able to view the engine
	 * @param engineId   the engine
	 * @param searchTerm text to find in the person's id, name, username or email,
	 *                   or null or blank for everyone
	 * @param limit      the most rows, or 0 or less for all
	 * @param offset     the rows to skip
	 * @return the people, sorted by name, each with {@code id}, {@code type},
	 *         {@code username}, {@code name} and {@code email}
	 * @throws IllegalAccessException when the user cannot view the engine
	 */
	public static List<Map<String, Object>> getEngineUsersNoCredentials(User user, String engineId, String searchTerm,
			long limit, long offset) throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (!userCanViewEngine(user, engineId)) {
			throw new IllegalAccessException("The user does not have access to view this engine");
		}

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
	 * Lists the ids of the engines that are public or that one of the user's logins
	 * holds a grant on. An engine the user reaches only through a team is not
	 * listed.
	 *
	 * @param user the user
	 * @return the engines' ids
	 */
	public static Set<String> getEngineUserHasExplicitAccess(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		// Public engines are listed along with those one of the user's ids holds
		// a grant on
		OrQueryFilter orFilter = new OrQueryFilter();
		orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		orFilter.addFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		qs.addExplicitFilter(orFilter);
		qs.addRelation("ENGINE", "ENGINEPERMISSION", "left.outer.join");
		return QueryExecutionUtility.flushToSetString(securityDb, qs, false);
	}

	/**
	 * Whether one of the user's logins holds a grant on the engine that has not
	 * ended. The engine being public, or a team's grant on it, does not count.
	 *
	 * @param user     the user
	 * @param engineId the engine
	 * @return whether the user was given access to the engine directly
	 */
	public static boolean userHasExplicitAccess(User user, String engineId) {
		return SecurityUserEngineUtils.getUserEnginePermission(user, engineId) != null;
	}

	/**
	 * Whether an engine is discoverable, which lets people who have no access see
	 * it and ask for access.
	 *
	 * @param engineId the engine's id
	 * @return whether the engine is discoverable; false also when no engine has the
	 *         id or the check fails
	 */
	public static boolean engineIsDiscoverable(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINE__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineId));
		boolean discoverable = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			// if there is a row, you can request
			discoverable = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Failed to determine whether engine is discoverable", e);
		}
		return discoverable;
	}

	/**
	 * Saves a person's request for access to an engine, to wait for a decision. A
	 * request of theirs on the engine that was already waiting is marked {@code
	 * OLD} in the same transaction, so one waits at a time.
	 *
	 * @param userId               the id of the person who asks for access
	 * @param userType             their login type, such as {@code NATIVE}
	 * @param engineId             the engine
	 * @param requestReasonComment why they ask, or null
	 * @param permission           the id of the level they ask for
	 * @param user                 the signed in user who submits the request,
	 *                             recorded by their primary login
	 * @throws IllegalArgumentException when the user has no primary login, or the
	 *                                  request cannot be saved
	 */
	public static void setUserAccessRequest(String userId, String userType, String engineId,
			String requestReasonComment, int permission, User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// Both statements share one transaction, so the waiting request is marked
		// OLD only when the new one is saved
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				// first mark previously undecided requests as old
				String updateQ = "UPDATE ENGINEACCESSREQUEST SET APPROVER_DECISION = 'OLD' WHERE REQUEST_USERID=? AND REQUEST_TYPE=? AND ENGINEID=? AND APPROVER_DECISION='NEW_REQUEST'";
				AbstractSqlQueryUtil securityQueryUtil = securityDb.getQueryUtil();
				try {
					int index = 1;
					try (PreparedStatement updatePs = connection.prepareStatement(updateQ)) {
						updatePs.setString(index++, userId);
						updatePs.setString(index++, userType);
						updatePs.setString(index++, engineId);
						updatePs.execute();

					}
				} catch (Exception e) {
					classLogger.error("Failed to mark the earlier access requests of user {} for engine {} as old",
							Utility.cleanLogString(userId), Utility.cleanLogString(engineId), e);
					throw new IllegalArgumentException(
							"An error occurred while marking old user access request with detailed message = "
									+ e.getMessage());
				}

				// grab user info who is submitting request
				Pair<String, String> requesterDetails = User.getPrimaryUserIdAndTypePair(user);

				// now we do the new insert
				String insertQ = "INSERT INTO ENGINEACCESSREQUEST "
						+ "(ID, REQUEST_USERID, REQUEST_TYPE, REQUEST_TIMESTAMP, REQUEST_REASON, ENGINEID, PERMISSION, SUBMITTED_BY_USERID, SUBMITTED_BY_TYPE, APPROVER_DECISION) "
						+ "VALUES (?,?,?,?,?,?,?,?,?, 'NEW_REQUEST')";
				try {
					java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

					int index = 1;
					try (PreparedStatement insertPs = connection.prepareStatement(insertQ)) {
						insertPs.setString(index++, UUID.randomUUID().toString());
						insertPs.setString(index++, userId);
						insertPs.setString(index++, userType);
						insertPs.setTimestamp(index++, timestamp);
						securityQueryUtil.setNullableLargeText(insertPs, index++, requestReasonComment);
						insertPs.setString(index++, engineId);
						insertPs.setInt(index++, permission);
						insertPs.setString(index++, requesterDetails.getValue0());
						insertPs.setString(index++, requesterDetails.getValue1());
						insertPs.execute();

					}
				} catch (Exception e) {
					classLogger.error("Failed to add the access request of user {} for engine {}",
							Utility.cleanLogString(userId), Utility.cleanLogString(engineId), e);
					throw new IllegalArgumentException(
							"An error occurred while adding user access request detailed message = " + e.getMessage());
				}
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to save the access request of user {} for engine {}",
					Utility.cleanLogString(userId), Utility.cleanLogString(engineId), e);
			throw new IllegalArgumentException(
					"An error occurred while saving the user access request with detailed message = " + e.getMessage());
		}
	}

	/**
	 * The level the user asked for in their access request on the engine that waits
	 * for a decision, from their primary login's newest one, or -1 when none waits.
	 *
	 * @param user     the signed in user
	 * @param engineId the engine
	 * @return the id of the level asked for, or -1 when no request waits or the
	 *         requests cannot be read
	 */
	public static int getUserPendingAccessRequest(User user, String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// grab user info who is submitting request
		Pair<String, String> requesterDetails = User.getPrimaryUserIdAndTypePair(user);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__PERMISSION"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__REQUEST_USERID", "==",
				requesterDetails.getValue0()));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__REQUEST_TYPE", "==",
				requesterDetails.getValue1()));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__ENGINEID", "==", engineId));
		// a request waits only while it is NEW_REQUEST: it is approved, denied,
		// withdrawn by the person who made it, or marked old by a newer one
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));
		qs.addOrderBy("ENGINEACCESSREQUEST__REQUEST_TIMESTAMP", "desc");
		int pendingPermission = -1;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (it.hasNext()) {
				pendingPermission = ((Number) it.next().getValues()[0]).intValue();
			}
		} catch (Exception e) {
			classLogger.error("Failed to retrieve pending user access requests", e);
		}

		return pendingPermission;
	}

	/**
	 * Lists the discoverable engines the user has no access to, which are the ones
	 * they can ask for access to.
	 *
	 * @param allUserEngines the ids of the engines the user has access to, which
	 *                       are left out
	 * @return one map per engine, with its id, name and display name
	 */
	public static List<Map<String, Object>> getUserRequestableEngines(Collection<String> allUserEngines) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "!=", allUserEngines));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINE__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Reads the names and display names of several engines, of any type, by their
	 * ids.
	 *
	 * @param engineFilter the engines' ids
	 * @return one map per engine, with its id, name and display name; an id that no
	 *         engine has is left out
	 */
	public static List<Map<String, Object>> getEngineInfo(Collection<String> engineFilter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineFilter));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the email addresses of an engine's owners, for the emails sent to them.
	 * An owner is a person with an OWNER grant of their own; a team's grant does
	 * not count. An owner with no email is left out.
	 *
	 * @param engineId the engine
	 * @return the owners' email addresses, in the order of their user ids
	 */
	public static List<String> getEngineOwners(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL", "email"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("PERMISSION__ID", "==", AccessPermissionEnum.OWNER.getId()));
		qs.addRelation("SMSS_USER", "ENGINEPERMISSION", "inner.join");
		qs.addRelation("ENGINEPERMISSION", "PERMISSION", "inner.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("SMSS_USER__ID"));
		return readUserEmails(securityDb, qs);
	}

	/**
	 * Lists the ids of the public engines, of every type.
	 *
	 * @return the engines' ids
	 */
	public static Set<String> getGlobalEngineIds() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		return QueryExecutionUtility.flushToSetString(securityDb, qs, false);
	}

	/**
	 * Lists the engines the user can see, sorted by name, with no filter on the
	 * effective permission or the creator. Each argument works as in
	 * {@link #getUserEngineList(User, List, List, boolean, Map, List, String, String, String, Map, Collection, Collection)}.
	 *
	 * @param user                 the user; their ids come from every login in the
	 *                             session
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineIdFilters      keep only these engine ids; null or empty for
	 *                             every engine
	 * @param favoritesOnly        keep only the user's favorites
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param permissionFilters    keep only the engines on which the user's own
	 *                             grant is one of these level ids, ignoring team
	 *                             grants; null or empty for no filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or empty for no
	 *                             limit
	 * @param offset               how many engines to skip; null or empty for none
	 * @return one map per engine, with its details, the user's and their teams'
	 *         grants, and the effective {@code permission}
	 */
	public static List<Map<String, Object>> getUserEngineList(User user, List<String> engineTypes,
			List<String> engineIdFilters, boolean favoritesOnly, Map<String, Object> engineMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset) {
		return getUserEngineList(user, engineTypes, engineIdFilters, favoritesOnly, engineMetadataFilter,
				permissionFilters, searchTerm, limit, offset, null);
	}

	/**
	 * Lists the engines the user can see, in the order asked for, with no filter on
	 * the effective permission or the creator. Each argument works as in
	 * {@link #getUserEngineList(User, List, List, boolean, Map, List, String, String, String, Map, Collection, Collection)}.
	 *
	 * @param user                 the user; their ids come from every login in the
	 *                             session
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineIdFilters      keep only these engine ids; null or empty for
	 *                             every engine
	 * @param favoritesOnly        keep only the user's favorites
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param permissionFilters    keep only the engines on which the user's own
	 *                             grant is one of these level ids, ignoring team
	 *                             grants; null or empty for no filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or empty for no
	 *                             limit
	 * @param offset               how many engines to skip; null or empty for none
	 * @param sortFields           sort keys and directions: ENGINENAME or
	 *                             DATECREATED mapped to ASC or DESC; null or empty
	 *                             to sort by name
	 * @return one map per engine, with its details, the user's and their teams'
	 *         grants, and the effective {@code permission}
	 */
	public static List<Map<String, Object>> getUserEngineList(User user, List<String> engineTypes,
			List<String> engineIdFilters, boolean favoritesOnly, Map<String, Object> engineMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset,
			Map<String, String> sortFields) {
		return getUserEngineList(user, engineTypes, engineIdFilters, favoritesOnly, engineMetadataFilter,
				permissionFilters, searchTerm, limit, offset, sortFields, null, null);
	}

	/**
	 * Get the engines the user can see: the global ones, and those the user or one
	 * of their groups holds a grant on, leaving out any the user has hidden.
	 *
	 * @param user                 the user; their ids come from every login in the
	 *                             session
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineIdFilters      keep only these engine ids; null or empty for
	 *                             every engine
	 * @param favoritesOnly        keep only the user's favorites
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param permissionFilters    keep only the engines on which the user's own
	 *                             grant is one of these
	 *                             {@link prerna.auth.AccessPermissionEnum} ids,
	 *                             ignoring group grants; null or empty for no
	 *                             filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or empty for no
	 *                             limit
	 * @param offset               how many engines to skip; null or empty for none
	 * @param sortFields           sort keys and directions: ENGINENAME or
	 *                             DATECREATED mapped to ASC or DESC; null or empty
	 *                             to sort by name
	 * @param effectivePermissions keep only the engines whose effective permission
	 *                             is one of these
	 *                             {@link prerna.auth.AccessPermissionEnum} ids: the
	 *                             better of the user's own grant and their groups'
	 *                             grant, with a global engine the user holds no
	 *                             grant on counting as read only; null or empty for
	 *                             no filter
	 * @param createdBy            keep only the engines created by one of these
	 *                             (login id, login type) pairs, as
	 *                             {@link User#getUserIdAndType(User)} returns them;
	 *                             null or empty for no filter
	 * @return one map per engine, with its details, the user's and their groups'
	 *         grants, and the effective {@code permission}
	 * @throws IllegalArgumentException when a level in {@code effectivePermissions}
	 *                                  is not an
	 *                                  {@link prerna.auth.AccessPermissionEnum} id
	 */
	public static List<Map<String, Object>> getUserEngineList(User user, List<String> engineTypes,
			List<String> engineIdFilters, boolean favoritesOnly, Map<String, Object> engineMetadataFilter,
			List<Integer> permissionFilters, String searchTerm, String limit, String offset,
			Map<String, String> sortFields, Collection<Integer> effectivePermissions,
			Collection<Pair<String, String>> createdBy) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		String enginePrefix = "ENGINE__";
		String groupEnginePermission = "GROUPENGINEPERMISSION__";

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		SelectQueryStruct qs1 = new SelectQueryStruct();
		// preferred selectors
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__COST", "engine_cost"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__DISCOVERABLE", "engine_discoverable"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__GLOBAL", "engine_global"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__CREATEDBY", "engine_created_by"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__CREATEDBYTYPE", "engine_created_by_type"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__DATECREATED", "engine_date_created"));
		qs1.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("ENGINE__ENGINEDISPLAYNAME", "ENGINE__ENGINENAME", "display_name"),
				"low_engine_name"));
		qs1.addSelector(new QueryColumnSelector("USER_PERMISSIONS__PERMISSION", "engine_user_permission"));
		qs1.addSelector(new QueryColumnSelector("GROUP_PERMISSIONS__PERMISSION", "engine_group_permission"));
		qs1.addSelector(
				QueryFunctionSelector.makeCol2ValCoalesceSelector("USER_PREFERENCES__FAVORITE", 0, "engine_favorite"));

		// Legacy aliases, every one of which repeats a column already selected above
		// under its engine_* name. The commented entries are unused by either client.

		// legacy aliases (app_*): kept for backwards compatibility
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "app_id"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "app_name"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "app_type"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "app_subtype"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__COST", "app_cost"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "database_id"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "database_name"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "database_type"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__DISCOVERABLE", "database_discoverable"));

		// description from engine metadata
		qs1.addSelector(new QueryColumnSelector("ENGINE_DESCRIPTION__DESCRIPTION", "engine_description"));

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
			SelectQueryStruct qs2 = new SelectQueryStruct();
			qs2.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID", "ENGINEID"));
			// The lowest level id among the user's ids is their highest level
			qs2.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					"ENGINEPERMISSION__PERMISSION", "PERMISSION"));
			qs2.addGroupBy(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID", "ENGINEID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
			IRelation subQuery = new SubqueryRelationship(qs2, "USER_PERMISSIONS", "left.outer.join",
					new String[] { "USER_PERMISSIONS__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs1.addRelation(subQuery);
		}

		// add a join to get if favorite and the visibility
		{
			SelectQueryStruct prefQs = new SelectQueryStruct();
			prefQs.addSelector(new QueryColumnSelector("USERENGINEPREFERENCE__ENGINEID", "ENGINEID"));

			// Each login keeps its own preference row, and MAX gives 1 when any of
			// them favorites or shows the engine. The flags are cast to integers
			// for MAX
			QueryFunctionSelector castFavorite = QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.CAST,
					"USERENGINEPREFERENCE__FAVORITE", "castFavorite");
			castFavorite.setDataType(securityDb.getQueryUtil().getIntegerDataTypeName());
			prefQs.addSelector(
					QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX, castFavorite, "FAVORITE"));
			QueryFunctionSelector castVisibility = QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.CAST,
					"USERENGINEPREFERENCE__VISIBILITY", "castVisibility");
			castVisibility.setDataType(securityDb.getQueryUtil().getIntegerDataTypeName());
			prefQs.addSelector(
					QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MAX, castVisibility, "VISIBILITY"));
			prefQs.addGroupBy(new QueryColumnSelector("USERENGINEPREFERENCE__ENGINEID", "ENGINEID"));
			prefQs.addExplicitFilter(
					getUserIdAndTypeFilter(user, "USERENGINEPREFERENCE__USERID", "USERENGINEPREFERENCE__TYPE"));
			IRelation subQuery = new SubqueryRelationship(prefQs, "USER_PREFERENCES", "left.outer.join",
					new String[] { "USER_PREFERENCES__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs1.addRelation(subQuery);
		}

		// add a join to get the group permission level
		{
			SelectQueryStruct qs3 = new SelectQueryStruct();
			qs3.addSelector(new QueryColumnSelector(groupEnginePermission + "ENGINEID", "ENGINEID"));
			qs3.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					groupEnginePermission + "PERMISSION", "PERMISSION"));
			qs3.addGroupBy(new QueryColumnSelector(groupEnginePermission + "ENGINEID", "ENGINEID"));

			// Only the grants in effect of the user's provider groups and custom
			// teams count
			qs3.addExplicitFilter(getUserGroupPermissionFilter(user, groupEnginePermission));

			IRelation subQuery = new SubqueryRelationship(qs3, "GROUP_PERMISSIONS", "left.outer.join",
					new String[] { "GROUP_PERMISSIONS__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs1.addRelation(subQuery);
		}

		// add a join to get the engine description from metadata
		{
			SelectQueryStruct descQs = new SelectQueryStruct();
			descQs.addSelector(new QueryColumnSelector("ENGINEMETA__ENGINEID", "ENGINEID"));
			descQs.addSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE", "DESCRIPTION"));
			descQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", "description"));
			IRelation descSubQuery = new SubqueryRelationship(descQs, "ENGINE_DESCRIPTION", "left.outer.join",
					new String[] { "ENGINE_DESCRIPTION__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs1.addRelation(descSubQuery);
		}

		// filters
		if (engineIdFilters != null && !engineIdFilters.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineIdFilters));
		}
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
		}

		// filter based on permission filters
		if (permissionFilters != null && !permissionFilters.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "==",
					permissionFilters, PixelDataType.CONST_INT));
		}
		if (effectivePermissions != null && !effectivePermissions.isEmpty()) {
			qs1.addExplicitFilter(getEffectivePermissionFilter("USER_PERMISSIONS__PERMISSION",
					"GROUP_PERMISSIONS__PERMISSION", enginePrefix + "GLOBAL", effectivePermissions));
		}
		if (createdBy != null && !createdBy.isEmpty()) {
			qs1.addExplicitFilter(
					getCreatedByFilter(enginePrefix + "CREATEDBY", enginePrefix + "CREATEDBYTYPE", createdBy));
		}

		// An engine is listed when it is public or the user or a team they are in
		// holds a grant on it
		OrQueryFilter orFilter = new OrQueryFilter();
		{
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("USER_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUP_PERMISSIONS__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			qs1.addExplicitFilter(orFilter);
		}
		// only show those that are visible
		// remember, user preferences cast this to int
		qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PREFERENCES__VISIBILITY", "==",
				Arrays.asList(new Object[] { 1, null }), PixelDataType.CONST_INT));
		// favorites only
		// remember, user preferences cast this to int
		if (favoritesOnly) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USER_PREFERENCES__FAVORITE", "==", 1,
					PixelDataType.CONST_INT));
		}
		// optional word filter on the engine name
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINENAME", searchTerm));
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINEID", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINEDISPLAYNAME", searchTerm));
			qs1.addExplicitFilter(searchFilter);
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
				qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "==", subQs));
			}
		}

		if (sortFields == null || sortFields.isEmpty()) {
			// Default Sorting
			qs1.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));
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
					qs1.addOrderBy("low_engine_name", sortFields.getOrDefault(s, "ASC"));
				} else {
					qs1.addOrderBy("ENGINE__" + s, sortFields.getOrDefault(s, "ASC"));
				}
			}
		}
		// always add a secondary sort by engine_id
		qs1.addOrderBy(new QueryColumnOrderBySelector("engine_id"));

		// The limit and offset come as text that may hold a decimal, so they are
		// read as numbers and cut to whole ones; each stays -1 when not given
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
	 * Lists the ids of the engines the user can see, with a flag for each way an
	 * engine gets into the list. Without existing access, the list leaves out every
	 * engine the user or one of their teams holds a grant on, which gives the
	 * engines they could ask for.
	 *
	 * @param user                  the user; their ids come from every login in the
	 *                              session
	 * @param engineTypes           keep only the engines of these types; null or
	 *                              empty for every type
	 * @param includeGlobal         whether to list public engines
	 * @param includeDiscoverable   whether to list discoverable engines
	 * @param includeExistingAccess true to list the engines the user or one of
	 *                              their teams holds a grant on, false to leave
	 *                              them out even when they are public or
	 *                              discoverable
	 * @return the engines' ids
	 * @throws IllegalArgumentException when existing access and discoverable
	 *                                  engines are both left out
	 */
	public static List<String> getUserEngineIdList(User user, List<String> engineTypes, boolean includeGlobal,
			boolean includeDiscoverable, boolean includeExistingAccess) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String enginePrefix = "ENGINE__";
		String enginePermissionPrefix = "ENGINEPERMISSION__";
		String groupEnginePermissionPrefix = "GROUPENGINEPERMISSION__";

		SelectQueryStruct qs1 = new SelectQueryStruct();
		// selectors
		qs1.addSelector(new QueryColumnSelector(enginePrefix + "ENGINEID", "database_id"));
		// filters
		OrQueryFilter orFilter = new OrQueryFilter();
		if (includeGlobal) {
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter(enginePrefix + "GLOBAL", "==", true, PixelDataType.BOOLEAN));
		}
		if (includeDiscoverable) {
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter(enginePrefix + "DISCOVERABLE", "==", true,
					PixelDataType.BOOLEAN));
		}
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(enginePrefix + "ENGINETYPE", "==", engineTypes));
		}
		// With existing access, the user's and their teams' grants are two more
		// ways into the list; without it, they become exclusions every engine
		// must pass, keeping only engines neither holds a grant on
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
			qs2.addSelector(new QueryColumnSelector(enginePermissionPrefix + "ENGINEID", "ENGINEID"));
			qs2.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
			qs2.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(enginePermissionPrefix + "PERMISSION", "!=",
					null, PixelDataType.CONST_INT));
			IQueryFilter directAccess = SimpleQueryFilter.makeColToSubQuery(enginePrefix + "ENGINEID",
					existingAccessComparator, qs2);
			if (includeExistingAccess) {
				orFilter.addFilter(directAccess);
			} else {
				qs1.addExplicitFilter(directAccess);
			}
		}
		{
			SelectQueryStruct qs3 = new SelectQueryStruct();
			qs3.addSelector(new QueryColumnSelector(groupEnginePermissionPrefix + "ENGINEID", "ENGINEID"));
			qs3.addExplicitFilter(getUserGroupPermissionFilter(user, groupEnginePermissionPrefix));
			IQueryFilter groupAccess = SimpleQueryFilter.makeColToSubQuery(enginePrefix + "ENGINEID",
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
	 * Lists the values that engines have for the given metadata keys, and how many
	 * times each is used, such as for the choices of a filter.
	 *
	 * @param engineFilters count only these engines; null or empty for every engine
	 * @param metaKeys      the metadata keys
	 * @return one map per key and value, with the key, the value and its {@code
	 *         count}
	 */
	public static List<Map<String, Object>> getAvailableMetaValues(List<String> engineFilters, List<String> metaKeys) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		// selectors
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAKEY"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE"));
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE"));
		qs.addSelector(fSelector);
		// filters
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", metaKeys));
		if (engineFilters != null && !engineFilters.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__ENGINEID", "==", engineFilters));
		}
		// group
		qs.addGroupBy(new QueryColumnSelector("ENGINEMETA__METAKEY"));
		qs.addGroupBy(new QueryColumnSelector("ENGINEMETA__METAVALUE"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the engines, of any type, that are public or that one of the user's
	 * logins holds a grant on, whether or not the user hid them. A public engine
	 * the user also holds a grant on is listed twice.
	 *
	 * @param user the user
	 * @return one map per engine, with {@code app_id}, {@code app_name}, {@code
	 *         app_type}, {@code app_subtype} and {@code app_cost}; the engines with
	 *         a grant come first
	 */
	public static List<Map<String, Object>> getAllUserDatabaseList(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();

		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "app_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "app_name"));
		// qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME",
		// "app_display_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "app_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "app_subtype"));
		qs.addSelector(new QueryColumnSelector("ENGINE__COST", "app_cost"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		List<Map<String, Object>> allGlobalEnginesMap = QueryExecutionUtility.flushRsToMap(securityDb, qs);

		SelectQueryStruct qs2 = new SelectQueryStruct();
		qs2.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "app_id"));
		qs2.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "app_name"));
		// qs2.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME",
		// "app_display_name"));
		qs2.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "app_type"));
		qs2.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "app_subtype"));
		qs2.addSelector(new QueryColumnSelector("ENGINE__COST", "app_cost"));
		qs2.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		qs2.addRelation("ENGINE", "ENGINEPERMISSION", "inner.join");

		List<Map<String, Object>> databaseMap = QueryExecutionUtility.flushRsToMap(securityDb, qs2);
		databaseMap.addAll(allGlobalEnginesMap);
		return databaseMap;
	}

	/**
	 * Lists the engines the user can find, sorted by display name: the public and
	 * the discoverable ones, and those one of their logins or teams holds a grant
	 * on.
	 *
	 * @param user             the user
	 * @param engineFilter     the id of the only engine to keep; null or empty for
	 *                         every engine
	 * @param engineTypeFilter keep only the engines of these types; null or empty
	 *                         for every type
	 * @return one map per engine, with its details
	 */
	public static List<Map<String, Object>> getUserEngineList(User user, String engineFilter,
			List<String> engineTypeFilter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		qs.addSelector(new QueryColumnSelector("ENGINE__COST", "engine_cost"));
		qs.addSelector(new QueryColumnSelector("ENGINE__DISCOVERABLE", "engine_discoverable"));
		qs.addSelector(new QueryColumnSelector("ENGINE__GLOBAL", "engine_global"));
		qs.addSelector(new QueryColumnSelector("ENGINE__CREATEDBY", "engine_created_by"));
		qs.addSelector(new QueryColumnSelector("ENGINE__CREATEDBYTYPE", "engine_created_by_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__DATECREATED", "engine_date_created"));

		// legacy aliases (database_*): kept for backwards compatibility
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "database_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "database_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "database_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__DISCOVERABLE", "database_discoverable"));

		// for sorting
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("ENGINE__ENGINEDISPLAYNAME", "ENGINE__ENGINENAME", "display_name"),
				"low_engine_name"));
		if (engineFilter != null && !engineFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineFilter));
		}
		if (engineTypeFilter != null && !engineTypeFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypeFilter));
		}
		{
			// Public and discoverable engines (a null DISCOVERABLE counts) are
			// listed with the ones the user's ids or their teams hold a grant on
			OrQueryFilter orFilter = new OrQueryFilter();
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
			orFilter.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__DISCOVERABLE", "==",
					Arrays.asList(true, null), PixelDataType.BOOLEAN));
			AndQueryFilter directAccess = new AndQueryFilter();
			directAccess.addFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
			directAccess.addFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "!=", null,
					PixelDataType.CONST_INT));
			orFilter.addFilter(directAccess);
			SelectQueryStruct groupAccess = new SelectQueryStruct();
			groupAccess.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__ENGINEID"));
			groupAccess.addExplicitFilter(getUserGroupPermissionFilter(user, "GROUPENGINEPERMISSION__"));
			orFilter.addFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "==", groupAccess));
			qs.addExplicitFilter(orFilter);
		}
		qs.addRelation("ENGINE", "ENGINEPERMISSION", "left.outer.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the engines that are public or that one of the user's logins holds a
	 * grant on, without the ones the user hid, sorted by name and one page at a
	 * time.
	 *
	 * @param user             the user
	 * @param engineTypeFilter keep only the engines of these types; null or empty
	 *                         for every type
	 * @param limit            the most engines to return; null, or 0 or less, for
	 *                         no limit
	 * @param offset           how many engines to skip; null, or 0 or less, for
	 *                         none
	 * @return one map per engine, with its id, name, type, subtype and cost
	 */
	public static List<Map<String, Object>> getUserEngineList(User user, List<String> engineTypeFilter, Integer limit,
			Integer offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "app_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "app_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "app_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "app_subtype"));
		qs.addSelector(new QueryColumnSelector("ENGINE__COST", "app_cost"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "database_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "database_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "database_type"));
		// qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE",
		// "database_subtype"));
		// qs.addSelector(new QueryColumnSelector("ENGINE__COST", "database_cost"));
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction(QueryFunctionHelper.LOWER);
		fun.addInnerSelector(new QueryColumnSelector("ENGINE__ENGINENAME"));
		fun.setAlias("low_database_name");
		qs.addSelector(fun);
		if (engineTypeFilter != null && !engineTypeFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypeFilter));
		}
		{
			OrQueryFilter orFilter = new OrQueryFilter();
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
			orFilter.addFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
			qs.addExplicitFilter(orFilter);
		}
		// remove the engines the user has hidden
		qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "!=",
				getHiddenIdsQs(user, "USERENGINEPREFERENCE", "ENGINEID")));
		// joins
		qs.addRelation("ENGINE", "ENGINEPERMISSION", "left.outer.join");
		qs.addOrderBy(new QueryColumnOrderBySelector("low_database_name"));

		// add the limit and offset
		if (limit != null && limit > 0) {
			qs.setLimit(limit);
		}
		if (offset != null && offset > 0) {
			qs.setOffSet(offset);
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the discoverable engines, sorted by display name. They are the same for
	 * everyone, so no user is needed.
	 *
	 * @param engineFilter     the id of the only engine to keep; null or empty for
	 *                         every engine
	 * @param engineTypeFilter keep only the engines of these types; null or empty
	 *                         for every type
	 * @return one map per engine, with its details
	 */
	public static List<Map<String, Object>> getDiscoverableEngineList(String engineFilter,
			List<String> engineTypeFilter) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		qs.addSelector(new QueryColumnSelector("ENGINE__COST", "engine_cost"));
		qs.addSelector(new QueryColumnSelector("ENGINE__CREATEDBY", "engine_created_by"));
		qs.addSelector(new QueryColumnSelector("ENGINE__CREATEDBYTYPE", "engine_created_by_type"));
		qs.addSelector(new QueryColumnSelector("ENGINE__DATECREATED", "engine_date_created"));

		// legacy aliases (database_*): kept for backwards compatibility
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "database_id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "database_name"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "database_type"));

		// for sorting
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, QueryFunctionSelector
				.makeCoalesceSelector("ENGINE__ENGINEDISPLAYNAME", "ENGINE__ENGINENAME", "display_name"),
				"low_engine_name"));
		if (engineFilter != null && !engineFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineFilter));
		}
		if (engineTypeFilter != null && !engineTypeFilter.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypeFilter));
		}
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINE__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		qs.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Lists the discoverable engines the user was not given access to and can ask
	 * for, sorted by name and one page at a time. It leaves out public engines, and
	 * those the user has access to now, on a grant of their own or through a login
	 * provider group or custom team they are in.
	 *
	 * @param user                 the user
	 * @param engineTypes          keep only the engines of these types; null or
	 *                             empty for every type
	 * @param engineFilters        keep only these engine ids; null or empty for
	 *                             every engine
	 * @param engineMetadataFilter keep only the engines whose metadata holds each
	 *                             of these key and value pairs; null or empty for
	 *                             no filter
	 * @param searchTerm           keep only the engines whose id, name, or display
	 *                             name matches; null or blank for no search
	 * @param limit                the most engines to return; null or blank for no
	 *                             limit
	 * @param offset               how many engines to skip; null or blank for none
	 * @return one map per engine, with its details
	 */
	public static List<Map<String, Object>> getUserDiscoverableEngineList(User user, List<String> engineTypes,
			List<String> engineFilters, Map<String, Object> engineMetadataFilter, String searchTerm, String limit,
			String offset) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		boolean hasSearchTerm = searchTerm != null && !(searchTerm = searchTerm.trim()).isEmpty();

		SelectQueryStruct qs1 = new SelectQueryStruct();
		// selectors
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "engine_id"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "engine_name"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINEDISPLAYNAME", "engine_display_name"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINETYPE", "engine_type"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__ENGINESUBTYPE", "engine_subtype"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__COST", "engine_cost"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__DISCOVERABLE", "engine_discoverable"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__GLOBAL", "engine_global"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__CREATEDBY", "engine_created_by"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__CREATEDBYTYPE", "engine_created_by_type"));
		qs1.addSelector(new QueryColumnSelector("ENGINE__DATECREATED", "engine_date_created"));
		qs1.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.LOWER, "ENGINE__ENGINENAME",
				"low_engine_name"));
		// only care about discoverable engines
		qs1.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINE__DISCOVERABLE", "==", true, PixelDataType.BOOLEAN));
		// Public engines are left out, since everyone can already read them
		qs1.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", false, PixelDataType.BOOLEAN));
		// remove user permission access
		{
			SelectQueryStruct subQsUser = new SelectQueryStruct();
			subQsUser.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
			subQsUser.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "!=", subQsUser));
		}
		// remove team permission access; with no teams there is nothing to leave out
		SelectQueryStruct teamEngineIds = CurrentPermissionLevel
				.teamResourceIdsQuery(PermissionTargetResource.TargetResourceType.ENGINE, user);
		if (teamEngineIds != null) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "!=", teamEngineIds));
		}
		// filters
		if (engineFilters != null && !engineFilters.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineFilters));
		}
		if (engineTypes != null && !engineTypes.isEmpty()) {
			qs1.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINETYPE", "==", engineTypes));
		}

		// optional word filter on the engine name
		if (hasSearchTerm) {
			OrQueryFilter searchFilter = new OrQueryFilter();
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINENAME", searchTerm));
			searchFilter.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINEID", searchTerm));
			searchFilter
					.addFilter(securityDb.getQueryUtil().getSearchRegexFilter("ENGINE__ENGINEDISPLAYNAME", searchTerm));
			qs1.addExplicitFilter(searchFilter);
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
				qs1.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "==", subQs));
			}
		}

		// add the sort
		qs1.addOrderBy(new QueryColumnOrderBySelector("low_engine_name"));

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
	 * Lists the ids of the engines, of any type, that are public or that one of the
	 * user's logins holds a grant on. The ones the user hid are listed too, and a
	 * team's grant does not count.
	 *
	 * @param user the user
	 * @return the engines' ids, sorted, each once
	 */
	public static List<String> getFullUserEngineIds(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
		qs.addExplicitFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
		List<String> databaseList = QueryExecutionUtility.flushToListString(securityDb, qs);
		databaseList.addAll(SecurityEngineUtils.getGlobalEngineIds());
		return databaseList.stream().distinct().sorted().collect(Collectors.toList());
	}

	/**
	 * Lists the ids of the engines, of any type, that are public or that one of the
	 * user's logins holds a grant on, without the ones the user hid.
	 *
	 * @param user the user
	 * @return the engines' ids
	 */
	public static List<String> getVisibleUserDatabaseIds(User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		{
			OrQueryFilter orFilter = new OrQueryFilter();
			orFilter.addFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINE__GLOBAL", "==", true, PixelDataType.BOOLEAN));
			orFilter.addFilter(getUserGrantsFilter(user, "ENGINEPERMISSION"));
			qs.addExplicitFilter(orFilter);
		}
		// remove the engines the user has hidden
		qs.addExplicitFilter(SimpleQueryFilter.makeColToSubQuery("ENGINE__ENGINEID", "!=",
				getHiddenIdsQs(user, "USERENGINEPREFERENCE", "ENGINEID")));
		// joins
		qs.addRelation("ENGINE", "ENGINEPERMISSION", "left.outer.join");
		return QueryExecutionUtility.flushToListString(securityDb, qs);
	}

	/**
	 * Reads the settings of the engine metadata keys: whether each takes one value
	 * or many, its display order and options, and its default values. Reads only
	 * the given key when one is passed, or every key otherwise.
	 *
	 * @param metakey the metadata key to read; null or empty for every key
	 * @return one map per key, with {@code metakey}, {@code single_multi}, {@code
	 *         display_order}, {@code display_options} and its default values as
	 *         {@code display_values}
	 */
	public static List<Map<String, Object>> getMetakeyOptions(String metakey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEMETAKEYS__METAKEY", "metakey"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETAKEYS__SINGLEMULTI", "single_multi"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETAKEYS__DISPLAYORDER", "display_order"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETAKEYS__DISPLAYOPTIONS", "display_options"));
		qs.addSelector(new QueryColumnSelector("ENGINEMETAKEYS__DEFAULTVALUES", "display_values"));
		if (metakey != null && !metakey.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETAKEYS__METAKEY", "==", metakey));
		}
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Replaces every engine metadata key definition with the given ones, by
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
		return replaceMetakeyOptions(Constants.ENGINE_METAKEYS, metaoptions);
	}

	/**
	 * Replaces a person's engine permissions with the ones given, such as their
	 * login provider's, in one transaction: the engines not yet registered are
	 * added, the person's grants are replaced, and the model usage limits on the
	 * grants no longer given are removed, all saved together or not at all. The
	 * limits on the grants kept stay as they are. Only the platform's own work
	 * replaces them, inside a platform operation, such as the sync from an external
	 * permission service when the person signs in.
	 *
	 * @param user              the person
	 * @param enginePermissions each engine's {@code engineId}, {@code engineName},
	 *                          {@code engineType}, {@code engineSubType} and
	 *                          {@code permission}
	 * @return the permissions whose engines were added
	 * @throws Exception                when the permissions cannot be saved, as an
	 *                                  {@link IllegalArgumentException}
	 * @throws IllegalArgumentException when the permissions cannot be saved, or the
	 *                                  call is not the platform's own work; nothing
	 *                                  is saved, the engines it would add included
	 */
	public static List<Map<String, Object>> updateEngineUserPermissions(User user,
			List<Map<String, Object>> enginePermissions) throws Exception {
		ResourceWriteAccess.requirePlatform("replace a person's engine permissions");
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		List<Map<String, Object>> permissions = enginePermissions == null ? List.of() : enginePermissions;
		Pair<String, String> primaryLogin = User.getPrimaryUserIdAndTypePair(user);
		String userId = primaryLogin.getValue0();
		String userType = primaryLogin.getValue1();
		String deleteQuery = "DELETE FROM ENGINEPERMISSION WHERE USERID = ? AND TYPE = ?";
		String insertQuery = "INSERT INTO ENGINEPERMISSION (USERID, TYPE, PERMISSION, ENGINEID, DATEADDED) "
				+ "VALUES (?, ?, ?, ?, ?)";
		Timestamp currentTimestamp = Utility.getCurrentSqlTimestampUTC();
		List<Map<String, Object>> newEngines;
		try {
			newEngines = QueryExecutionUtility.write(securityDb, connection -> {
				// engines not yet registered are added in the same transaction, so a grant
				// is never saved without its engine
				List<Map<String, Object>> added = new ArrayList<>();
				for (Map<String, Object> permissionMap : permissions) {
					String engineId = (String) permissionMap.get("engineId");
					if (QueryExecutionUtility.queryOne(connection, "SELECT ENGINEID FROM ENGINE WHERE ENGINEID=?",
							ps -> ps.setString(1, engineId), rs -> rs.getString(1)) == null) {
						added.add(permissionMap);
						String engineName = (String) permissionMap.get("engineName");
						insertEngine(connection, queryUtil, engineId, engineName, engineName,
								(IEngine.CATALOG_TYPE) permissionMap.get("engineType"),
								(String) permissionMap.get("engineSubType"), "", false, null);
					}
				}

				// Every grant of the person's primary login, on any engine, is replaced by
				// the ones given
				QueryExecutionUtility.executeUpdate(connection, deleteQuery, ps -> {
					ps.setString(1, userId);
					ps.setString(2, userType);
				});
				if (!permissions.isEmpty()) {
					QueryExecutionUtility.executeBatch(connection, insertQuery, permissions, (ps, permissionMap) -> {
						String permission = (String) permissionMap.get("permission");
						ps.setString(1, userId);
						ps.setString(2, userType);
						ps.setInt(3, AccessPermissionEnum.getLevelIdByNameOrReadOnly(permission));
						ps.setString(4, (String) permissionMap.get("engineId"));
						ps.setTimestamp(5, currentTimestamp);
					});
				}
				SecurityModelUsageLimitUtils.deleteDirectLimitsWithoutGrant(connection, userId);
				return added;
			});
		} catch (Exception e) {
			classLogger.error("Failed to update engine user permissions", e);
			throw new IllegalArgumentException("An error occurred while updating the user engine permissions in db ");
		}
		// The grants decide who can use the engine and which limits apply, so the
		// cached access and limits are read again
		AccessChangeVersion.markChanged();
		return newEngines;
	}

	/**
	 * Lists the people who own an engine, whom the UI calls Authors, for the
	 * notifications sent to them. An owner is a person with an OWNER grant of their
	 * own; a team's grant does not count.
	 *
	 * @param engineId the engine
	 * @return one map per owner, with {@code userId} and {@code userType}
	 */
	public static List<Map<String, Object>> getEngineAuthors(String engineId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__ID", "userId"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "userType"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineId));
		// Level 1 is OWNER, which the UI calls Author
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__PERMISSION", "==", 1));
		qs.addRelation("SMSS_USER", "ENGINEPERMISSION", "inner.join");

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Maps each of the given engine ids to its engine name. Ids with no engine are
	 * left out, and no ids give an empty map.
	 *
	 * @param engineIds the engines' ids; null or empty for none
	 * @return each engine's name by its id
	 */
	public static Map<String, String> getEngineNamesByIds(Collection<String> engineIds) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Map<String, String> engineMap = new HashMap<>();
		if (engineIds == null || engineIds.isEmpty()) {
			return engineMap;
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "id"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "name"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", engineIds));

		List<Map<String, Object>> resultList = QueryExecutionUtility.flushRsToMap(securityDb, qs);
		if (resultList != null) {
			for (Map<String, Object> row : resultList) {
				engineMap.put(String.valueOf(row.get("id")), String.valueOf(row.get("name")));
			}
		}
		return engineMap;
	}

	/**
	 * What an engine is, as the audit trail names it: its kind, such as a model.
	 *
	 * @param engineId the engine
	 * @return its target type, or {@link AuditTargetType#ENGINE} when its kind is
	 *         not known or the catalog does not have it
	 */
	static AuditTargetType getAuditTargetType(String engineId) {
		try {
			return AuditTargetType.ofEngine(getEngineType(engineId));
		} catch (RuntimeException e) {
			// an engine the catalog does not have is recorded as an engine, so the audit
			// never stops the change
			return AuditTargetType.ENGINE;
		}
	}

}
