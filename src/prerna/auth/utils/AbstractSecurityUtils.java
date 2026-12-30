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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;
import org.mindrot.jbcrypt.BCrypt;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.PasswordRequirements;
import prerna.auth.User;
import prerna.date.SemossDate;
import prerna.engine.api.IEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.SystemDefaultEngines;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;

public abstract class AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(AbstractSecurityUtils.class);

	@Deprecated
	static boolean adminSetPublisher = false;
	static boolean adminSetExporter = false;

	static boolean adminOnlyInsightSetPublic = false;
	static boolean adminOnlyInsightAddAccess = false;
	static boolean adminOnlyInsightShare = false;

	static Gson securityGson = new GsonBuilder().disableHtmlEscaping().create();

	// passwords are hashed with PBKDF2, which is FIPS approved
	private static final String PBKDF2_ALGORITHM = "PBKDF2WithHmacSHA256";
	private static final String PBKDF2_SALT_PREFIX = "pbkdf2-sha256$";
	private static final int PBKDF2_SALT_BYTE_LENGTH = 16;
	private static final int PBKDF2_DERIVED_KEY_LENGTH_BITS = 256;
	private static final int PBKDF2_ITERATIONS = 210_000;

	private static final SecureRandom RANDOM = new SecureRandom();

	// credentials currently being rehashed, so concurrent requests for the same
	// credential do not all run the migration
	private static final Set<String> MIGRATIONS_IN_PROGRESS = ConcurrentHashMap.newKeySet();

	/**
	 * Only used for static references
	 */
	AbstractSecurityUtils() {

	}

	public static void loadSecurityDatabase() throws Exception {
		IRDBMSEngine loadedSecurityDb = SystemEngineRegistry.getSecurityDb();
		SecurityOwlCreator owlCreator = new SecurityOwlCreator(loadedSecurityDb.getQueryUtil());
		// Rebuild the OWL that maps the security tables when it lacks a declared
		// table or column, or fails one of SecurityOwlCreator's extra checks
		if (owlCreator.needsRemake(loadedSecurityDb)) {
			owlCreator.remakeOwl(loadedSecurityDb);
		}
		initialize();
		// this is to update the bad naming in the security db for type values
		updateUserTypeEnum();
		// the Microsoft background credentials saved with no login type take MICROSOFT
		SecurityExternalConnectorsUtils.fillMicrosoftGraphCredentialLoginTypes();

		// The local property may hold a Boolean or text, and either form of true
		// turns the setting on
		Object adminSetsPublisher = InternalUtility.getLocalProperty(Constants.ADMIN_SET_PUBLISHER);
		if (adminSetsPublisher == null) {
			adminSetPublisher = false;
		} else {
			adminSetPublisher = (adminSetsPublisher instanceof Boolean && ((boolean) adminSetsPublisher))
					|| (Boolean.parseBoolean(adminSetsPublisher.toString()));
		}

		Object adminSetsExporter = InternalUtility.getLocalProperty(Constants.ADMIN_SET_EXPORTER);
		if (adminSetsExporter == null) {
			adminSetExporter = false;
		} else {
			adminSetExporter = (adminSetsExporter instanceof Boolean && ((boolean) adminSetsExporter))
					|| (Boolean.parseBoolean(adminSetsExporter.toString()));
		}

		CatalogAdminSettings.load(Utility::getDIHelperProperty);
		adminOnlyInsightSetPublic = Utility.getApplicationAdminOnlyInsightSetPublic();
		adminOnlyInsightAddAccess = Utility.getApplicationAdminOnlyInsightAddAccess();
		adminOnlyInsightShare = Utility.getApplicationAdminOnlyInsightShare();
	}

	@Deprecated
	public static boolean adminSetPublisher() {
		return adminSetPublisher;
	}

	public static boolean adminSetExporter() {
		return adminSetExporter;
	}

	public static boolean adminOnlyInsightSetPublic() {
		return adminOnlyInsightSetPublic;
	}

	public static boolean adminOnlyInsightAddAccess() {
		return adminOnlyInsightAddAccess;
	}

	public static boolean adminOnlyInsightShare() {
		return adminOnlyInsightShare;
	}

	/**
	 * Creates or updates the security database's tables and indexes at start up,
	 * and fills the rows they need. {@link SecurityOwlCreator} declares the tables,
	 * their columns and their indexes, and one sync makes the ones the database
	 * lacks. The work runs in three stages through
	 * {@link QueryExecutionUtility#writeInStages}, which logs each stage as it
	 * starts, commits it when it finishes and stops at the first stage that fails:
	 * <ol>
	 * <li>the indexes made on the wrong table are dropped, so the sync makes them
	 * on their own table;</li>
	 * <li>the sync of the tables, columns and plain indexes;</li>
	 * <li>the steps that change rows, or remove the columns, tables and indexes the
	 * declaration no longer has.</li>
	 * </ol>
	 * The unique keys follow in a stage of their own, as
	 * {@link #syncUniqueIndexes(IRDBMSEngine, SecurityOwlCreator)} describes, so a
	 * key that fails holds back no table, column or plain index. Each schema
	 * statement (CREATE, ALTER, an index) runs on its own, since databases such as
	 * MySQL and Oracle commit schema changes as they run them. Each data step, such
	 * as a backfill, a copy of rows from an older table or a table's default rows,
	 * runs in its own transaction, so it saves all of its rows or none of them.
	 *
	 * @throws Exception when a schema statement or a data step fails; the steps
	 *                   that add a table's default rows, copy rows from an older
	 *                   table, fill the engine types of project dependencies or
	 *                   create the unique keys log their failure instead, and start
	 *                   up goes on
	 */
	public static void initialize() throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String database = securityDb.getDatabase();
		String schema = securityDb.getSchema();
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		SecurityOwlCreator owlCreator = new SecurityOwlCreator(queryUtil);
		boolean allowIfExistsIndexs = queryUtil.allowIfExistsIndexSyntax();
		final String BOOLEAN_DATATYPE_NAME = queryUtil.getBooleanDataTypeName();
		final String INTEGER_DATATYPE_NAME = queryUtil.getIntegerDataTypeName();
		final String VARCHAR_255 = "VARCHAR(255)";
		final String VARCHAR_500 = "VARCHAR(500)";

		/*
		 * Before the sync
		 */
		JdbcStage.Work beforeSync = conn -> {
			// The INSIGHTFRAMES indexes were made on INSIGHTMETA where the database
			// understands CREATE INDEX IF NOT EXISTS. They are dropped there, so the sync
			// makes them on INSIGHTFRAMES; a database whose query util cannot look up an
			// index by name and table keeps them
			if (allowIfExistsIndexs) {
				try {
					for (String indexName : new String[] { "INSIGHTFRAMES_PROJECTID_INDEX",
							"INSIGHTFRAMES_INSIGHTID_INDEX" }) {
						if (queryUtil.indexExists(securityDb, indexName, "INSIGHTMETA", database, schema)) {
							String sql = queryUtil.dropIndex(indexName, "INSIGHTMETA");
							classLogger.info("Running sql {}", sql);
							securityDb.removeData(sql);
						}
					}
				} catch (UnsupportedOperationException e) {
					classLogger.info("Unable to look up the INSIGHTFRAMES indexes on INSIGHTMETA: {}", e.getMessage());
				}
			}
		};

		/*
		 * The sync: the tables, columns and plain indexes SecurityOwlCreator declares
		 */
		JdbcStage.Work sync = conn -> {
			owlCreator.syncSchema(securityDb, conn);
			owlCreator.syncPlainIndexes(securityDb, conn);
		};

		/*
		 * After the sync: the steps that change rows, or remove the columns, tables and
		 * indexes the declaration no longer has
		 */
		JdbcStage.Work afterSync = conn -> {
			// ENGINEPERMISSION, PROJECTPERMISSION and USERINSIGHTPERMISSION
			// <TABLE>_USERID_TYPE_INDEX covers a grant's lookup by user id and login
			// type, and replaces <TABLE>_USERID_INDEX, which is dropped
			for (String grantTable : new String[] { "ENGINEPERMISSION", "PROJECTPERMISSION",
					"USERINSIGHTPERMISSION" }) {
				String indexName = grantTable + "_USERID_INDEX";
				if (allowIfExistsIndexs) {
					String dropIndexSql = queryUtil.dropIndexIfExists(indexName, grantTable);
					classLogger.info("Running sql {}", dropIndexSql);
					securityDb.removeData(dropIndexSql);
				} else if (queryUtil.indexExists(securityDb, indexName, grantTable, database, schema)) {
					String dropIndexSql = queryUtil.dropIndex(indexName, grantTable);
					classLogger.info("Running sql {}", dropIndexSql);
					securityDb.removeData(dropIndexSql);
				}
			}

			// ENGINE
			{
				List<String> allCols = queryUtil.getTableColumns(conn, "ENGINE", database, schema);
				// Drop TOOL_APP when the table has it, as SecurityOwlCreator does not declare
				// it
				if (allCols.stream().anyMatch("TOOL_APP"::equalsIgnoreCase)) {
					dropRemovedColumn(securityDb, conn, queryUtil, "ENGINE", "TOOL_APP", database, schema);
				}

				// engines with no type are databases, and existing rows get their display name
				// from their canonical name, in one transaction
				QueryExecutionUtility.write(securityDb, connection -> {
					QueryExecutionUtility.executeUpdate(connection,
							"UPDATE ENGINE SET ENGINETYPE=? WHERE ENGINETYPE IS NULL",
							ps -> ps.setString(1, IEngine.CATALOG_TYPE.DATABASE.toString()));
					QueryExecutionUtility.executeUpdate(connection,
							"UPDATE ENGINE SET ENGINEDISPLAYNAME = ENGINENAME WHERE ENGINEDISPLAYNAME IS NULL OR ENGINEDISPLAYNAME = ''",
							QueryExecutionUtility.NO_PARAMETERS);
					return null;
				});
			}

			// MODELMETADATA
			{
				List<String> allCols = queryUtil.getTableColumns(conn, "MODELMETADATA", database, schema);
				// Drop these columns when the table has them, as SecurityOwlCreator does not
				// declare them
				for (String obsoleteColumn : new String[] { "LICENSE", "LINKS", "WEIGHTS", "OPENWEIGHTS", "LASTUPDATED",
						"MAXINPUTTOKENS" }) {
					if (allCols.stream().anyMatch(obsoleteColumn::equalsIgnoreCase)) {
						String dropColumnSql = queryUtil.alterTableDropColumn("MODELMETADATA", obsoleteColumn);
						classLogger.info("Running sql {}", dropColumnSql);
						securityDb.insertData(dropColumnSql);
					}
				}
			}

			// ENGINEPERMISSION
			{
				List<String> allCols = queryUtil.getTableColumns(conn, "ENGINEPERMISSION", database, schema);
				// favorites and visibility are kept in USERENGINEPREFERENCE, and the rows with
				// no level held only those
				if (allCols.stream().anyMatch("VISIBILITY"::equalsIgnoreCase)) {
					String deleteSql = "DELETE FROM ENGINEPERMISSION WHERE PERMISSION IS NULL";
					classLogger.info("Running sql {}", deleteSql);
					QueryExecutionUtility.executeUpdate(securityDb, deleteSql, QueryExecutionUtility.NO_PARAMETERS);
				}
				for (String obsoleteColumn : new String[] { "FAVORITE", "VISIBILITY" }) {
					if (allCols.stream().anyMatch(obsoleteColumn::equalsIgnoreCase)) {
						String indexName = "ENGINEPERMISSION_" + obsoleteColumn + "_INDEX";
						if (allowIfExistsIndexs) {
							String dropIndexSql = queryUtil.dropIndexIfExists(indexName, "ENGINEPERMISSION");
							classLogger.info("Running sql {}", dropIndexSql);
							securityDb.removeData(dropIndexSql);
						} else if (queryUtil.indexExists(securityDb, indexName, "ENGINEPERMISSION", database, schema)) {
							String dropIndexSql = queryUtil.dropIndex(indexName, "ENGINEPERMISSION");
							classLogger.info("Running sql {}", dropIndexSql);
							securityDb.removeData(dropIndexSql);
						}
						String dropColumnSql = queryUtil.alterTableDropColumn("ENGINEPERMISSION", obsoleteColumn);
						classLogger.info("Running sql {}", dropColumnSql);
						securityDb.insertData(dropColumnSql);
					}
				}
				// a person's limits on models move from the four limit columns to
				// MODELUSAGELIMIT
				moveModelUsageLimitColumns(securityDb, conn, "ENGINEPERMISSION", allCols, allowIfExistsIndexs, database,
						schema);
			}

			// PROJECT
			// existing rows get their display name from their canonical name, rows with no
			// template flag are not templates, and rows with no custom login flag have no
			// login page of their own, in one transaction
			QueryExecutionUtility.write(securityDb, connection -> {
				QueryExecutionUtility.executeUpdate(connection,
						"UPDATE PROJECT SET PROJECTDISPLAYNAME = PROJECTNAME WHERE PROJECTDISPLAYNAME IS NULL OR PROJECTDISPLAYNAME = ''",
						QueryExecutionUtility.NO_PARAMETERS);
				QueryExecutionUtility.executeUpdate(connection,
						"UPDATE PROJECT SET IS_TEMPLATE = ? WHERE IS_TEMPLATE IS NULL", ps -> ps.setBoolean(1, false));
				QueryExecutionUtility.executeUpdate(connection,
						"UPDATE PROJECT SET HAS_CUSTOM_LOGIN = ? WHERE HAS_CUSTOM_LOGIN IS NULL",
						ps -> ps.setBoolean(1, false));
				return null;
			});

			// PROJECTPERMISSION
			// TEMPORARY CHECK! - ADDED 09/18/2023
			{
				List<String> allCols = queryUtil.getTableColumns(conn, "PROJECTPERMISSION", database, schema);
				// favorites and visibility are kept in USERPROJECTPREFERENCE, and the rows with
				// no level held only those
				if (allCols.stream().anyMatch("VISIBILITY"::equalsIgnoreCase)) {
					String deleteSql = "DELETE FROM PROJECTPERMISSION WHERE PERMISSION IS NULL";
					classLogger.info("Running sql {}", deleteSql);
					QueryExecutionUtility.executeUpdate(securityDb, deleteSql, QueryExecutionUtility.NO_PARAMETERS);
				}
				for (String obsoleteColumn : new String[] { "FAVORITE", "VISIBILITY" }) {
					if (allCols.stream().anyMatch(obsoleteColumn::equalsIgnoreCase)) {
						String indexName = "PROJECTPERMISSION_" + obsoleteColumn + "_INDEX";
						if (allowIfExistsIndexs) {
							String dropIndexSql = queryUtil.dropIndexIfExists(indexName, "PROJECTPERMISSION");
							classLogger.info("Running sql {}", dropIndexSql);
							securityDb.removeData(dropIndexSql);
						} else if (queryUtil.indexExists(securityDb, indexName, "PROJECTPERMISSION", database,
								schema)) {
							String dropIndexSql = queryUtil.dropIndex(indexName, "PROJECTPERMISSION");
							classLogger.info("Running sql {}", dropIndexSql);
							securityDb.removeData(dropIndexSql);
						}
						String dropColumnSql = queryUtil.alterTableDropColumn("PROJECTPERMISSION", obsoleteColumn);
						classLogger.info("Running sql {}", dropColumnSql);
						securityDb.insertData(dropColumnSql);
					}
				}
			}

			// CATALOGDEPENDENCIES
			// Move the rows of PROJECTDEPENDENCIES, when that table exists, into
			// CATALOGDEPENDENCIES and drop it
			CatalogDependencyMigration.migrate(securityDb);

			// USERINSIGHTPERMISSION
			// TEMPORARY CHECK! - ADDED 09/19/2021
			{
				List<String> allCols = queryUtil.getTableColumns(conn, "USERINSIGHTPERMISSION", database, schema);
				// favorites are kept in USERINSIGHTPREFERENCE, and the rows with no level held
				// only those
				if (allCols.stream().anyMatch("FAVORITE"::equalsIgnoreCase)) {
					String deleteSql = "DELETE FROM USERINSIGHTPERMISSION WHERE PERMISSION IS NULL";
					classLogger.info("Running sql {}", deleteSql);
					QueryExecutionUtility.executeUpdate(securityDb, deleteSql, QueryExecutionUtility.NO_PARAMETERS);
					if (allowIfExistsIndexs) {
						String dropIndexSql = queryUtil.dropIndexIfExists("USERINSIGHTPERMISSION_FAVORITE_INDEX",
								"USERINSIGHTPERMISSION");
						classLogger.info("Running sql {}", dropIndexSql);
						securityDb.removeData(dropIndexSql);
					} else if (queryUtil.indexExists(securityDb, "USERINSIGHTPERMISSION_FAVORITE_INDEX",
							"USERINSIGHTPERMISSION", database, schema)) {
						String dropIndexSql = queryUtil.dropIndex("USERINSIGHTPERMISSION_FAVORITE_INDEX",
								"USERINSIGHTPERMISSION");
						classLogger.info("Running sql {}", dropIndexSql);
						securityDb.removeData(dropIndexSql);
					}
					String dropColumnSql = queryUtil.alterTableDropColumn("USERINSIGHTPERMISSION", "FAVORITE");
					classLogger.info("Running sql {}", dropColumnSql);
					securityDb.insertData(dropColumnSql);
				}
			}

			// SMSS_USER
			{
				List<String> smssUserCols = queryUtil.getTableColumns(conn, "SMSS_USER", database, schema);
				// a person's all-models default moves from the four limit columns to
				// MODELUSAGELIMIT, with their login type
				moveModelUsageLimitColumns(securityDb, conn, "SMSS_USER", smssUserCols, allowIfExistsIndexs, database,
						schema);
			}
			// every account says whether it awaits its first sign in
			SecurityUpdateUtils.fillAwaitingFirstLogin(securityDb);
			// a person's limit on a model is kept with their login type; the limits kept
			// with none get it from SMSS_USER where the user id has one login
			PermissionTablesLoginTypeMigration.fillDirectLimitLoginTypes(securityDb);

			// SMSS_USER_ACCESS_KEYS
			{
				List<String> allCols = queryUtil.getTableColumns(conn, "SMSS_USER_ACCESS_KEYS", database, schema);
				// Drop ID when the table has it, as SecurityOwlCreator does not declare it. A
				// key with no USERID names its owner only in ID, and no sign in reads it, so
				// it is deleted first
				if (allCols.stream().anyMatch("ID"::equalsIgnoreCase)) {
					int deleted = QueryExecutionUtility.executeUpdate(securityDb,
							"DELETE FROM SMSS_USER_ACCESS_KEYS WHERE USERID IS NULL",
							QueryExecutionUtility.NO_PARAMETERS);
					classLogger.info("Deleted {} access keys with no USERID", deleted);
					dropRemovedColumn(securityDb, conn, queryUtil, "SMSS_USER_ACCESS_KEYS", "ID", database, schema);
				}
			}

			// CUSTOMGROUPASSIGNMENT and GROUPENGINEPERMISSION
			// every membership and team grant has a date, which orders the teams a
			// person's model calls are billed to
			setMissingDatesAdded(securityDb, "CUSTOMGROUPASSIGNMENT");
			setMissingDatesAdded(securityDb, "GROUPENGINEPERMISSION");

			removeProjectEnginePermissionTable(securityDb, conn, queryUtil, database, schema);

			// PERMISSION
			{
				// the three levels are the table's only rows: an empty table gets them, and a
				// table with more rows is emptied and gets them, in one transaction
				String[] permissionColNames = new String[] { "ID", "NAME" };
				String[] permissionTypes = new String[] { INTEGER_DATATYPE_NAME, VARCHAR_255 };
				try {
					QueryExecutionUtility.write(securityDb, connection -> {
						Long numrows = QueryExecutionUtility.queryOne(connection, "select count(*) from permission",
								QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getLong(1));
						if (numrows != null && (numrows > 3 || numrows == 0)) {
							if (numrows > 3) {
								QueryExecutionUtility.executeUpdate(connection, "DELETE FROM PERMISSION WHERE 1=1;",
										QueryExecutionUtility.NO_PARAMETERS);
							}
							insertRows(connection, queryUtil, "PERMISSION", permissionColNames, permissionTypes,
									new Object[] { 1, "OWNER" }, new Object[] { 2, "EDIT" },
									new Object[] { 3, "READ_ONLY" });
						}
						return null;
					});
				} catch (Exception e) {
					classLogger.error("Error initializing default PERMISSION rows.", e);
				}
			}

			// PASSWORD RULES
			// see if there are any default values
			{
				String[] passwordRulesColNames = new String[] { "PASS_LENGTH", "REQUIRE_UPPER", "REQUIRE_LOWER",
						"REQUIRE_NUMERIC", "REQUIRE_SPECIAL", "EXPIRATION_DAYS", "ADMIN_RESET_EXPIRATION",
						"ALLOW_USER_PASS_CHANGE", "PASS_REUSE_COUNT", "DAYS_TO_LOCK", "DAYS_TO_LOCK_WARNING" };
				String[] passwordRulesTypes = new String[] { INTEGER_DATATYPE_NAME, BOOLEAN_DATATYPE_NAME,
						BOOLEAN_DATATYPE_NAME, BOOLEAN_DATATYPE_NAME, BOOLEAN_DATATYPE_NAME, INTEGER_DATATYPE_NAME,
						BOOLEAN_DATATYPE_NAME, BOOLEAN_DATATYPE_NAME, INTEGER_DATATYPE_NAME, INTEGER_DATATYPE_NAME,
						INTEGER_DATATYPE_NAME };
				try {
					QueryExecutionUtility.write(securityDb, connection -> {
						Long numrows = QueryExecutionUtility.queryOne(connection, "select count(*) from password_rules",
								QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getLong(1));
						// An empty table gets the default rules: at least 8 characters with
						// upper, lower, numeric and special characters, a 90 day expiration,
						// users may change their own password, the 10 newest passwords cannot
						// be used again, and DAYS_TO_LOCK 0, which locks no account for not
						// signing in
						if (numrows != null && numrows == 0) {
							insertRows(connection, queryUtil, "PASSWORD_RULES", passwordRulesColNames,
									passwordRulesTypes,
									new Object[] { 8, true, true, true, true, 90, false, true, 10, 0, 14 });
						}
						return null;
					});
				} catch (Exception e) {
					classLogger.error("Error initializing default PASSWORD_RULES row.", e);
				}
			}

			// "ENGINEMETAKEYS", "PROJECTMETAKEYS", "INSIGHTMETAKEYS"
			// all have the same columns and default values
			String[] metaKeyColNames = new String[] { "METAKEY", "SINGLEMULTI", "DISPLAYORDER", "DISPLAYOPTIONS",
					"DEFAULTVALUES" };
			String[] metaKeyTypes = new String[] { VARCHAR_255, VARCHAR_255, INTEGER_DATATYPE_NAME, VARCHAR_255,
					VARCHAR_500 };
			List<String> metaKeyTableNames = Arrays.asList(Constants.ENGINE_METAKEYS, Constants.PROJECT_METAKEYS,
					Constants.INSIGHT_METAKEYS);
			for (String tableName : metaKeyTableNames) {
				// see if there are any default values; a table with fewer than the defaults is
				// emptied and gets them, in one transaction
				try {
					QueryExecutionUtility.write(securityDb, connection -> {
						Long numrows = QueryExecutionUtility.queryOne(connection, "select count(*) from " + tableName,
								QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getLong(1));
						if (numrows != null && numrows < 6) {
							QueryExecutionUtility.executeUpdate(connection, "DELETE FROM " + tableName + " WHERE 1=1",
									QueryExecutionUtility.NO_PARAMETERS);
							int order = 0;
							insertRows(connection, queryUtil, tableName, metaKeyColNames, metaKeyTypes,
									new Object[] { "description", "single", order++, "textarea", null },
									new Object[] { Constants.MARKDOWN, "single", order++, "markdown", null },
									new Object[] { "tag", "multi", order++, "multi-typeahead", null },
									new Object[] { "domain", "multi", order++, "multi-typeahead", null },
									new Object[] { "data classification", "multi", order++, "select-box",
											"Confidential,FOUO,Internal Only,IP,PII,PHI,Public,Restricted" },
									new Object[] { "data restrictions", "multi", order++, "select-box",
											"Confidential Allowed,FOUO Allowed,Internal Allowed,IP Allowed,PII Allowed,PHI Allowed,Restricted Allowed" });
						}
						return null;
					});
				} catch (Exception e) {
					classLogger.error("Error initializing default rows for {}.", tableName, e);
				}
			}

			// USERMETAKEYS
			// Insert the metakeys the platform defines into USERMETAKEYS, in one
			// transaction. Each key is inserted only when it is missing, so a key added
			// in a later release reaches a deployment whose table is already populated,
			// and a key an admin has reconfigured is left as they set it.
			{
				String[] platformMetakeys = new String[] { Constants.DEFAULT_TEXT_GENERATION_MODEL_KEY,
						Constants.DEFAULT_CODE_GENERATION_MODEL_KEY, Constants.PLAYGROUND_DEFAULT_INPUT_TEXT_MODEL_KEY,
						Constants.PLAYGROUND_DEFAULT_CHAT_MODE_KEY, Constants.PLAYGROUND_DEFAULT_CHAT_AGENT_KEY };
				try {
					QueryExecutionUtility.write(securityDb, connection -> {
						List<String> existingKeys = QueryExecutionUtility.queryList(connection,
								"select METAKEY from " + Constants.USER_METAKEYS, QueryExecutionUtility.NO_PARAMETERS,
								rs -> rs.getString(1));
						Integer maxOrder = QueryExecutionUtility.queryOne(connection,
								"select max(DISPLAYORDER) from " + Constants.USER_METAKEYS,
								QueryExecutionUtility.NO_PARAMETERS, rs -> {
									int value = rs.getInt(1);
									return rs.wasNull() ? null : value;
								});
						// Keys added here go after the existing keys in display order
						int order = maxOrder == null ? 0 : maxOrder + 1;
						for (String metakey : platformMetakeys) {
							if (existingKeys.contains(metakey)) {
								continue;
							}
							insertRows(connection, queryUtil, Constants.USER_METAKEYS, metaKeyColNames, metaKeyTypes,
									new Object[] { metakey, "single", order++, "select-box", null });
						}
						return null;
					});
				} catch (Exception e) {
					classLogger.error("Error initializing default USER_METAKEYS rows.", e);
				}
			}
		};

		QueryExecutionUtility.writeInStages(securityDb,
				new JdbcStage("before sync", "Dropping the INSIGHTFRAMES indexes made on INSIGHTMETA", beforeSync),
				new JdbcStage("sync", "Creating the tables, columns and plain indexes SecurityOwlCreator declares",
						sync),
				new JdbcStage("after sync",
						"Filling rows and removing the columns, tables and indexes SecurityOwlCreator no longer declares",
						afterSync));
		syncUniqueIndexes(securityDb, owlCreator);
	}

	/**
	 * Creates the unique keys {@link SecurityOwlCreator} declares, such as one
	 * ENGINE2ENGINEPERMISSION row per engine and grantee and one
	 * MS_GRAPH_CREDENTIAL row per USER_ID, in a stage after the sync, so a key that
	 * fails holds back no table, column or plain index. Each key is declared with
	 * its table, so no stage clears rows before it. A failure is logged and start
	 * up goes on; the next start runs the stage again.
	 *
	 * @param securityDb the security database
	 * @param owlCreator the creator that declares the keys
	 */
	private static void syncUniqueIndexes(IRDBMSEngine securityDb, SecurityOwlCreator owlCreator) {
		try {
			QueryExecutionUtility.writeInStages(securityDb,
					new JdbcStage("unique keys", "Creating the unique keys SecurityOwlCreator declares",
							conn -> owlCreator.syncUniqueIndexes(securityDb, conn)));
		} catch (Exception e) {
			classLogger.warn("Unable to create the unique keys SecurityOwlCreator declares; the next start tries again",
					e);
		}
	}

	/**
	 * Drops a column SecurityOwlCreator no longer declares, once a stage has found
	 * it in the table. Several servers can start on one security database at the
	 * same time and each finds the column before any of them drops it, so a column
	 * another server dropped first is no failure. A database with IF EXISTS column
	 * syntax drops it with IF EXISTS. On another database a failed drop is ignored
	 * when the column is no longer in the table.
	 *
	 * @param securityDb the security database
	 * @param conn       the connection of the stage, used to look up the columns
	 * @param queryUtil  its query utility
	 * @param table      the table
	 * @param column     the column to drop
	 * @param database   its database name
	 * @param schema     its schema
	 * @throws Exception when the drop fails and the column is still in the table
	 */
	private static void dropRemovedColumn(IRDBMSEngine securityDb, Connection conn, AbstractSqlQueryUtil queryUtil,
			String table, String column, String database, String schema) throws Exception {
		if (queryUtil.allowIfExistsModifyColumnSyntax()) {
			String dropColumnSql = queryUtil.alterTableDropColumnIfExists(table, column);
			classLogger.info("Running sql {}", dropColumnSql);
			securityDb.insertData(dropColumnSql);
			return;
		}
		String dropColumnSql = queryUtil.alterTableDropColumn(table, column);
		classLogger.info("Running sql {}", dropColumnSql);
		try {
			securityDb.insertData(dropColumnSql);
		} catch (SQLException e) {
			// another server starting on this database dropped the column first
			if (queryUtil.getTableColumns(conn, table, database, schema).stream().anyMatch(column::equalsIgnoreCase)) {
				throw e;
			}
			classLogger.info("Column {} of {} is already dropped, by another server starting on this database", column,
					table);
		}
	}

	/**
	 * Moves the model usage limits a security database from before MODELUSAGELIMIT
	 * keeps in a table's four limit columns, through the deprecated
	 * {@link ModelUsageLimitColumnMigration}, which is safe when several servers
	 * start at the same time.
	 *
	 * @param table ENGINEPERMISSION or SMSS_USER
	 */
	private static void moveModelUsageLimitColumns(IRDBMSEngine securityDb, Connection conn, String table,
			List<String> columns, boolean allowIfExistsIndexs, String database, String schema) throws Exception {
		ModelUsageLimitColumnMigration.move(securityDb, conn, table, columns, allowIfExistsIndexs, database, schema);
	}

	/**
	 * Removes the table that kept the permissions engines gave apps before
	 * {@code ENGINE2ENGINEPERMISSION} kept them with the permissions engines give
	 * other engines, together with the App Limits on those permissions. Their
	 * owners give them again. The limits are deleted and saved first, in a write of
	 * their own, so a start up that stops between the two removes them again on the
	 * next start.
	 *
	 * @param securityDb the security database
	 * @param conn       a connection to it, used to look up the table
	 * @param queryUtil  its query utility
	 * @param database   its database name
	 * @param schema     its schema
	 */
	static void removeProjectEnginePermissionTable(IRDBMSEngine securityDb, Connection conn,
			AbstractSqlQueryUtil queryUtil, String database, String schema) throws Exception {
		if (!queryUtil.tableExists(conn, "PROJECTENGINEPERMISSION", database, schema)) {
			return;
		}
		QueryExecutionUtility.write(securityDb, connection -> {
			SecurityModelUsageLimitUtils.deleteLimitsOfType(connection, "PROJECT");
			return null;
		});
		String sql = queryUtil.dropTable("PROJECTENGINEPERMISSION");
		classLogger.info("Running sql {}", sql);
		securityDb.removeData(sql);
	}

	/**
	 * Gives the rows of a team table with no DATEADDED the current UTC time, so
	 * every team grant and membership has a place in the order a person's model
	 * calls are billed to their teams.
	 *
	 * @param securityDb the security database
	 * @param table      GROUPENGINEPERMISSION or CUSTOMGROUPASSIGNMENT
	 */
	private static void setMissingDatesAdded(IRDBMSEngine securityDb, String table) throws Exception {
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		int updated = QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE " + table + " SET DATEADDED = ? WHERE DATEADDED IS NULL", ps -> ps.setTimestamp(1, now));
		if (updated > 0) {
			classLogger.info("Set DATEADDED on {} rows of {} that had none", updated, table);
		}
	}

	/**
	 * Inserts rows on the connection of a startup stage's transaction, one
	 * statement for each row, as {@link AbstractSqlQueryUtil#insertIntoTable}
	 * builds it. The stages that add a table's default rows, or copy rows between
	 * tables, use it.
	 *
	 * @param connection the connection of the stage's transaction
	 * @param queryUtil  the security database's query utility
	 * @param table      the table
	 * @param colNames   the table's columns
	 * @param types      the columns' types
	 * @param rows       the values of each row, in column order
	 * @throws Exception when a row cannot be inserted
	 */
	private static void insertRows(Connection connection, AbstractSqlQueryUtil queryUtil, String table,
			String[] colNames, String[] types, Object[]... rows) throws Exception {
		for (Object[] row : rows) {
			QueryExecutionUtility.executeUpdate(connection, queryUtil.insertIntoTable(table, colNames, types, row),
					QueryExecutionUtility.NO_PARAMETERS);
		}
	}

	/**
	 * Replaces every metadata key definition of the engines, the projects or the
	 * insights with the given ones, in one write: each key with its single or multi
	 * setting, display order, display options and default values. A definition
	 * given without default values keeps the ones its key has.
	 *
	 * @param table       the table of the definitions, such as
	 *                    {@code ENGINEMETAKEYS}
	 * @param metaoptions the definitions, each with {@code metakey},
	 *                    {@code singlemulti}, {@code order} as a number,
	 *                    {@code displayoptions} and, optionally,
	 *                    {@code displayvalues}, the default values separated by
	 *                    commas
	 * @return true once they are saved, or false when the write fails and the
	 *         definitions stay as they were
	 */
	static boolean replaceMetakeyOptions(String table, List<Map<String, Object>> metaoptions) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			return QueryExecutionUtility.write(securityDb, connection -> {
				// read before the rows are deleted, for the definitions that do not give theirs
				Map<String, String> presentDefaults = new HashMap<>();
				for (String[] row : QueryExecutionUtility.queryList(connection,
						"SELECT METAKEY, DEFAULTVALUES FROM " + table, QueryExecutionUtility.NO_PARAMETERS,
						rs -> new String[] { rs.getString(1), rs.getString(2) })) {
					presentDefaults.put(row[0], row[1]);
				}

				QueryExecutionUtility.executeUpdate(connection, "DELETE FROM " + table + " WHERE 1=1",
						QueryExecutionUtility.NO_PARAMETERS);
				String insertSql = securityDb.getQueryUtil().createInsertPreparedStatementString(table,
						new String[] { Constants.METAKEY, Constants.SINGLE_MULTI, Constants.DISPLAY_ORDER,
								Constants.DISPLAY_OPTIONS, Constants.DEFAULT_VALUES });
				QueryExecutionUtility.executeBatch(connection, insertSql, metaoptions, (ps, option) -> {
					String metakey = (String) option.get("metakey");
					ps.setString(1, metakey);
					ps.setString(2, (String) option.get("singlemulti"));
					ps.setInt(3, ((Number) option.get("order")).intValue());
					ps.setString(4, (String) option.get("displayoptions"));
					// given values replace the key's, and an empty value clears them
					ps.setString(5, option.containsKey("displayvalues") ? (String) option.get("displayvalues")
							: presentDefaults.get(metakey));
				});
				return true;
			});
		} catch (Exception e) {
			classLogger.error("Failed to save the metadata key definitions in {}", table, e);
		}
		return false;
	}

	/**
	 * Changes the login types stored in another case, or under a provider's alias,
	 * to the provider's label, such as {@code Native} to {@code NATIVE} and
	 * {@code ms} to {@code MICROSOFT}. Each table and column is changed in its own
	 * transaction: one that fails is logged and keeps its values, and the others
	 * are still changed.
	 */
	private static void updateUserTypeEnum() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Map<String, String[]> allValues = new HashMap<>();
		allValues.put("ASSETENGINE", new String[] { "TYPE" });
		allValues.put("CUSTOMGROUPASSIGNMENT", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("ENGINE", new String[] { "CREATEDBYTYPE" });
		allValues.put("ENGINEACCESSREQUEST", new String[] { "REQUEST_TYPE", "APPROVER_TYPE", "SUBMITTED_BY_TYPE" });
		allValues.put("ENGINEPERMISSION", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("GROUPENGINEPERMISSION", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("GROUPMANAGERS", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("ENGINE2ENGINEPERMISSION", new String[] { "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("GROUPINSIGHTPERMISSION", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("GROUPPROJECTPERMISSION", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put("INSIGHTACCESSREQUEST", new String[] { "REQUEST_TYPE", "APPROVER_TYPE", "SUBMITTED_BY_TYPE" });
		allValues.put("PASSWORD_HISTORY", new String[] { "TYPE" });
		allValues.put("PASSWORD_RESET", new String[] { "TYPE" });
		allValues.put("PROJECT", new String[] { "CREATEDBYTYPE", "PORTALPUBLISHEDTYPE", "REACTORSCOMPILEDTYPE" });
		allValues.put("PROJECTACCESSREQUEST", new String[] { "REQUEST_TYPE", "APPROVER_TYPE", "SUBMITTED_BY_TYPE" });
		allValues.put("PROJECTPERMISSION", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });
		allValues.put(SecurityCatalogDependencyUtils.TABLE, new String[] { "TYPE" });
		allValues.put("SESSION_SHARE", new String[] { "TYPE" });
		allValues.put("SMSS_GROUP", new String[] { "TYPE", "USERIDTYPE" });
		allValues.put("SMSS_USER", new String[] { "TYPE" });
		allValues.put("SMSS_USER_ACCESS_KEYS", new String[] { "TYPE" });
		allValues.put("USERINSIGHTPERMISSION", new String[] { "TYPE", "PERMISSIONGRANTEDBYTYPE" });

		// Use the same aliases as request parsing, including the legacy Microsoft
		// prefix.
		Map<String, AuthProvider> providersByKey = AuthProvider.getSocialPropKeysToEnum();

		// repeat for all tables
		for (String tableName : allValues.keySet()) {
			// repeat for all columns
			String[] columns = allValues.get(tableName);
			for (String columnName : columns) {
				// update every table -> column pair, in its own transaction
				String query = "UPDATE " + tableName + " SET " + columnName + "=? WHERE LOWER(" + columnName
						+ ")=? AND " + columnName + "<>?";
				try {
					// One statement per provider key, a lower case name or an alias such as
					// ms: a value equal to the key in any case is set to the label, and a
					// value already equal to the label is skipped
					QueryExecutionUtility.executeBatch(securityDb, query, providersByKey.entrySet(), (ps, entry) -> {
						String label = entry.getValue().getLabel();
						ps.setString(1, label);
						ps.setString(2, entry.getKey());
						ps.setString(3, label);
					});
				} catch (RuntimeException e) {
					throw e;
				} catch (Exception e) {
					classLogger.error("Error updating legacy auth provider label in {}.{}.", tableName, columnName, e);
				}
			}
		}
	}

	/**
	 * Whether an engine with this name exists in the security database. Also true
	 * when ignoreDatabase leaves the name out of security.
	 * 
	 * @param engineName
	 * @return
	 */
	public static boolean containsEngineName(String engineName) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (ignoreDatabase(engineName)) {
			// dont add local master or security db to security db
			return true;
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINENAME", "==", engineName));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Error checking if engine name exists: {}", engineName, e);
		}

		return exists;
	}

	/**
	 * Whether a project with this name exists in the security database.
	 * 
	 * @param projectName
	 * @return
	 */
	public static boolean containsProjectName(String projectName) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTNAME", "==", projectName));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Error checking if project name exists: {}", projectName, e);
		}

		return exists;
	}

	public static boolean containsEngineId(String databaseId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (ignoreDatabase(databaseId)) {
			// dont add local master or security db to security db
			return true;
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINE__ENGINEID", "==", databaseId));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Error checking if engine id exists: {}", databaseId, e);
		}

		return exists;
	}

	public static boolean containsProjectId(String projectId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (ignoreDatabase(projectId)) {
			// dont add local master or security db to security db
			return true;
		}
		// String query = "SELECT ENGINEID FROM ENGINE WHERE ENGINEID='" + appId + "'";
		// IRawSelectWrapper wrapper =
		// WrapperManager.getInstance().getRawWrapper(securityDb,
		// query);

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("PROJECT__PROJECTID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECT__PROJECTID", "==", projectId));
		boolean exists = false;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			exists = wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Error checking if project id exists: {}", projectId, e);
		}

		return exists;
	}

	/**
	 * Refuses the id of a new engine when a project already has it, so an engine
	 * and a project never share an id.
	 *
	 * @param engineId the new engine's id
	 * @throws IllegalArgumentException when a project has the id
	 */
	public static void requireNoProjectWithId(String engineId) {
		if (containsProjectId(engineId)) {
			throw new IllegalArgumentException(
					"A project already has the id " + engineId + ". An engine cannot have the same id as a project.");
		}
	}

	/**
	 * Refuses the id of a new project when an engine already has it, so a project
	 * and an engine never share an id.
	 *
	 * @param projectId the new project's id
	 * @throws IllegalArgumentException when an engine has the id
	 */
	public static void requireNoEngineWithId(String projectId) {
		if (containsEngineId(projectId)) {
			throw new IllegalArgumentException(
					"An engine already has the id " + projectId + ". A project cannot have the same id as an engine.");
		}
	}

	static boolean ignoreDatabase(String databaseId) {
		// dont add default semoss databases to security
		if (SystemDefaultEngines.getDatabaseIgnoreSecurity().contains(databaseId)) {
			return true;
		}
		// engine is an asset
		if (UserAssetUtils.isAssetProject(databaseId)) {
			return true;
		}
		// so that way all those Asset apps do not appear a bunch of times
		String smssFile = InternalUtility.getEngineSmssPath(databaseId) + "";
		File smssF = new File(smssFile);
		if (smssFile != null && smssF.exists() && smssF.isFile()) {
			Properties prop = Utility.loadProperties(smssFile);
			return Boolean.parseBoolean(prop.get(Constants.IS_ASSET_APP) + "");
		}

		return false;
	}

	/**
	 * Get default image for insight
	 * 
	 * @param databaseId
	 * @param insightId
	 * @return
	 */
	public static File getStockImage(String databaseId, String insightId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String imageDir = Utility.getBaseFolder() + "/images/stock/";
		String layout = null;

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("INSIGHT__LAYOUT"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", databaseId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__INSIGHTID", "==", insightId));

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				layout = wrapper.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error retrieving stock image layout for project {} and insight {}.", databaseId,
					insightId, e);
		}

		// if no layout defined, also return the default
		if (layout == null) {
			return new File(imageDir + "color-logo.png");
		}

		if (layout.equalsIgnoreCase("area")) {
			return new File(imageDir + "area.png");
		} else if (layout.equalsIgnoreCase("column")) {
			return new File(imageDir + "bar.png");
		} else if (layout.equalsIgnoreCase("boxwhisker")) {
			return new File(imageDir + "boxwhisker.png");
		} else if (layout.equalsIgnoreCase("bubble")) {
			return new File(imageDir + "bubble.png");
		} else if (layout.equalsIgnoreCase("choropleth")) {
			return new File(imageDir + "choropleth.png");
		} else if (layout.equalsIgnoreCase("cloud")) {
			return new File(imageDir + "cloud.png");
		} else if (layout.equalsIgnoreCase("cluster")) {
			return new File(imageDir + "cluster.png");
		} else if (layout.equalsIgnoreCase("dendrogram")) {
			return new File(imageDir + "dendrogram-echarts.png");
		} else if (layout.equalsIgnoreCase("funnel")) {
			return new File(imageDir + "funnel.png");
		} else if (layout.equalsIgnoreCase("gauge")) {
			return new File(imageDir + "gauge.png");
		} else if (layout.equalsIgnoreCase("graph")) {
			return new File(imageDir + "graph.png");
		} else if (layout.equalsIgnoreCase("grid")) {
			return new File(imageDir + "grid.png");
		} else if (layout.equalsIgnoreCase("heatmap")) {
			return new File(imageDir + "heatmap.png");
		} else if (layout.equalsIgnoreCase("infographic")) {
			return new File(imageDir + "infographic.png");
		} else if (layout.equalsIgnoreCase("line")) {
			return new File(imageDir + "line.png");
		} else if (layout.equalsIgnoreCase("map")) {
			return new File(imageDir + "map.png");
		} else if (layout.equalsIgnoreCase("pack")) {
			return new File(imageDir + "pack.png");
		} else if (layout.equalsIgnoreCase("parallelcoordinates")) {
			return new File(imageDir + "parallel-coordinates.png");
		} else if (layout.equalsIgnoreCase("pie")) {
			return new File(imageDir + "pie.png");
		} else if (layout.equalsIgnoreCase("polar")) {
			return new File(imageDir + "polar-bar.png");
		} else if (layout.equalsIgnoreCase("radar")) {
			return new File(imageDir + "radar.png");
		} else if (layout.equalsIgnoreCase("sankey")) {
			return new File(imageDir + "sankey.png");
		} else if (layout.equalsIgnoreCase("scatter")) {
			return new File(imageDir + "scatter.png");
		} else if (layout.equalsIgnoreCase("scatterplotmatrix")) {
			return new File(imageDir + "scatter-matrix.png");
		} else if (layout.equalsIgnoreCase("singleaxiscluster")) {
			return new File(imageDir + "single-axis.png");
		} else if (layout.equalsIgnoreCase("sunburst")) {
			return new File(imageDir + "sunburst.png");
		} else if (layout.equalsIgnoreCase("text-widget")) {
			return new File(imageDir + "text-widget.png");
		} else if (layout.equalsIgnoreCase("treemap")) {
			return new File(imageDir + "treemap.png");
		} else {
			return new File(imageDir + "color-logo.png");
		}
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Utility methods
	 */

	/**
	 * Keep the rows whose effective permission is one of the given levels. The
	 * effective permission is the better (lower) of the user's own grant and their
	 * groups' grant, the same value the list queries select as {@code permission}.
	 * Built from query struct filters only, so every security database dialect gets
	 * its own SQL.
	 *
	 * A global resource the user holds no grant on counts as read only, as the UI
	 * shows it, when a global column is given.
	 *
	 * @param userPermCol  the user's own grant, such as
	 *                     {@code USER_PERMISSIONS__PERMISSION}
	 * @param groupPermCol the best grant of the user's groups, such as
	 *                     {@code GROUP_PERMISSIONS__PERMISSION}; null when the
	 *                     query has no group grants
	 * @param globalCol    the resource's global flag, such as
	 *                     {@code PROJECT__GLOBAL}; null to leave global resources
	 *                     without a grant out
	 * @param permissions  the levels to keep, as {@link AccessPermissionEnum} ids
	 * @return the filter
	 * @throws IllegalArgumentException when a level is not an
	 *                                  {@link AccessPermissionEnum} id
	 */
	static IQueryFilter getEffectivePermissionFilter(String userPermCol, String groupPermCol, String globalCol,
			Collection<Integer> permissions) {
		List<Integer> levels = new ArrayList<>(permissions);
		for (Integer level : levels) {
			if (level == null || level < AccessPermissionEnum.OWNER.getId()
					|| level > AccessPermissionEnum.READ_ONLY.getId()) {
				throw new IllegalArgumentException(
						"Permission filters take 1 (owner), 2 (edit), or 3 (read only); got " + level);
			}
		}
		// With no group grants in the query, the user's own grant is the
		// effective one
		if (groupPermCol == null) {
			return SimpleQueryFilter.makeColToValFilter(userPermCol, "==", levels, PixelDataType.CONST_INT);
		}

		// the user's own grant decides: it is one of the levels, and no group
		// grant is better
		AndQueryFilter userDecides = new AndQueryFilter();
		userDecides.addFilter(SimpleQueryFilter.makeColToValFilter(userPermCol, "==", levels, PixelDataType.CONST_INT));
		OrQueryFilter noBetterGroup = new OrQueryFilter();
		noBetterGroup
				.addFilter(SimpleQueryFilter.makeColToValFilter(groupPermCol, "==", null, PixelDataType.CONST_INT));
		noBetterGroup.addFilter(SimpleQueryFilter.makeColToColFilter(userPermCol, "<=", groupPermCol));
		userDecides.addFilter(noBetterGroup);

		// a group grant decides: it is one of the levels, and the user's own
		// grant is worse or missing
		AndQueryFilter groupDecides = new AndQueryFilter();
		groupDecides
				.addFilter(SimpleQueryFilter.makeColToValFilter(groupPermCol, "==", levels, PixelDataType.CONST_INT));
		OrQueryFilter noBetterUser = new OrQueryFilter();
		noBetterUser.addFilter(SimpleQueryFilter.makeColToValFilter(userPermCol, "==", null, PixelDataType.CONST_INT));
		noBetterUser.addFilter(SimpleQueryFilter.makeColToColFilter(groupPermCol, "<", userPermCol));
		groupDecides.addFilter(noBetterUser);

		OrQueryFilter effective = new OrQueryFilter();
		effective.addFilter(userDecides);
		effective.addFilter(groupDecides);

		// A global resource with no grant from the user or a group counts as
		// read only
		if (globalCol != null && levels.contains(AccessPermissionEnum.READ_ONLY.getId())) {
			AndQueryFilter globalWithoutGrant = new AndQueryFilter();
			globalWithoutGrant
					.addFilter(SimpleQueryFilter.makeColToValFilter(globalCol, "==", true, PixelDataType.BOOLEAN));
			globalWithoutGrant
					.addFilter(SimpleQueryFilter.makeColToValFilter(userPermCol, "==", null, PixelDataType.CONST_INT));
			globalWithoutGrant
					.addFilter(SimpleQueryFilter.makeColToValFilter(groupPermCol, "==", null, PixelDataType.CONST_INT));
			effective.addFilter(globalWithoutGrant);
		}
		return effective;
	}

	/**
	 * Keep the rows created by any of the given creators. A creator matches only
	 * when both its login id and its login type match, the pairs
	 * {@link User#getUserIdAndType(User)} returns.
	 *
	 * @param createdByCol     the creator's id column, such as
	 *                         {@code PROJECT__CREATEDBY}
	 * @param createdByTypeCol the creator's login type column, such as
	 *                         {@code PROJECT__CREATEDBYTYPE}
	 * @param creators         the creators to keep, as (id, login type) pairs; must
	 *                         not be empty
	 * @return the filter
	 */
	static IQueryFilter getCreatedByFilter(String createdByCol, String createdByTypeCol,
			Collection<Pair<String, String>> creators) {
		if (creators == null || creators.isEmpty()) {
			throw new IllegalArgumentException("A creator filter needs at least one creator");
		}
		OrQueryFilter anyCreator = new OrQueryFilter();
		for (Pair<String, String> creator : creators) {
			AndQueryFilter thisCreator = new AndQueryFilter();
			thisCreator.addFilter(SimpleQueryFilter.makeColToValFilter(createdByCol, "==",
					Utility.inputSQLSanitizer(creator.getValue0())));
			thisCreator.addFilter(SimpleQueryFilter.makeColToValFilter(createdByTypeCol, "==",
					Utility.inputSQLSanitizer(creator.getValue1())));
			anyCreator.addFilter(thisCreator);
		}
		return anyCreator;
	}

	/**
	 * Creator filters for JDBC binding. Pass original values without SQL escaping.
	 */
	static IQueryFilter getPreparedCreatedByFilter(String createdByCol, String createdByTypeCol,
			Collection<Pair<String, String>> creators) {
		if (creators == null || creators.isEmpty()) {
			throw new IllegalArgumentException("A creator filter needs at least one creator");
		}
		OrQueryFilter anyCreator = new OrQueryFilter();
		for (Pair<String, String> creator : creators) {
			AndQueryFilter thisCreator = new AndQueryFilter();
			thisCreator.addFilter(SimpleQueryFilter.makeColToValFilter(createdByCol, "==", creator.getValue0()));
			thisCreator.addFilter(SimpleQueryFilter.makeColToValFilter(createdByTypeCol, "==", creator.getValue1()));
			anyCreator.addFilter(thisCreator);
		}
		return anyCreator;
	}

	/**
	 * Keep the rows that belong to any of the user's logins. A login matches only
	 * when both its id and its login type match, as
	 * {@link User#getUserIdAndType(User)} returns them.
	 *
	 * @param user        the user; their logins come from the session
	 * @param userIdCol   the user id column, such as
	 *                    {@code USERENGINEPREFERENCE__USERID}
	 * @param userTypeCol the login type column, such as
	 *                    {@code USERENGINEPREFERENCE__TYPE}
	 * @return the filter, which matches no rows when the user has no logins
	 */
	static IQueryFilter getUserIdAndTypeFilter(User user, String userIdCol, String userTypeCol) {
		OrQueryFilter anyLogin = new OrQueryFilter();
		if (user != null) {
			for (AuthProvider login : user.getLogins()) {
				AndQueryFilter thisLogin = new AndQueryFilter();
				thisLogin.addFilter(SimpleQueryFilter.makeColToValFilter(userIdCol, "==",
						Utility.inputSQLSanitizer(user.getAccessToken(login).getId())));
				thisLogin.addFilter(SimpleQueryFilter.makeColToValFilter(userTypeCol, "==", login.name()));
				anyLogin.addFilter(thisLogin);
			}
		}
		if (anyLogin.isEmpty()) {
			// No logins must never become an unrestricted query.
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(0, PixelDataType.CONST_INT));
		}
		return anyLogin;
	}

	/**
	 * Keeps the SMSS_USER rows of one login: the account with its id and login
	 * type, or an account with its id and no login type. The first admin's account,
	 * registered with the id alone, stores an empty type until they first sign in,
	 * and holds for their id under any login type until then.
	 *
	 * @param userId   the login's user id
	 * @param userType the login type, such as {@code NATIVE}; null matches the id
	 *                 under any login type
	 * @return the filter
	 */
	static IQueryFilter getLoginAccountFilter(String userId, String userType) {
		SimpleQueryFilter id = SimpleQueryFilter.makeColToValFilter("SMSS_USER__ID", "==", userId);
		if (userType == null) {
			return id;
		}
		OrQueryFilter type = new OrQueryFilter();
		type.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", userType));
		type.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", null, PixelDataType.NULL_VALUE));
		type.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", ""));
		AndQueryFilter account = new AndQueryFilter();
		account.addFilter(id);
		account.addFilter(type);
		return account;
	}

	/**
	 * Reads the email addresses a query selects, without the people who have none,
	 * so a person with no email never stops the email to the others.
	 *
	 * @param securityDb the security database
	 * @param qs         a query whose one selector is {@code SMSS_USER__EMAIL}
	 * @return the emails, in the order of the query; a list the caller may add to
	 */
	static List<String> readUserEmails(IRDBMSEngine securityDb, SelectQueryStruct qs) {
		// flushToListString fails on a null value, so the query leaves out accounts
		// with a null email
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__EMAIL", "!=", null, PixelDataType.NULL_VALUE));
		List<String> emails = QueryExecutionUtility.flushToListString(securityDb, qs);
		// or a blank one, which is no address to write to
		emails.removeIf(ValueUtils::isBlank);
		return emails;
	}

	/**
	 * Keeps the SMSS_USER rows of any of the user's logins, each matched as
	 * {@link #getLoginAccountFilter(String, String)} matches it.
	 *
	 * @param user the user; their logins come from the session
	 * @return the filter, which matches no rows when the user has no logins
	 */
	static IQueryFilter getUserAccountsFilter(User user) {
		OrQueryFilter anyLogin = new OrQueryFilter();
		if (user != null) {
			for (AuthProvider login : user.getLogins()) {
				anyLogin.addFilter(getLoginAccountFilter(user.getAccessToken(login).getId(), login.getLabel()));
			}
		}
		if (anyLogin.isEmpty()) {
			// No logins must never become an unrestricted query.
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(0, PixelDataType.CONST_INT));
		}
		return anyLogin;
	}

	/**
	 * Keep the rows of a person permission table that grant any of the user's
	 * logins now: a row whose id and login type match one of them and that has not
	 * ended.
	 *
	 * @param user            the user; their logins come from the session
	 * @param permissionTable ENGINEPERMISSION, PROJECTPERMISSION or
	 *                        USERINSIGHTPERMISSION
	 * @return the filter, which matches no rows when the user has no logins
	 */
	static IQueryFilter getUserGrantsFilter(User user, String permissionTable) {
		List<Pair<String, String>> logins = new ArrayList<>();
		if (user != null) {
			for (AuthProvider login : user.getLogins()) {
				logins.add(Pair.with(Utility.inputSQLSanitizer(user.getAccessToken(login).getId()), login.getLabel()));
			}
		}
		return getLoginsGrantsFilter(permissionTable, logins);
	}

	/**
	 * Keep the rows of a person permission table that grant any of the given logins
	 * now, each as {@link #getLoginGrantsFilter} keeps them.
	 *
	 * @param permissionTable ENGINEPERMISSION, PROJECTPERMISSION or
	 *                        USERINSIGHTPERMISSION
	 * @param logins          the logins, each its id and its login type; a null
	 *                        type matches the id under any type
	 * @return the filter, which matches no rows when there are no logins
	 */
	static IQueryFilter getLoginsGrantsFilter(String permissionTable, Collection<Pair<String, String>> logins) {
		OrQueryFilter anyLogin = new OrQueryFilter();
		for (Pair<String, String> login : logins) {
			anyLogin.addFilter(getLoginRowsFilter(permissionTable, login.getValue0(), login.getValue1()));
		}
		if (anyLogin.isEmpty()) {
			// No logins must never become an unrestricted query.
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(0, PixelDataType.CONST_INT));
		}
		// The end date is checked once, for the rows of every login
		return leaveOutEndedGrants(permissionTable, anyLogin);
	}

	/**
	 * Reads the level each login holds from rows of a person permission table. A
	 * row is a login's when it has the login's id and its login type; a login given
	 * with no type takes the rows of its id under any type. When several rows are a
	 * login's, the highest level is kept.
	 *
	 * @param logins the logins, each its id and its login type
	 * @param rows   rows of USERID, TYPE and PERMISSION, in that order
	 * @return each login's level id, for the logins with a row
	 * @throws Exception when the rows cannot be read
	 */
	static Map<Pair<String, String>, Integer> readLevelsOfLogins(Collection<Pair<String, String>> logins,
			IRawSelectWrapper rows) throws Exception {
		Map<Pair<String, String>, Integer> levels = new HashMap<>();
		while (rows.hasNext()) {
			Object[] row = rows.next().getValues();
			String rowId = ValueUtils.toStringOrNull(row[0]);
			String rowType = ValueUtils.toStringOrNull(row[1]);
			Integer level = row[2] instanceof Number number ? Integer.valueOf(number.intValue()) : null;
			for (Pair<String, String> login : logins) {
				boolean isLogins = login.getValue0().equals(rowId)
						&& (login.getValue1() == null || login.getValue1().equals(rowType));
				// a lower level id is a higher level
				if (isLogins && (!levels.containsKey(login)
						|| (level != null && (levels.get(login) == null || level < levels.get(login))))) {
					levels.put(login, level);
				}
			}
		}
		return levels;
	}

	/**
	 * Keep the rows of a person permission table that grant one login now: the rows
	 * with its id and its login type that have not ended. With no login type given,
	 * the rows of the id under any type are kept. A row whose end date has passed
	 * is left out from that moment, whether or not {@link ExpiredAccessRemoval} has
	 * removed it yet. A row with no level is kept, so a query that needs a level
	 * checks {@code PERMISSION} itself.
	 *
	 * @param permissionTable ENGINEPERMISSION, PROJECTPERMISSION or
	 *                        USERINSIGHTPERMISSION
	 * @param userId          the login's id
	 * @param userType        the login's type, such as {@code NATIVE}; null matches
	 *                        the id under any type
	 * @return the filter
	 */
	static IQueryFilter getLoginGrantsFilter(String permissionTable, String userId, String userType) {
		return leaveOutEndedGrants(permissionTable, getLoginRowsFilter(permissionTable, userId, userType));
	}

	/**
	 * Narrows a filter on a permission table to the rows that have not ended, by
	 * their {@code ENDDATE}.
	 *
	 * @param permissionTable the permission table the filter is on
	 * @param rows            the filter to narrow
	 * @return a filter for the rows it keeps that have not ended
	 */
	private static IQueryFilter leaveOutEndedGrants(String permissionTable, IQueryFilter rows) {
		AndQueryFilter inEffect = new AndQueryFilter();
		inEffect.addFilter(rows);
		inEffect.addFilter(getUnexpiredFilter(permissionTable + "__ENDDATE"));
		return inEffect;
	}

	/**
	 * Keep every row of a person permission table that is one login's, ended or
	 * not: the rows with its id and its login type.
	 *
	 * @param permissionTable ENGINEPERMISSION, PROJECTPERMISSION or
	 *                        USERINSIGHTPERMISSION
	 * @param userId          the login's id
	 * @param userType        the login's type, such as {@code NATIVE}; null matches
	 *                        the id under any type
	 * @return the filter
	 */
	private static IQueryFilter getLoginRowsFilter(String permissionTable, String userId, String userType) {
		SimpleQueryFilter id = SimpleQueryFilter.makeColToValFilter(permissionTable + "__USERID", "==", userId);
		if (userType == null) {
			return id;
		}
		AndQueryFilter login = new AndQueryFilter();
		login.addFilter(id);
		login.addFilter(SimpleQueryFilter.makeColToValFilter(permissionTable + "__TYPE", "==", userType));
		return login;
	}

	/**
	 * Keep the SMSS_USER logins that hold none of the grants a query over a person
	 * permission table selects, such as the rows of one engine that give a level. A
	 * row grants a login when it has the login's id and its login type and has not
	 * ended, so a person whose access has ended is kept. The login types the grants
	 * hold are read first, so the filter has one subquery for each of them.
	 *
	 * @param securityDb      the security database
	 * @param permissionTable ENGINEPERMISSION, PROJECTPERMISSION or
	 *                        USERINSIGHTPERMISSION
	 * @param grants          makes a new query over the permission table that has
	 *                        the filters picking the grants and no selectors
	 * @return the filter, on SMSS_USER__ID and SMSS_USER__TYPE
	 */
	static IQueryFilter getLoginsWithoutGrantFilter(IRDBMSEngine securityDb, String permissionTable,
			Supplier<SelectQueryStruct> grants) {
		// A row that has ended gives no access, though it stays in the table until
		// ExpiredAccessRemoval removes it
		Supplier<SelectQueryStruct> grantsInEffect = () -> {
			SelectQueryStruct qs = grants.get();
			qs.addExplicitFilter(getUnexpiredFilter(permissionTable + "__ENDDATE"));
			return qs;
		};
		AndQueryFilter noGrant = new AndQueryFilter();
		// A row grants only the login of its type; a row still waiting for its type,
		// as the first admin's do until their first sign in, grants none
		SelectQueryStruct typesQs = grantsInEffect.get();
		typesQs.setDistinct(true);
		typesQs.addSelector(new QueryColumnSelector(permissionTable + "__TYPE"));
		typesQs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(permissionTable + "__TYPE", "!=", null, PixelDataType.NULL_VALUE));
		for (String type : QueryExecutionUtility.flushToListString(securityDb, typesQs)) {
			SelectQueryStruct typed = grantsInEffect.get();
			typed.addSelector(new QueryColumnSelector(permissionTable + "__USERID"));
			typed.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(permissionTable + "__TYPE", "==", type));
			OrQueryFilter otherTypeOrNoGrant = new OrQueryFilter();
			otherTypeOrNoGrant.addFilter(SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "!=", type));
			otherTypeOrNoGrant.addFilter(SimpleQueryFilter.makeColToSubQuery("SMSS_USER__ID", "!=", typed));
			noGrant.addFilter(otherTypeOrNoGrant);
		}
		if (noGrant.isEmpty()) {
			// No grants, so every login holds none
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(1, PixelDataType.CONST_INT));
		}
		return noGrant;
	}

	/**
	 * Save one of the user's preferences on an engine, a project or an insight,
	 * such as FAVORITE or VISIBILITY, for each of their logins. Only that login's
	 * row for that engine, project or insight changes; a login with no row gets
	 * one, with the other preferences left at their defaults.
	 *
	 * @param user             the user
	 * @param preferenceTable  USERENGINEPREFERENCE, USERPROJECTPREFERENCE or
	 *                         USERINSIGHTPREFERENCE
	 * @param keys             the columns that identify the engine, project or
	 *                         insight, with their values, such as ENGINEID, or
	 *                         PROJECTID and INSIGHTID
	 * @param preferenceColumn the preference to save
	 * @param value            the value to save
	 * @throws Exception when the preference cannot be saved
	 */
	static void setUserPreference(User user, String preferenceTable, List<Pair<String, String>> keys,
			String preferenceColumn, boolean value) throws Exception {
		List<Pair<String, String>> logins = User.getUserIdAndType(user);
		StringBuilder keyFilter = new StringBuilder();
		StringBuilder keyColumns = new StringBuilder();
		StringBuilder keyParameters = new StringBuilder();
		// Each key column goes into the update's WHERE clause and into the
		// insert's column and VALUES lists
		for (Pair<String, String> key : keys) {
			keyFilter.append(" AND ").append(key.getValue0()).append("=?");
			keyColumns.append(", ").append(key.getValue0());
			keyParameters.append(",?");
		}
		String update = "UPDATE " + preferenceTable + " SET " + preferenceColumn + "=? WHERE USERID=? AND TYPE=?"
				+ keyFilter;
		String insert = "INSERT INTO " + preferenceTable + " (USERID, TYPE" + keyColumns + ", " + preferenceColumn
				+ ") VALUES (?,?" + keyParameters + ",?)";
		QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
			for (Pair<String, String> login : logins) {
				int updated = QueryExecutionUtility.executeUpdate(connection, update, ps -> {
					int parameterIndex = 1;
					ps.setBoolean(parameterIndex++, value);
					ps.setString(parameterIndex++, login.getValue0());
					ps.setString(parameterIndex++, login.getValue1());
					for (Pair<String, String> key : keys) {
						ps.setString(parameterIndex++, key.getValue1());
					}
				});
				if (updated == 0) {
					QueryExecutionUtility.executeUpdate(connection, insert, ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, login.getValue0());
						ps.setString(parameterIndex++, login.getValue1());
						for (Pair<String, String> key : keys) {
							ps.setString(parameterIndex++, key.getValue1());
						}
						ps.setBoolean(parameterIndex++, value);
					});
				}
			}
			return null;
		});
	}

	/**
	 * The ids of the engines, projects or insights the user has hidden, for a NOT
	 * IN filter. Rows with no VISIBILITY saved are visible.
	 *
	 * @param user            the user; their logins come from the session
	 * @param preferenceTable USERENGINEPREFERENCE, USERPROJECTPREFERENCE or
	 *                        USERINSIGHTPREFERENCE
	 * @param idColumn        ENGINEID, PROJECTID or INSIGHTID
	 * @return the query for the hidden ids
	 */
	static SelectQueryStruct getHiddenIdsQs(User user, String preferenceTable, String idColumn) {
		String prefix = preferenceTable + "__";
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(prefix + idColumn));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(prefix + "VISIBILITY", "==", false, PixelDataType.BOOLEAN));
		qs.addExplicitFilter(getUserIdAndTypeFilter(user, prefix + "USERID", prefix + "TYPE"));
		return qs;
	}

	/**
	 * Read creator filters from reactor input: maps with the creator's login
	 * {@code id} and login {@code type}.
	 *
	 * @param values the input values, each expected to be a map; may be null
	 * @return (id, login type) pairs, in input order; empty without input
	 * @throws IllegalArgumentException when a value is not a map, or lacks an id or
	 *                                  a type
	 */
	public static List<Pair<String, String>> getCreatorPairs(Collection<?> values) {
		List<Pair<String, String>> creators = new ArrayList<>();
		if (values == null) {
			return creators;
		}
		for (Object value : values) {
			Object id = value instanceof Map ? ((Map<?, ?>) value).get("id") : null;
			Object type = value instanceof Map ? ((Map<?, ?>) value).get("type") : null;
			if (id == null || id.toString().trim().isEmpty() || type == null || type.toString().trim().isEmpty()) {
				throw new IllegalArgumentException("Each creator filter must be a map with an \"id\" and a \"type\"");
			}
			creators.add(Pair.with(id.toString().trim(), type.toString().trim()));
		}
		return creators;
	}

	/**
	 * Match active grants to the user's provider groups and custom groups. A group
	 * identity includes both its type and ID; IDs alone are not unique across
	 * providers.
	 *
	 * @param user             the user whose memberships are checked
	 * @param permissionPrefix the group permission table followed by {@code __}
	 */
	static IQueryFilter getUserGroupPermissionFilter(User user, String permissionPrefix) {
		OrQueryFilter memberships = new OrQueryFilter();
		if (user != null) {
			for (AuthProvider login : user.getLogins()) {
				AccessToken token = user.getAccessToken(login);
				Collection<String> customGroups = AdminSecurityGroupUtils.getUserCustomGroups(token);
				// Custom team grants are stored with TYPE CUSTOM
				if (!customGroups.isEmpty()) {
					AndQueryFilter custom = new AndQueryFilter();
					custom.addFilter(SimpleQueryFilter.makeColToValFilter(permissionPrefix + "TYPE", "==", "CUSTOM"));
					custom.addFilter(SimpleQueryFilter.makeColToValFilter(permissionPrefix + "ID", "==", customGroups));
					memberships.addFilter(custom);
				}
				// Provider team grants are stored with the group type the login's token
				// reports
				if (!token.getUserGroups().isEmpty()) {
					AndQueryFilter provider = new AndQueryFilter();
					provider.addFilter(SimpleQueryFilter.makeColToValFilter(permissionPrefix + "TYPE", "==",
							token.getUserGroupType()));
					provider.addFilter(
							SimpleQueryFilter.makeColToValFilter(permissionPrefix + "ID", "==", token.getUserGroups()));
					memberships.addFilter(provider);
				}
			}
		}
		if (memberships.isEmpty()) {
			// An empty membership list must never become an unrestricted query.
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(0, PixelDataType.CONST_INT));
		}
		// Keep only grants that have a level and have not ended
		AndQueryFilter activeGrants = new AndQueryFilter();
		activeGrants.addFilter(memberships);
		activeGrants.addFilter(SimpleQueryFilter.makeColToValFilter(permissionPrefix + "PERMISSION", "!=", null,
				PixelDataType.CONST_INT));
		activeGrants.addFilter(getUnexpiredFilter(permissionPrefix + "ENDDATE"));
		return activeGrants;
	}

	/**
	 * Match unlimited or unexpired permissions/memberships, whose end dates are
	 * stored in UTC.
	 */
	static IQueryFilter getUnexpiredFilter(String endDateColumn) {
		OrQueryFilter active = new OrQueryFilter();
		active.addFilter(
				SimpleQueryFilter.makeColToValFilter(endDateColumn, "==", null, PixelDataType.CONST_TIMESTAMP));
		active.addFilter(SimpleQueryFilter.makeColToValFilter(endDateColumn, ">",
				new SemossDate(Utility.getCurrentZonedDateTimeUTC()), PixelDataType.CONST_TIMESTAMP));
		return active;
	}

	/**
	 * Whether a permission or membership read from its table has ended, by the rule
	 * {@link #getUnexpiredFilter} keeps rows with: its end date is the current time
	 * in UTC or earlier. One with no end date never ends.
	 *
	 * @param endDate an end date as stored, in UTC, or null
	 * @return whether it has ended
	 */
	static boolean hasEnded(Object endDate) {
		OffsetDateTime end = toEndDateInUtc(endDate);
		return end != null && !end.isAfter(OffsetDateTime.now(ZoneOffset.UTC));
	}

	/**
	 * Reads an end date as the moment it stands for, so two of them can be compared
	 * whatever class each was read as.
	 *
	 * @param endDate an end date as stored, in UTC, or null
	 * @return the moment, or null for access that never ends
	 */
	static OffsetDateTime toEndDateInUtc(Object endDate) {
		String iso = PermissionBatchUtils.toIsoUtc(endDate);
		return iso == null ? null : OffsetDateTime.parse(iso);
	}

	/**
	 * The sanitized ids of the teams the user is in across all their logins: each
	 * login's provider teams from its access token plus the custom teams it is
	 * assigned to, for use as query filter values.
	 * 
	 * @param user
	 * @return
	 */
	static Collection<String> getUserGroupFiltersQs(User user) {
		List<String> filters = new ArrayList<String>();
		if (user != null) {
			List<AuthProvider> logins = user.getLogins();
			for (AuthProvider thisLogin : logins) {
				AccessToken accessToken = user.getAccessToken(thisLogin);
				Collection<String> userGroups = new ArrayList<>();
				Collection<String> groups = accessToken.getUserGroups();
				if (!groups.isEmpty()) {
					userGroups.addAll(groups);
				}
				Collection<String> customGroups = AdminSecurityGroupUtils.getUserCustomGroups(accessToken);
				if (!customGroups.isEmpty()) {
					userGroups.addAll(customGroups);
				}
				for (String group : userGroups) {
					filters.add(Utility.inputSQLSanitizer(group));
				}
			}
		}
		return filters;
	}

	////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////

	/**
	 * Returns a list of values given a query with one column/variable.
	 * 
	 * @param qs Query Struct to be executed
	 * @return
	 */
	static List<Map<String, Object>> getSimpleQuery(SelectQueryStruct qs) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<Map<String, Object>> ret = new ArrayList<Map<String, Object>>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow row = wrapper.next();
				String[] headers = row.getHeaders();
				Object[] values = row.getValues();
				Map<String, Object> rowData = new HashMap<String, Object>();
				for (int idx = 0; idx < headers.length; idx++) {
					// if(values[idx] == null) {
					// rowData.put(headers[idx].toLowerCase(), "null");
					// } else {
					rowData.put(headers[idx].toLowerCase(), values[idx]);
					// }
				}
				ret.add(rowData);
			}
		} catch (Exception e) {
			classLogger.error("Error executing simple security query.", e);
		}

		return ret;
	}

	////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////

	/**
	 * Checks that the email is well formed and, for a new user, that no account
	 * uses it yet. Throws IllegalArgumentException when a check fails.
	 * 
	 * @param email
	 * @param isNewUser
	 * @throws Exception
	 */
	public static void validEmail(String email, boolean isNewUser) throws Exception {
		// A local part, @, and a domain with a dot followed by at least two
		// characters, with no spaces and no other @ anywhere
		if (email == null || !email.matches("^[^\\s@]+@[^\\s@]+\\.[^\\s@]{2,}$")) {
			throw new IllegalArgumentException(email + " is not a valid email address. ");
		}
		if (isNewUser && SecurityNativeUserUtils.userEmailExists(email)) {
			throw new IllegalArgumentException("This email already exists. Please login. ");
		}
	}

	/**
	 * Checks that the password is not empty, meets the password requirements, and
	 * is not one of the user's recent passwords. Throws when a check fails.
	 * 
	 * @param userId
	 * @param type
	 * @param password
	 * @throws Exception
	 */
	public static void validPassword(String userId, AuthProvider type, String password) throws Exception {
		if (password == null || password.isEmpty()) {
			throw new IllegalArgumentException("Password cannot be empty. ");
		}
		PasswordRequirements.getInstance().validatePassword(password);
		if (SecurityNativeUserUtils.isPreviousPassword(userId, type, password)) {
			throw new IllegalArgumentException("Cannot reuse old password. ");
		}
	}

	/**
	 * Checks a phone number and strips it to its digits. It may hold only digits,
	 * spaces, dots, parentheses and dashes, and must have 8 to 12 digits; a null or
	 * empty number comes back as is.
	 * 
	 * @param phone
	 * @return
	 * @throws Exception
	 */
	public static String formatPhone(String phone) throws Exception {
		if (phone != null && !phone.isEmpty()) {
			if (!phone.matches("[\\d\\s.()-]+")) {
				throw new IllegalArgumentException("Phone number " + phone + " contains invalid characters. ");
			}
			phone = phone.replaceAll("[^\\d]", "");
			// phone numbers can have at max 12 digits
			if (phone.length() < 8 || phone.length() > 12) {
				throw new IllegalArgumentException(phone + " is not a valid phone number. ");
			}
		}
		return phone;
	}

	/**
	 * Checks that the username is not empty and is not taken yet.
	 * 
	 * @param username
	 * @throws IllegalArgumentException
	 */
	public static void validUsername(String username) throws IllegalArgumentException {
		if (username == null || username.trim().isEmpty()) {
			throw new IllegalArgumentException("Username cannot be empty. ");
		}
		if (SecurityQueryUtils.checkUsernameExist(username)) {
			throw new IllegalArgumentException("Username already exists. ");
		}
	}

	/**
	 * Generate a salt in the format
	 * {@code pbkdf2-sha256$<iterations>$<base64 salt>}
	 *
	 * @return salt
	 */
	public static String generateSalt() {
		byte[] saltBytes = new byte[PBKDF2_SALT_BYTE_LENGTH];
		RANDOM.nextBytes(saltBytes);
		return PBKDF2_SALT_PREFIX + PBKDF2_ITERATIONS + "$" + Base64.getEncoder().encodeToString(saltBytes);
	}

	/**
	 * Create the password hash based on the password and salt provided.
	 *
	 * @param password
	 * @param salt
	 * @return hash
	 */
	public static String hash(String password, String salt) {
		// A salt without the pbkdf2-sha256$ prefix is a BCrypt salt, so the
		// password is hashed with BCrypt and stored BCrypt hashes still verify
		if (isLegacySalt(salt)) {
			return BCrypt.hashpw(password, salt);
		}
		return pbkdf2Hash(password, salt);
	}

	/**
	 * Whether the salt is in the legacy BCrypt format instead of PBKDF2
	 *
	 * @param salt
	 * @return true if legacy
	 */
	public static boolean isLegacySalt(String salt) {
		return salt != null && !salt.startsWith(PBKDF2_SALT_PREFIX);
	}

	/**
	 * Compare a password against a stored hash and salt in constant time
	 *
	 * @param password
	 * @param storedHash
	 * @param storedSalt
	 * @return true if the password matches
	 */
	public static boolean credentialMatches(String password, String storedHash, String storedSalt) {
		if (password == null || storedHash == null || storedSalt == null) {
			return false;
		}
		byte[] computed;
		try {
			computed = hash(password, storedSalt).getBytes(StandardCharsets.UTF_8);
		} catch (Exception e) {
			classLogger.error("Unable to hash the provided credential for comparison.", e);
			return false;
		}
		// MessageDigest.isEqual takes the same time wherever the bytes differ, so
		// response times do not reveal how much of the hash matched
		return MessageDigest.isEqual(storedHash.getBytes(StandardCharsets.UTF_8), computed);
	}

	/**
	 * Run a rehash of the stored credential, skipping it when another thread is
	 * already migrating the same one. Only the migration is guarded, the verify
	 * that precedes it is untouched. Skipping is safe since the credential has
	 * already been verified and the next request retries the migration.
	 *
	 * @param credentialId identifies the credential being migrated
	 * @param migration    the rehash and update to run
	 */
	protected static void runCredentialMigration(String credentialId, Runnable migration) {
		// add returns false when another thread is already migrating this
		// credential
		if (!MIGRATIONS_IN_PROGRESS.add(credentialId)) {
			return;
		}
		try {
			migration.run();
		} finally {
			MIGRATIONS_IN_PROGRESS.remove(credentialId);
		}
	}

	/**
	 * Hash using the iterations and salt recorded in the salt spec
	 *
	 * @param password
	 * @param saltSpec
	 * @return hash
	 */
	private static String pbkdf2Hash(String password, String saltSpec) {
		// The spec is pbkdf2-sha256$<iterations>$<base64 salt>, three parts
		String[] parts = saltSpec.split("\\$");
		if (parts.length != 3) {
			throw new IllegalArgumentException("Stored credential salt is malformed");
		}
		int iterations;
		try {
			iterations = Integer.parseInt(parts[1]);
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException("Stored credential salt has a malformed iteration count", e);
		}
		byte[] saltBytes = Base64.getDecoder().decode(parts[2]);

		PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), saltBytes, iterations, PBKDF2_DERIVED_KEY_LENGTH_BITS);
		try {
			byte[] derived = SecretKeyFactory.getInstance(PBKDF2_ALGORITHM).generateSecret(spec).getEncoded();
			return Base64.getEncoder().encodeToString(derived);
		} catch (NoSuchAlgorithmException | InvalidKeySpecException e) {
			throw new IllegalStateException("Unable to hash the password with " + PBKDF2_ALGORITHM, e);
		} finally {
			// Wipe the copy of the password the key spec holds
			spec.clearPassword();
		}
	}

	/**
	 * Calculate end date of permission
	 * 
	 * @param endDate
	 * @return verifiedEndDate
	 */
	public static Timestamp calculateEndDate(String endDate) {
		// Parse the date with its zone and keep the same instant in UTC, the zone
		// end dates are stored in
		ZonedDateTime zdt = ZonedDateTime.parse(endDate);
		ZonedDateTime gmt = zdt.withZoneSameInstant(ZoneId.of("UTC"));
		return java.sql.Timestamp.valueOf(gmt.toLocalDateTime());
	}

}
