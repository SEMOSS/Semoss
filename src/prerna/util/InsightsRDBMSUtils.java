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
package prerna.util;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.InsightAdministrator;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

public final class InsightsRDBMSUtils {

	private static final Logger classLogger = LogManager.getLogger(InsightsRDBMSUtils.class);

	private static final String DIR_SEPARATOR = "/";
	private static final String PROJECT_DIRECTORY;
	static {
		PROJECT_DIRECTORY = DIR_SEPARATOR + Constants.PROJECT_FOLDER + DIR_SEPARATOR;
	}

	private InsightsRDBMSUtils() {

	}

	/**
	 * Create and open an empty insights database in the project folder, using the
	 * DEFAULT_INSIGHTS_RDBMS type, or H2 when it is not set.
	 *
	 * @param projectId   the project id
	 * @param projectName the project name
	 * @return the opened insights database
	 * @throws Exception if the database cannot be opened or DEFAULT_INSIGHTS_RDBMS
	 *                   is not a database type
	 */
	public static IRDBMSEngine generateInsightsDatabase(String projectId, String projectName) throws Exception {
		String rdbmsTypeStr = DIHelper.getInstance().getProperty(Constants.DEFAULT_INSIGHTS_RDBMS);
		if (rdbmsTypeStr == null) {
			// default will be h2
			rdbmsTypeStr = "H2_DB";
		}
		RdbmsTypeEnum rdbmsType = RdbmsTypeEnum.getEnumFromStringOrThrow(rdbmsTypeStr);

		Properties insightSmssProp = new Properties();
		/*
		 * This must be either H2 or SQLite
		 */
		insightSmssProp.putAll(getNewInsightDatabaseConnectionPropValues(rdbmsType, projectId, projectName));
		IRDBMSEngine insightEngine = new RDBMSNativeEngine();
		insightEngine.setBasic(true);
		insightEngine.open(insightSmssProp);
		insightEngine.setEngineId(projectId + Constants.RDBMS_INSIGHTS_ENGINE_SUFFIX);

		runInsightCreateTableQueries(insightEngine);
		return insightEngine;
	}

	/**
	 * Create any missing insight tables (QUESTION_ID, INSIGHTMETA, PARAMETER_ID and
	 * UI), then commit. A failure is logged rather than thrown.
	 *
	 * @param insightEngine the insights database
	 */
	public static void runInsightCreateTableQueries(IRDBMSEngine insightEngine) {
		// CREATE TABLE QUESTION_ID (ID VARCHAR(50), QUESTION_NAME VARCHAR(255),
		// QUESTION_PERSPECTIVE VARCHAR(225), QUESTION_LAYOUT VARCHAR(225),
		// QUESTION_ORDER INT, QUESTION_DATA_MAKER VARCHAR(225), QUESTION_MAKEUP CLOB,
		// QUESTION_PROPERTIES CLOB, QUESTION_OWL CLOB, QUESTION_IS_DB_QUERY BOOLEAN,
		// DATA_TABLE_ALIGN VARCHAR(500), QUESTION_PKQL ARRAY)
		AbstractSqlQueryUtil queryUtil = insightEngine.getQueryUtil();
		String[] columns = null;
		String[] types = null;
		final String BOOLEAN_DATATYPE = queryUtil.getBooleanDataTypeName();
		final String CLOB_DATATYPE = queryUtil.getClobDataTypeName();
		final String TIMESTAMP_DATATYPE = queryUtil.getDateWithTimeDataType();

		try {
			if (!queryUtil.tableExists(insightEngine, InsightAdministrator.TABLE_NAME, insightEngine.getDatabase(),
					insightEngine.getSchema())) {
				columns = new String[] { InsightAdministrator.QUESTION_ID_COL, InsightAdministrator.QUESTION_NAME_COL,
						"QUESTION_PERSPECTIVE", "QUESTION_LAYOUT", "QUESTION_ORDER", "QUESTION_DATA_MAKER",
						"QUESTION_MAKEUP", "DATA_TABLE_ALIGN", InsightAdministrator.HIDDEN_INSIGHT_COL,
						InsightAdministrator.CACHEABLE_COL, InsightAdministrator.CACHE_MINUTES_COL,
						InsightAdministrator.CACHE_CRON_COL, InsightAdministrator.CACHED_ON_COL,
						InsightAdministrator.CACHE_ENCRYPT_COL, InsightAdministrator.QUESTION_PKQL_COL,
						InsightAdministrator.SCHEMA_NAME_COL };
				types = new String[] { "VARCHAR(50)", "VARCHAR(255)", "VARCHAR(255)", "VARCHAR(255)", "INT",
						"VARCHAR(255)", CLOB_DATATYPE, "VARCHAR(500)", BOOLEAN_DATATYPE, BOOLEAN_DATATYPE, "INT",
						"VARCHAR(25)", TIMESTAMP_DATATYPE, BOOLEAN_DATATYPE, "VARCHAR ARRAY", "VARCHAR(255)" };
				// H2 2.x needs a typed array; matches what migrated 1.4 files get
				// this is annoying
				// need to adjust if the engine allows array data types
				if (!queryUtil.allowArrayDatatype()) {
					types[types.length - 1] = CLOB_DATATYPE;
				}

				insightEngine.insertData(queryUtil.createTable("QUESTION_ID", columns, types));
			}

			// adding new insight metadata
			if (!queryUtil.tableExists(insightEngine, "INSIGHTMETA", insightEngine.getDatabase(),
					insightEngine.getSchema())) {
				columns = new String[] { "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" };
				types = new String[] { "VARCHAR(255)", "VARCHAR(255)", CLOB_DATATYPE, "INT" };
				insightEngine.insertData(queryUtil.createTable("INSIGHTMETA", columns, types));
			}

		} catch (Exception e) {
			classLogger.error("Failed to create the QUESTION_ID or INSIGHTMETA table for insights database {}: {}",
					insightEngine.getEngineId(), e.getMessage(), e);
		}

		/*
		 * NOTE : THESE TABLES ARE LEGACY!!!!
		 */

		{
			/*
			 * Whenever we are finally done / have removed all our playsheet insights We can
			 * officially delete this portion
			 */

			// CREATE TABLE PARAMETER_ID (PARAMETER_ID VARCHAR(255), PARAMETER_LABEL
			// VARCHAR(255), PARAMETER_TYPE VARCHAR(225), PARAMETER_DEPENDENCY VARCHAR(225),
			// PARAMETER_QUERY VARCHAR(2000), PARAMETER_OPTIONS VARCHAR(2000),
			// PARAMETER_IS_DB_QUERY BOOLEAN, PARAMETER_MULTI_SELECT BOOLEAN,
			// PARAMETER_COMPONENT_FILTER_ID VARCHAR(255), PARAMETER_VIEW_TYPE VARCHAR(255),
			// QUESTION_ID_FK INT)

			try {
				if (!queryUtil.tableExists(insightEngine, "PARAMETER_ID", insightEngine.getDatabase(),
						insightEngine.getSchema())) {
					columns = new String[] { "PARAMETER_ID", "PARAMETER_LABEL", "PARAMETER_TYPE",
							"PARAMETER_DEPENDENCY", "PARAMETER_QUERY", "PARAMETER_OPTIONS", "PARAMETER_IS_DB_QUERY",
							"PARAMETER_MULTI_SELECT", "PARAMETER_COMPONENT_FILTER_ID", "PARAMETER_VIEW_TYPE",
							"QUESTION_ID_FK" };
					types = new String[] { "VARCHAR(255)", "VARCHAR(255)", "VARCHAR(255)", "VARCHAR(255)",
							"VARCHAR(2000)", "VARCHAR(2000)", BOOLEAN_DATATYPE, BOOLEAN_DATATYPE, "VARCHAR(255)",
							"VARCHAR(255)", "INT" };
					insightEngine.insertData(queryUtil.createTable("PARAMETER_ID", columns, types));
				}
			} catch (Exception e) {
				classLogger.error("Failed to create the PARAMETER_ID table for insights database {}: {}",
						insightEngine.getEngineId(), e.getMessage(), e);
			}

			try {
				if (!queryUtil.tableExists(insightEngine, "UI", insightEngine.getDatabase(),
						insightEngine.getSchema())) {
					columns = new String[] { "QUESTION_ID_FK", "UI_DATA" };
					types = new String[] { "INT", CLOB_DATATYPE };
					insightEngine.insertData(queryUtil.createTable("UI", columns, types));
				}
			} catch (Exception e) {
				classLogger.error("Failed to create the UI table for insights database {}: {}",
						insightEngine.getEngineId(), e.getMessage(), e);
			}
		}

		insightEngine.commit();
	}

	/**
	 * Build the connection properties for a new insights database in the project
	 * folder. SQLITE gets a SQLite file, and any other type gets an H2 file.
	 *
	 * @param rdbmsType   the insights database type
	 * @param projectId   the project id
	 * @param projectName the project name
	 * @return the driver, type, credentials, hostname and full connection URL
	 */
	public static final Map<String, Object> getNewInsightDatabaseConnectionPropValues(RdbmsTypeEnum rdbmsType,
			String projectId, String projectName) {
		Map<String, Object> retMap = new HashMap<>();
		retMap.put(Constants.DRIVER, rdbmsType.getDriver());
		retMap.put(Constants.RDBMS_TYPE, rdbmsType.getLabel());
		String baseFolder = DIHelper.getInstance().getProperty(Constants.BASE_FOLDER);
		if (baseFolder.endsWith("/") || baseFolder.endsWith("\\")) {
			baseFolder += Constants.PROJECT_FOLDER + DIR_SEPARATOR;
		} else {
			baseFolder += PROJECT_DIRECTORY;
		}

		String hostname = null;

		if (rdbmsType == RdbmsTypeEnum.SQLITE) {
			// sqlite has no username/password
			// append .sqlite so it looks nicer - realize it is not required
			hostname = baseFolder + SmssUtilities.getUniqueName(projectName, projectId) + DIR_SEPARATOR
					+ "insights_database.sqlite";

			retMap.put(AbstractSqlQueryUtil.USERNAME, "");
			retMap.put(AbstractSqlQueryUtil.PASSWORD, "");
		} else {
			// h2 only has username
			hostname = baseFolder + SmssUtilities.getUniqueName(projectName, projectId) + DIR_SEPARATOR
					+ "insights_database.mv.db";

			retMap.put(AbstractSqlQueryUtil.USERNAME, "sa");
			retMap.put(AbstractSqlQueryUtil.PASSWORD, "");
			retMap.put(AbstractSqlQueryUtil.FORCE_FILE, true);
			retMap.put(AbstractSqlQueryUtil.ADDITIONAL,
					"query_timeout=180000;cache_size=32768");
		}

		// regardless of OS, connection url is always /
		hostname = hostname.replace('\\', '/');
		retMap.put(AbstractSqlQueryUtil.HOSTNAME, hostname);

		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(rdbmsType);
		String connectionUrl = queryUtil.setConnectionDetailsfromMap(retMap);
		retMap.put(AbstractSqlQueryUtil.CONNECTION_URL, connectionUrl);
		return retMap;
	}

	/**
	 * Create and open an empty insights database in a given folder.
	 *
	 * @param projectId      the project id, used for the engine id
	 * @param rdbmsType      the database type, or null for the
	 *                       DEFAULT_INSIGHTS_RDBMS type, or H2 when that is not set
	 * @param folderLocation the folder to hold the database file
	 * @return the opened insights database
	 * @throws Exception if the database cannot be opened or DEFAULT_INSIGHTS_RDBMS
	 *                   is not a database type
	 */
	public static RDBMSNativeEngine generateInsightsDatabase(String projectId, RdbmsTypeEnum rdbmsType,
			String folderLocation) throws Exception {
		if (rdbmsType == null) {
			String rdbmsTypeStr = DIHelper.getInstance().getProperty(Constants.DEFAULT_INSIGHTS_RDBMS);
			if (rdbmsTypeStr == null) {
				// default will be h2
				rdbmsTypeStr = "H2_DB";
			}
			rdbmsType = RdbmsTypeEnum.getEnumFromStringOrThrow(rdbmsTypeStr);
		}

		Properties insightSmssProp = new Properties();
		/*
		 * This must be either H2 or SQLite
		 */
		insightSmssProp.putAll(getNewInsightDatabaseConnectionPropValues(rdbmsType, folderLocation));
		RDBMSNativeEngine insightEngine = new RDBMSNativeEngine();
		insightEngine.setBasic(true);
		insightEngine.open(insightSmssProp);
		insightEngine.setEngineId(projectId + Constants.RDBMS_INSIGHTS_ENGINE_SUFFIX);

		runInsightCreateTableQueries(insightEngine);
		return insightEngine;
	}

	/**
	 * Build the connection properties for a new insights database in a given
	 * folder. SQLITE gets a SQLite file, and any other type gets an H2 file.
	 *
	 * @param rdbmsType      the insights database type
	 * @param folderLocation the folder to hold the database file
	 * @return the driver, type, credentials, hostname and full connection URL
	 */
	public static final Map<String, Object> getNewInsightDatabaseConnectionPropValues(RdbmsTypeEnum rdbmsType,
			String folderLocation) {
		Map<String, Object> retMap = new HashMap<>();
		retMap.put(Constants.DRIVER, rdbmsType.getDriver());
		retMap.put(Constants.RDBMS_TYPE, rdbmsType.getLabel());

		folderLocation = Utility.normalizePath(folderLocation);

		String hostname = null;
		if (rdbmsType == RdbmsTypeEnum.SQLITE) {
			// sqlite has no username/password
			// append .sqlite so it looks nicer - realize it is not required
			hostname = Utility.fileInFolder(folderLocation, "insights_database.sqlite").getPath();

			retMap.put(AbstractSqlQueryUtil.USERNAME, "");
			retMap.put(AbstractSqlQueryUtil.PASSWORD, "");
		} else {
			// h2 only has username
			hostname = Utility.fileInFolder(folderLocation, "insights_database.mv.db").getPath();

			retMap.put(AbstractSqlQueryUtil.USERNAME, "sa");
			retMap.put(AbstractSqlQueryUtil.PASSWORD, "");
			retMap.put(AbstractSqlQueryUtil.FORCE_FILE, true);
			retMap.put(AbstractSqlQueryUtil.ADDITIONAL,
					"query_timeout=180000;cache_size=32768");
		}

		// regardless of OS, connection url is always /
		hostname = hostname.replace('\\', '/');
		retMap.put(AbstractSqlQueryUtil.HOSTNAME, hostname);

		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(rdbmsType);
		String connectionUrl = queryUtil.setConnectionDetailsfromMap(retMap);
		retMap.put(AbstractSqlQueryUtil.CONNECTION_URL, connectionUrl);
		return retMap;
	}

}
