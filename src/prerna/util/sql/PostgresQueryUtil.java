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
package prerna.util.sql;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.sql.PostgresSqlInterpreter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class PostgresQueryUtil extends AnsiSqlQueryUtil {

	private static final Logger classLogger = LogManager.getLogger(PostgresQueryUtil.class);
	private static final Lock ENHANCE_LOCK = new ReentrantLock();
	private static volatile boolean functionCreated = false;

	PostgresQueryUtil() {
		super();
		setDbType(RdbmsTypeEnum.POSTGRES);
	}

	PostgresQueryUtil(String connectionUrl, String username, String password) {
		super(connectionUrl, username, password);
		setDbType(RdbmsTypeEnum.POSTGRES);
	}

	@Override
	public void enhanceConnection(Connection con) {
		if (functionCreated) {
			return;
		}

		ENHANCE_LOCK.lock();
		try {
			if (functionCreated) {
				return;
			}
			final String functionName = "SMSS_DATEDIFF";
			final String schema = getCurrentSchema(con);

			if (checkIfFunctionExists(con, "SMSS_DATEDIFF", schema)) {
				functionCreated = true;
			} else {
				String datediffSql = """
						CREATE OR REPLACE FUNCTION <functionName>(unit VARCHAR, start_date TIMESTAMP, end_date TIMESTAMP)
						RETURNS INTEGER AS $$
						BEGIN
						  CASE LOWER(unit)
						    WHEN 'day' THEN
						    	RETURN EXTRACT(DAY FROM end_date - start_date)::INTEGER;
						    WHEN 'month' THEN
						    	RETURN (EXTRACT(YEAR FROM AGE(end_date, start_date)) * 12 + EXTRACT(MONTH FROM AGE(end_date, start_date)))::INTEGER;
						    WHEN 'year' THEN
						    	RETURN EXTRACT(YEAR FROM AGE(end_date, start_date))::INTEGER;
						    WHEN 'hour'
						    	THEN RETURN (EXTRACT(EPOCH FROM end_date - start_date) / 3600)::INTEGER;
						    WHEN 'minute'
						    	THEN RETURN (EXTRACT(EPOCH FROM end_date - start_date) / 60)::INTEGER;
						    WHEN 'second'
						    	THEN RETURN EXTRACT(EPOCH FROM end_date - start_date)::INTEGER;
						    ELSE
						    	RAISE EXCEPTION 'Invalid unit: %', unit;
						  END CASE;
						END;
						$$ LANGUAGE plpgsql;
						"""
						.replace("<functionName>", functionName);

				Savepoint sp = null;
				try (Statement stmt = con.createStatement()) {
					if (!con.getAutoCommit()) {
						sp = con.setSavepoint();
					}
					stmt.execute(datediffSql);
					if (!con.getAutoCommit()) {
						con.commit();
					}
					functionCreated = true;
				} catch (Exception e) {
					classLogger.error("Failed to create SMSS_DATEDIFF function in schema '{}'", schema, e);
					if (sp != null) {
						try {
							con.rollback(sp);
							classLogger.info(
									"Rolled back to savepoint after SMSS_DATEDIFF creation failure in schema '{}'",
									schema);
						} catch (Exception e1) {
							classLogger.error(
									"Failed to rollback to savepoint after SMSS_DATEDIFF creation failure in schema '{}'",
									schema, e1);
						}
					} else {
						try {
							if (!con.getAutoCommit()) {
								con.rollback();
								classLogger.info(
										"Rolled back transaction after SMSS_DATEDIFF creation failure in schema '{}'",
										schema);
							}
						} catch (SQLException e1) {
							classLogger.error(
									"Failed to rollback transaction after SMSS_DATEDIFF creation failure in schema '{}'",
									schema, e1);
						}
					}
				}
			}
		} finally {
			ENHANCE_LOCK.unlock();
		}
	}

	/**
	 *
	 * @param con
	 * @param functionName
	 * @return
	 */
	private static boolean checkIfFunctionExists(Connection con, String functionName, String schema) {
		String query = """
				SELECT EXISTS (
				    SELECT 1
				    FROM pg_proc p
				    JOIN pg_namespace n ON p.pronamespace = n.oid
				    WHERE p.proname = ?
				    AND n.nspname = ?
				) AS function_exists
				""";

		try (PreparedStatement stmt = con.prepareStatement(query)) {
			stmt.setString(1, functionName);
			stmt.setString(2, schema);
			try (ResultSet rs = stmt.executeQuery()) {
				if (rs.next()) {
					return rs.getBoolean("function_exists");
				}
			}
		} catch (SQLException e) {
			classLogger.error("Error checking if function '{}' exists in schema '{}'", functionName, schema, e);
		}
		return false;
	}

	/**
	 * 
	 * @param con
	 * @return
	 */
	private static String getCurrentSchema(Connection con) {
		try (PreparedStatement stmt = con.prepareStatement("SHOW search_path")) {
			try (ResultSet rs = stmt.executeQuery()) {
				if (rs.next()) {
					String searchPath = rs.getString(1);
					// strip quotes and whitespace, take the first non-special entry
					for (String part : searchPath.split(",")) {
						String trimmed = part.trim().replace("\"", "");
						if (!trimmed.equals("\"$user\"") && !trimmed.equals("$user") && !trimmed.isEmpty()) {
							return trimmed;
						}
					}
				}
			}
		} catch (SQLException e) {
			classLogger.error("Error resolving current schema from PostgreSQL search_path; defaulting to 'public'", e);
		}
		return "public"; // fallback
	}

	@Override
	public void initTypeConverstionMap() {
		super.initTypeConverstionMap();
		typeConversionMap.put("NUMBER", "FLOAT");
		typeConversionMap.put("FLOAT", "FLOAT");
		typeConversionMap.put("DOUBLE", "FLOAT");
		typeConversionMap.put("VARCHAR(MAX)", "TEXT");
	}

	@Override
	public String setConnectionDetailsfromMap(Map<String, Object> configMap) throws RuntimeException {
		if (configMap == null || configMap.isEmpty()) {
			throw new RuntimeException("Configuration map is null or empty");
		}

		this.connectionUrl = getOptionalStringValue(configMap, AbstractSqlQueryUtil.CONNECTION_URL, null);
		this.hostname = getOptionalStringValue(configMap, AbstractSqlQueryUtil.HOSTNAME, null);
		this.port = getOptionalStringValue(configMap, AbstractSqlQueryUtil.PORT, null);
		this.database = getOptionalStringValue(configMap, AbstractSqlQueryUtil.DATABASE, null);
		this.schema = getOptionalStringValue(configMap, AbstractSqlQueryUtil.SCHEMA, null);
		this.additionalProps = getOptionalStringValue(configMap, AbstractSqlQueryUtil.ADDITIONAL, null);
		this.username = getOptionalStringValue(configMap, AbstractSqlQueryUtil.USERNAME, null);
		this.password = getOptionalStringValue(configMap, AbstractSqlQueryUtil.PASSWORD, null);

		return buildConnectionString();
	}

	@Override
	public String setConnectionDetailsFromSMSS(CaseInsensitiveProperties prop) throws RuntimeException {
		if (prop == null || prop.isEmpty()) {
			throw new RuntimeException("Properties object is null or empty");
		}

		this.connectionUrl = getOptionalStringValue(prop, AbstractSqlQueryUtil.CONNECTION_URL, null);
		this.hostname = getOptionalStringValue(prop, AbstractSqlQueryUtil.HOSTNAME, null);
		this.port = getOptionalStringValue(prop, AbstractSqlQueryUtil.PORT, null);
		this.database = getOptionalStringValue(prop, AbstractSqlQueryUtil.DATABASE, null);
		this.schema = getOptionalStringValue(prop, AbstractSqlQueryUtil.SCHEMA, null);
		this.additionalProps = getOptionalStringValue(prop, AbstractSqlQueryUtil.ADDITIONAL, null);
		this.username = getOptionalStringValue(prop, AbstractSqlQueryUtil.USERNAME, null);
		this.password = getOptionalStringValue(prop, AbstractSqlQueryUtil.PASSWORD, null);

		return buildConnectionString();
	}

	@Override
	public String buildConnectionString() {
		if (this.connectionUrl != null && !this.connectionUrl.isEmpty()) {
			return this.connectionUrl;
		}

		if (this.hostname == null || this.hostname.isEmpty()) {
			throw new RuntimeException("Must pass in a hostname");
		}

		String port = this.port;
		if (port != null && !port.isEmpty()) {
			port = ":" + port;
		} else {
			port = "";
		}

		if (this.database == null || this.database.isEmpty()) {
			throw new RuntimeException("Must pass in database name");
		}

		if (this.schema == null || this.schema.isEmpty()) {
			throw new RuntimeException("Must pass in schema name");
		}

		this.connectionUrl = this.dbType.getUrlPrefix() + "://" + this.hostname + port + "/" + this.database
				+ "?currentSchema=" + this.schema;

		this.connectionUrl = appendAdditionalProps(this.connectionUrl);

		return this.connectionUrl;
	}

	@Override
	public IQueryInterpreter getInterpreter(IDatabaseEngine engine) {
		return new PostgresSqlInterpreter(engine);
	}

	@Override
	public IQueryInterpreter getInterpreter(ITableDataFrame frame) {
		return new PostgresSqlInterpreter(frame);
	}

	@Override
	public String escapeReferencedAlias(String alias) {
		return "\"" + alias + "\"";
	}

	@Override
	public String escapeSubqueryColumnName(String columnReturnedFromSubquery) {
		return "\"" + columnReturnedFromSubquery + "\"";
	}

	@Override
	public String getRegexLikeFunctionSyntax() {
		return "REGEXP_MATCHES";
	}

	@Override
	public void setNullableLargeText(java.sql.PreparedStatement statement, int index, String value)
			throws java.sql.SQLException {
		if (value == null) {
			statement.setNull(index, java.sql.Types.LONGVARCHAR);
		} else {
			statement.setString(index, value);
		}
	}

	@Override
	public void setNullableBinary(java.sql.PreparedStatement statement, int index, byte[] value)
			throws java.sql.SQLException {
		if (value == null) {
			statement.setNull(index, java.sql.Types.BINARY);
		} else {
			statement.setBytes(index, value);
		}
	}

	@Override
	public boolean allowBlobJavaObject() {
		return false;
	}

	@Override
	public void handleInsertionOfBlob(Connection conn, PreparedStatement statement, String object, int index)
			throws SQLException, UnsupportedEncodingException {
		if (object == null) {
			// blob data type name is BYTEA. so, need Types.BINARY here instead of
			// Types.BLOB
			statement.setNull(index, java.sql.Types.BINARY);
		} else {
			statement.setBytes(index, object.getBytes("UTF-8"));
		}
	}

	@Override
	public String getBlobDataTypeName() {
		return "BYTEA";
	}

	@Override
	public String getImageDataTypeName() {
		return "BYTEA";
	}

	@Override
	public String getGroupConcatFunctionSyntax() {
		return "STRING_AGG";
	}

	@Override
	public String processGroupByFunction(String selectExpression, String separator, boolean distinct) {
		if (distinct) {
			return getSqlFunctionSyntax(QueryFunctionHelper.GROUP_CONCAT) + "(DISTINCT " + selectExpression + ", '"
					+ separator + "')";
		} else {
			return getSqlFunctionSyntax(QueryFunctionHelper.GROUP_CONCAT) + "(" + selectExpression + ", '" + separator
					+ "')";
		}
	}

	@Override
	public String buildDateDiffFunctionSyntax(String timeUnit, String dateTimeField1, String dateTimeField2) {
		return "SMSS_DATEDIFF('" + timeUnit + "'," + dateTimeField1 + "," + dateTimeField2 + ")";
	}

	@Override
	public String handleBlobRetrieval(ResultSet result, String key) throws SQLException, IOException {
		byte[] bytes = result.getBytes(key);
		return bytes != null ? new String(bytes) : null;
	}

	@Override
	public String handleBlobRetrieval(ResultSet result, int index) throws SQLException, IOException {
		byte[] bytes = result.getBytes(index);
		return bytes != null ? new String(bytes) : null;
	}

	@Override
	public boolean allowClobJavaObject() {
		return false;
	}

	@Override
	public String getClobDataTypeName() {
		return "TEXT";
	}

	@Override
	public String getDoubleDataTypeName() {
		return "FLOAT";
	}

	@Override
	public boolean allowIfExistsAddConstraint() {
		return false;
	}

	@Override
	public IQueryFilter getPreparedSearchRegexFilter(String columnQs, String searchTerm) {
		return getSearchRegexFilter(columnQs, searchTerm);
	}

	@Override
	public IQueryFilter getSearchRegexFilter(String columnQs, String searchTerm) {
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction(QueryFunctionHelper.LOWER);
		fun.addInnerSelector(new QueryColumnSelector(columnQs));
		NounMetadata lComparison = new NounMetadata(fun, PixelDataType.COLUMN);
		NounMetadata rComparison = new NounMetadata(searchTerm.toLowerCase(), PixelDataType.CONST_STRING);
		SimpleQueryFilter filter = new SimpleQueryFilter(lComparison, "~", rComparison);
		return filter;
	}

	@Override
	public QueryFunctionSelector getBlobToStringFunctionSelector(IQuerySelector innerSelector, String alias) {
		// bytea convert_from to text
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction("CONVERT_FROM"); // Use enum, not string
		fun.addInnerSelector(innerSelector);
		fun.addInnerSelector(new QueryConstantSelector("UTF-8"));
		fun.setDataType("TEXT");
		fun.setAlias(alias);
		return fun;
	}

	@Override
	public QueryFunctionSelector getSearchableBlobToStringFunctionSelector(IQuerySelector innerSelector, String alias) {
		// Unlike CONVERT_FROM, ENCODE(..., 'escape') is defined for any byte
		// sequence, so legacy rows with invalid UTF-8 bytes can't abort the search.
		// Printable ASCII passes through unchanged, so LIKE matching on ordinary
		// search terms still works.
		QueryFunctionSelector fun = new QueryFunctionSelector();
		fun.setFunction("ENCODE");
		fun.addInnerSelector(innerSelector);
		fun.addInnerSelector(new QueryConstantSelector("escape"));
		fun.setDataType("TEXT");
		fun.setAlias(alias);
		return fun;
	}

	@Override
	public String tableExistsQuery(String tableName, String database, String schema) {
		return "select table_name, table_type from information_schema.tables where table_schema='"
				+ schema.toLowerCase() + "' and table_name='" + tableName.toLowerCase() + "'";
	}

	@Override
	public String getAllColumnDetails(String tableName, String database, String schema) {
		return "select column_name, udt_name, character_maximum_length, numeric_precision, numeric_scale from information_schema.columns where table_schema='"
				+ schema.toLowerCase() + "' and table_name='" + tableName.toLowerCase() + "'";
	}

	@Override
	public String columnDetailsQuery(String tableName, String columnName, String database, String schema) {
		return "select column_name, udt_name, character_maximum_length, numeric_precision, numeric_scale from information_schema.columns where table_schema='"
				+ schema.toLowerCase() + "' and table_name='" + tableName.toLowerCase() + "' and column_name='"
				+ columnName + "'";
	}

	@Override
	public String tableConstraintExistsQuery(String constraintName, String tableName, String database, String schema) {
		return "select constraint_name from information_schema.table_constraints where constraint_name = '"
				+ constraintName.toLowerCase() + "' and table_name = '" + tableName.toLowerCase()
				+ "' and table_schema='" + schema.toLowerCase() + "'";
	}

	@Override
	public String referentialConstraintExistsQuery(String constraintName, String database, String schema) {
		return "select constraint_name from information_schema.referential_constraints where constraint_name = '"
				+ constraintName.toLowerCase() + "' and constraint_schema='" + schema.toLowerCase() + "'";
	}

	@Override
	public String getIndexList(String database, String schema) {
		return "select indexname, tablename from pg_indexes where schemaname = " + catalogSchema(schema);
	}

	/**
	 * Reads an index's table and columns from the Postgres catalog, one row per
	 * column in the index's column order. Postgres keeps unquoted names in lower
	 * case, so the names are compared in lower case.
	 */
	@Override
	public String getIndexDetails(String indexName, String tableName, String database, String schema) {
		return "select t.relname as table_name, a.attname as column_name from pg_index ix "
				+ "join pg_class i on i.oid = ix.indexrelid join pg_class t on t.oid = ix.indrelid "
				+ "join pg_namespace n on n.oid = t.relnamespace "
				+ "join pg_attribute a on a.attrelid = t.oid and a.attnum = any(ix.indkey) where n.nspname = "
				+ catalogSchema(schema) + " and lower(i.relname) = '" + indexName.toLowerCase()
				+ "' and lower(t.relname) = '" + tableName.toLowerCase()
				+ "' order by array_position(ix.indkey, a.attnum)";
	}

	/**
	 * The schema a catalog query reads, as a SQL value: the given schema in lower
	 * case, or the connection's current schema when none is given.
	 *
	 * @param schema the schema, or null
	 * @return the SQL value
	 */
	private static String catalogSchema(String schema) {
		return schema == null || schema.isBlank() ? "current_schema()" : "'" + schema.toLowerCase() + "'";
	}

//	@Override
//	public String allIndexForTableQuery(String tableName, String database, String schema) {
//		return "SELECT INDEX_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE TABLE_NAME='" + tableName.toUpperCase() + "';";
//	}

	@Override
	public String alterTableDropColumns(String tableName, Collection<String> columnNames) {
		// should escape keywords
		if (isSelectorKeyword(tableName)) {
			tableName = getEscapeKeyword(tableName);
		}

		StringBuilder alterString = new StringBuilder("ALTER TABLE " + tableName + " DROP COLUMN ");
		int i = 0;
		for (String newColumn : columnNames) {
			if (i > 0) {
				alterString.append(", DROP COLUMN ");
			}

			// should escape keywords
			if (isSelectorKeyword(newColumn)) {
				newColumn = getEscapeKeyword(newColumn);
			}

			alterString.append(newColumn);

			i++;
		}
		alterString.append(";");
		return alterString.toString();
	}

	@Override
	public String modColumnNotNull(String tableName, String columnName, String dataType) {
		if (isSelectorKeyword(tableName)) {
			tableName = getEscapeKeyword(tableName);
		}
		if (isSelectorKeyword(columnName)) {
			columnName = getEscapeKeyword(columnName);
		}
		return "ALTER TABLE " + tableName + " ALTER " + columnName + " TYPE " + dataType + ", ALTER " + columnName
				+ " SET NOT NULL";
	}

	@Override
	/**
	 * Postgres takes ?key=value&key2=value2 - the generated url already has
	 * ?currentSchema=
	 */
	protected String getAdditionalPropsSeparator() {
		return "?";
	}

}
