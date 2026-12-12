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
package prerna.engine.impl.rdbms;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * The primary and foreign keys of every table in a schema, read in one query
 * each, for a database whose query util has them. JDBC reads keys one table per
 * call, which is a round trip per table on a remote warehouse.
 * <p>
 * Each part is read on its own and is null when its query failed, for example
 * when the information schema is not readable, so the caller can fall back to
 * the per-table JDBC calls for it.
 */
public class BulkSchemaKeys {

	private static final Logger classLogger = LogManager.getLogger(BulkSchemaKeys.class);

	/**
	 * A foreign key column, as {@code DatabaseMetaData.getExportedKeys} reports it
	 * for the table the key points to.
	 *
	 * @param pkColumn the referenced column
	 * @param fkTable  the table that holds the foreign key
	 * @param fkColumn the foreign key column
	 */
	public record ExportedKey(String pkColumn, String fkTable, String fkColumn) {
	}

	private final Map<String, List<String>> primaryKeys;
	private final Map<String, List<ExportedKey>> exportedKeys;

	private BulkSchemaKeys(Map<String, List<String>> primaryKeys, Map<String, List<ExportedKey>> exportedKeys) {
		this.primaryKeys = primaryKeys;
		this.exportedKeys = exportedKeys;
	}

	/**
	 * @return true when the primary keys of every table were read
	 */
	public boolean hasPrimaryKeys() {
		return this.primaryKeys != null;
	}

	/**
	 * @return true when the foreign keys of every table were read
	 */
	public boolean hasExportedKeys() {
		return this.exportedKeys != null;
	}

	/**
	 * @return the table's primary key columns; only when {@link #hasPrimaryKeys()}
	 */
	public List<String> getPrimaryKeys(String table) {
		return this.primaryKeys.getOrDefault(table, Collections.emptyList());
	}

	/**
	 * @return the foreign keys that point to the table; only when
	 *         {@link #hasExportedKeys()}
	 */
	public List<ExportedKey> getExportedKeys(String table) {
		return this.exportedKeys.getOrDefault(table, Collections.emptyList());
	}

	/**
	 * Reads the keys of every table in the schema.
	 *
	 * @param conn      a connection to the database
	 * @param queryUtil the database's query util, which has the queries if it has
	 *                  them
	 * @param catalog   the catalog, or null
	 * @param schema    the schema, or null
	 * @return the keys; a part that could not be read, or that the database has no
	 *         query for, is left out, and every part is when the schema is not
	 *         known
	 */
	public static BulkSchemaKeys read(Connection conn, AbstractSqlQueryUtil queryUtil, String catalog,
			String schema) {
		if (schema == null || schema.isEmpty()) {
			return new BulkSchemaKeys(null, null);
		}

		Map<String, List<String>> primaryKeys = null;
		String primaryKeysSql = queryUtil.getBulkPrimaryKeysQuery(catalog);
		if (primaryKeysSql != null) {
			try {
				primaryKeys = readPrimaryKeys(conn, primaryKeysSql, schema);
			} catch (SQLException e) {
				classLogger.warn("Failed to read the primary keys of the schema in one query, so reading them a table at a time", e);
			}
		}

		Map<String, List<ExportedKey>> exportedKeys = null;
		String exportedKeysSql = queryUtil.getBulkExportedKeysQuery(catalog);
		if (exportedKeysSql != null) {
			try {
				exportedKeys = readExportedKeys(conn, exportedKeysSql, schema);
			} catch (SQLException e) {
				classLogger.warn("Failed to read the foreign keys of the schema in one query, so reading them a table at a time", e);
			}
		}
		return new BulkSchemaKeys(primaryKeys, exportedKeys);
	}

	private static Map<String, List<String>> readPrimaryKeys(Connection conn, String sql, String schema)
			throws SQLException {
		Map<String, List<String>> keys = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
		try (PreparedStatement stmt = conn.prepareStatement(sql)) {
			stmt.setString(1, schema);
			try (ResultSet rs = stmt.executeQuery()) {
				while (rs.next()) {
					keys.computeIfAbsent(rs.getString(1), k -> new ArrayList<>()).add(rs.getString(2));
				}
			}
		}
		return keys;
	}

	private static Map<String, List<ExportedKey>> readExportedKeys(Connection conn, String sql, String schema)
			throws SQLException {
		Map<String, List<ExportedKey>> keys = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
		try (PreparedStatement stmt = conn.prepareStatement(sql)) {
			stmt.setString(1, schema);
			try (ResultSet rs = stmt.executeQuery()) {
				while (rs.next()) {
					keys.computeIfAbsent(rs.getString(1), k -> new ArrayList<>())
							.add(new ExportedKey(rs.getString(2), rs.getString(3), rs.getString(4)));
				}
			}
		}
		return keys;
	}

}
