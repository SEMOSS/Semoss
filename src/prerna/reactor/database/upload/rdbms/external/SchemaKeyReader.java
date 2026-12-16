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
package prerna.reactor.database.upload.rdbms.external;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.rdbms.BulkSchemaKeys;
import prerna.engine.impl.rdbms.RdbmsConnectionHelper;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * Reads the primary keys of the tables and the foreign keys between them for the
 * external schema reactors.
 * <p>
 * JDBC reads keys one table per call, which is a round trip per table. A
 * database whose query util has queries for them (see
 * {@link AbstractSqlQueryUtil#getBulkPrimaryKeysQuery}) reads the keys of the
 * whole schema in one query each instead; a part that could not be read, and
 * every other database, is read a table at a time.
 * <p>
 * Not thread safe; one is made for each run.
 */
class SchemaKeyReader {

	private static final Logger classLogger = LogManager.getLogger(SchemaKeyReader.class);

	private static final long SLOW_CALL_NANOS = 1_000_000_000L;

	static final String FROM_TABLE_KEY = "fromTable";
	static final String FROM_COL_KEY = "fromCol";
	static final String TO_TABLE_KEY = "toTable";
	static final String TO_COL_KEY = "toCol";

	private final DatabaseMetaData meta;
	private final String catalogFilter;
	private final String schemaFilter;
	private final String columnNameKey;
	private final Collection<String> tableAndViewFilters;
	private final boolean hasFilters;
	private final String databaseLabel;

	private final BulkSchemaKeys bulkKeys;
	private final long bulkNanos;
	private long primaryKeysNanos = 0;
	private long foreignKeysNanos = 0;

	/**
	 * @param connection          the connection to the database
	 * @param meta                the connection's metadata
	 * @param catalogFilter       the catalog the tables are in, or null
	 * @param schemaFilter        the schema the tables are in, or null
	 * @param queryUtil           the database's query util
	 * @param driver              the database type
	 * @param tableAndViewFilters the tables and views asked for; a foreign key is
	 *                            kept only when its table is one, if any are given
	 * @param databaseLabel       names the database in the log
	 */
	SchemaKeyReader(Connection connection, DatabaseMetaData meta, String catalogFilter, String schemaFilter,
			AbstractSqlQueryUtil queryUtil, RdbmsTypeEnum driver, Collection<String> tableAndViewFilters,
			String databaseLabel) {
		this.meta = meta;
		this.catalogFilter = catalogFilter;
		this.schemaFilter = schemaFilter;
		this.columnNameKey = RdbmsConnectionHelper.getColumnKeys(driver)[0];
		this.tableAndViewFilters = tableAndViewFilters;
		this.hasFilters = tableAndViewFilters != null && !tableAndViewFilters.isEmpty();
		this.databaseLabel = Utility.cleanLogString(databaseLabel);

		// a database whose query util has queries for them reads the keys of the whole
		// schema in one query each; the rest are read a table at a time
		long start = System.nanoTime();
		this.bulkKeys = BulkSchemaKeys.read(connection, queryUtil, catalogFilter, schemaFilter);
		this.bulkNanos = System.nanoTime() - start;
		classLogger.info(
				"Timing: bulk key queries took {} ms (primary keys read: {}, foreign keys read: {}) for database {}",
				this.bulkNanos / 1_000_000, this.bulkKeys.hasPrimaryKeys(), this.bulkKeys.hasExportedKeys(),
				this.databaseLabel);
	}

	/**
	 * @return the primary key columns of the table or view
	 */
	List<String> getPrimaryKeys(String tableOrView) {
		long start = System.nanoTime();
		List<String> primaryKeys = new ArrayList<String>();
		if (this.bulkKeys != null && this.bulkKeys.hasPrimaryKeys()) {
			primaryKeys.addAll(this.bulkKeys.getPrimaryKeys(tableOrView));
		} else {
			try (ResultSet keys = this.meta.getPrimaryKeys(this.catalogFilter, this.schemaFilter, tableOrView)) {
				if (keys != null) {
					while (keys.next()) {
						primaryKeys.add(keys.getString(this.columnNameKey));
					}
				}
			} catch (SQLException e) {
				classLogger.error("Failed to retrieve primary keys for {}", Utility.cleanLogString(tableOrView), e);
			}
		}
		long nanos = System.nanoTime() - start;
		this.primaryKeysNanos += nanos;
		logSlowCall("primary keys", tableOrView, nanos);
		return primaryKeys;
	}

	/**
	 * Adds the foreign keys that point to the table. Only for tables, not views.
	 *
	 * @param table the table
	 * @param joins the list to add each join to
	 */
	void addJoins(String table, List<Map<String, String>> joins) {
		long start = System.nanoTime();
		if (this.bulkKeys != null && this.bulkKeys.hasExportedKeys()) {
			for (BulkSchemaKeys.ExportedKey key : this.bulkKeys.getExportedKeys(table)) {
				addJoin(joins, table, key.pkColumn(), key.fkTable(), key.fkColumn());
			}
		} else {
			try (ResultSet relRs = this.meta.getExportedKeys(this.catalogFilter, this.schemaFilter, table)) {
				if (relRs != null) {
					while (relRs.next()) {
						addJoin(joins, table, relRs.getString("PKCOLUMN_NAME"), relRs.getString("FKTABLE_NAME"),
								relRs.getString("FKCOLUMN_NAME"));
					}
				}
			} catch (SQLException e) {
				classLogger.error("Failed to retrieve foreign keys for table {}", Utility.cleanLogString(table), e);
			}
		}
		long nanos = System.nanoTime() - start;
		this.foreignKeysNanos += nanos;
		logSlowCall("foreign keys", table, nanos);
	}

	private void addJoin(List<Map<String, String>> joins, String table, String pkColumn, String fkTable,
			String fkColumn) {
		// add filter check
		if (this.hasFilters && !this.tableAndViewFilters.contains(fkTable)) {
			// we will ignore this table and view!
			return;
		}
		Map<String, String> joinInfo = new HashMap<String, String>();
		joinInfo.put(FROM_TABLE_KEY, table);
		joinInfo.put(FROM_COL_KEY, pkColumn);
		joinInfo.put(TO_TABLE_KEY, fkTable);
		joinInfo.put(TO_COL_KEY, fkColumn);
		joins.add(joinInfo);
	}

	/**
	 * Logs how long the keys took to read
	 *
	 * @param insightLogger the insight's logger, for the user to see
	 */
	void logSummary(Logger insightLogger) {
		long bulkMs = this.bulkNanos / 1_000_000;
		long primaryMs = this.primaryKeysNanos / 1_000_000;
		long foreignMs = this.foreignKeysNanos / 1_000_000;
		insightLogger.info("Timing: read the keys in {} ms (bulk queries {} ms, primary keys {} ms, foreign keys {} ms)",
				bulkMs + primaryMs + foreignMs, bulkMs, primaryMs, foreignMs);
		classLogger.info(
				"Timing: read the keys in {} ms (bulk queries {} ms, primary keys {} ms, foreign keys {} ms) for database {}",
				bulkMs + primaryMs + foreignMs, bulkMs, primaryMs, foreignMs, this.databaseLabel);
	}

	/**
	 * Logs a metadata call that took over a second, so slow tables stand out
	 */
	private void logSlowCall(String what, String table, long nanos) {
		if (nanos >= SLOW_CALL_NANOS) {
			classLogger.info("Timing: slow call, {} for {} took {} ms", what, Utility.cleanLogString(table),
					nanos / 1_000_000);
		}
	}

}
