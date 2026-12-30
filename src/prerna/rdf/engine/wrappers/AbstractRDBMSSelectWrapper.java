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
package prerna.rdf.engine.wrappers;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.rdf.util.SQLQueryParser;
import prerna.util.ConnectionUtils;

/**
 * Runs a SQL query and moves through its rows, for the wrappers that return the
 * rows as statements. It names the columns, reads their values, and gives the
 * connection back when the rows are read.
 */
public abstract class AbstractRDBMSSelectWrapper extends AbstractWrapper {

	private static final Logger classLogger = LogManager.getLogger(AbstractRDBMSSelectWrapper.class);

	/** The JDBC type of each column. */
	protected int[] columnTypes = null;

	// the position in the result that each value is read from
	private int[] columnIndexes = null;

	private Connection connectionToClose = null;
	private Statement stmt = null;
	private ResultSet rs = null;
	private boolean closed = true;

	/**
	 * Runs the query through the engine and reads the columns of its result. The
	 * wrapper is left closed when either fails.
	 *
	 * @throws Exception if the query cannot run or its columns cannot be read
	 */
	@Override
	public void execute() throws Exception {
		// a wrapper that runs again first gives back the result of its earlier run
		close();
		Map<?, ?> result = runQuery(Map.class);
		this.stmt = (Statement) result.get(IRDBMSEngine.STATEMENT_OBJECT);
		this.rs = (ResultSet) result.get(IRDBMSEngine.RESULTSET_OBJECT);
		this.connectionToClose = findConnectionToClose(result);
		this.closed = false;
		try {
			readColumns();
		} catch (SQLException | RuntimeException e) {
			close();
			throw e;
		}
	}

	/**
	 * Finds the connection that this wrapper has to close. A connection from a pool
	 * goes back to it, and the one connection that the engine keeps open stays
	 * open.
	 *
	 * @param result what the engine returned for the query
	 * @return the connection, or null when the engine keeps it
	 */
	private static Connection findConnectionToClose(Map<?, ?> result) {
		Connection ownConnection = (Connection) result.get(IRDBMSEngine.CONNECTION_OBJECT);
		// the connection of the engine is closed only when the engine has a pool, which
		// then gets it back
		if (ownConnection == null && result.get(IRDBMSEngine.DATASOURCE_POOLING_OBJECT) != null) {
			return (Connection) result.get(IRDBMSEngine.ENGINE_CONNECTION_OBJECT);
		}
		return ownConnection;
	}

	/**
	 * Reads the names and types of the columns, and finds the position that each
	 * value is read from.
	 *
	 * @throws SQLException if the columns cannot be read
	 */
	private void readColumns() throws SQLException {
		// the parser only reads a query that starts with an upper case SELECT
		Map<String, Map<String, String>> tableAliases = null;
		if (this.query.startsWith("SELECT")) {
			tableAliases = new SQLQueryParser(this.query).getReturnVarsFromQuery(this.query);
		}

		ResultSetMetaData metadata = this.rs.getMetaData();
		this.numColumns = metadata.getColumnCount();
		this.rawHeaders = new String[this.numColumns];
		this.headers = new String[this.numColumns];
		this.columnTypes = new int[this.numColumns];
		this.columnIndexes = new int[this.numColumns];
		// JDBC counts the columns from 1 and the arrays start at 0
		for (int i = 0; i < this.numColumns; i++) {
			String column = metadata.getColumnName(i + 1);
			this.rawHeaders[i] = column;
			this.headers[i] = findAlias(tableAliases, metadata.getTableName(i + 1), column);
			this.columnTypes[i] = metadata.getColumnType(i + 1);
		}
		// a subclass can change the names here, so the positions are looked up after it
		nameColumns();
		for (int i = 0; i < this.numColumns; i++) {
			this.columnIndexes[i] = findColumnIndex(i);
		}
	}

	/**
	 * Finds the name that the query gives a column.
	 *
	 * @param tableAliases the names in the query, as table to alias to column, or
	 *                     null when the query was not parsed
	 * @param table        the table of the column
	 * @param column       the name of the column
	 * @return the alias, or the name of the column when it has none
	 */
	private static String findAlias(Map<String, Map<String, String>> tableAliases, String table, String column) {
		if (tableAliases != null) {
			for (Map.Entry<String, Map<String, String>> tableEntry : tableAliases.entrySet()) {
				if (tableEntry.getKey().equalsIgnoreCase(table)) {
					for (Map.Entry<String, String> aliasEntry : tableEntry.getValue().entrySet()) {
						if (aliasEntry.getValue().equalsIgnoreCase(column)) {
							return aliasEntry.getKey();
						}
					}
				}
			}
		}
		return column;
	}

	/**
	 * Changes the names that were read for the columns. The names stay as they are
	 * unless a subclass needs other ones.
	 */
	protected void nameColumns() {
		// the names are used as they were read
	}

	/**
	 * Finds the position that a column's value is read from. Two columns with the
	 * same name both have the value of the first one.
	 *
	 * @param column the column, starting at 0
	 * @return the position in the JDBC result, starting at 1
	 */
	private int findColumnIndex(int column) {
		String name = this.headers[column];
		if (name != null && !name.isEmpty()) {
			// the name can be one that a subclass made or that was read from the query, so
			// the result may not have it
			try {
				return this.rs.findColumn(name);
			} catch (SQLException e) {
				classLogger.debug("The result has no column named {}, so it is read by its position", name, e);
			}
		}
		return column + 1;
	}

	/**
	 * Moves to the next row of the result and closes the result after the last one.
	 *
	 * @return true if there is a row
	 */
	protected boolean moveToNextRow() {
		if (this.closed) {
			return false;
		}
		try {
			if (this.rs.next()) {
				return true;
			}
		} catch (SQLException e) {
			throw failedToReadRow(e);
		}
		close();
		return false;
	}

	/**
	 * Reads a value of the current row.
	 *
	 * @param column the column, starting at 0
	 * @return the value, or null when the row has none
	 */
	protected Object getValue(int column) {
		try {
			return this.rs.getObject(this.columnIndexes[column]);
		} catch (SQLException e) {
			throw failedToReadRow(e);
		}
	}

	/**
	 * Closes this wrapper after a row could not be read, and creates the exception
	 * to throw. The end of the rows and a failure are different, so a failure is
	 * never reported as "no more rows".
	 *
	 * @param e the failure
	 * @return the exception, with the failure as its cause
	 */
	private IllegalArgumentException failedToReadRow(SQLException e) {
		close();
		return new IllegalArgumentException(
				"Error occurred grabbing next row for query. Detailed message = " + e.getMessage(), e);
	}

	/**
	 * Closes the result, and its connection unless the engine keeps it. Closing a
	 * closed wrapper does nothing.
	 */
	@Override
	public void close() {
		if (!this.closed) {
			this.closed = true;
			ConnectionUtils.closeAllConnections(this.connectionToClose, this.stmt, this.rs);
		}
	}

}
