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
package prerna.reactor.export;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Arrays;
import java.util.Date;

import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.engine.api.IRDBMSEngine;
import prerna.sablecc2.om.task.ITask;
import prerna.util.ConnectionUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;

/** Binds task rows to the export table and writes them in JDBC batches. */
final class DatabaseExportRows {

	private DatabaseExportRows() {
	}

	static void insertDirect(IRDBMSEngine engine, String table, String[] headers, SemossDataType[] types,
			ITask task, boolean genId, int batchSize, Logger logger) {
		int firstColumn = genId ? 1 : 0;
		Object[] args = new Object[headers.length - firstColumn + 1];
		args[0] = table;
		System.arraycopy(headers, firstColumn, args, 1, args.length - 1);
		Connection connection = null;
		try (PreparedStatement statement = engine.bulkInsertPreparedStatement(args)) {
			connection = statement.getConnection();
			insertBatches(statement, types, task, batchSize, logger);
			if (!connection.getAutoCommit()) {
				connection.commit();
			}
		} catch (Exception e) {
			throw new IllegalArgumentException("Could not load rows into table " + table, e);
		} finally {
			Throwable cleanup = ConnectionUtils.closeConnectionIfPooling(engine, connection);
			if (cleanup != null) {
				logger.warn("Could not release the export connection for table {}", table, cleanup);
			}
		}
	}

	static void insertStaged(IRDBMSEngine targetEngine, String table, String[] headers, SemossDataType[] types,
			ITask task, boolean genId, int batchSize, Logger logger) {
		String[] columns = genId ? Arrays.copyOfRange(headers, 1, headers.length) : headers;
		String sql = targetEngine.getQueryUtil().createInsertPreparedStatementString(table, columns);
		try {
			QueryExecutionUtility.write(targetEngine, connection -> {
				try (PreparedStatement ps = connection.prepareStatement(sql)) {
					insertBatches(ps, types, task, batchSize, logger);
				}
				return null;
			});
		} catch (Exception e) {
			throw new IllegalArgumentException("Could not load rows into table " + table, e);
		}
	}

	private static void insertBatches(PreparedStatement ps, SemossDataType[] types, ITask task, int batchSize,
			Logger logger) throws Exception {
		// keep a batch size so we dont get heapspace
		int count = 0;

		logger.info("Begin inserting new data");
		// we loop through every row of task result
		while (task.hasNext()) {
			Object[] nextRow = task.next().getValues();
			// we need to loop through every value and cast appropriately
			for (int colIndex = 0; colIndex < nextRow.length; colIndex++) {
				SemossDataType type = types[colIndex];
				if (type == SemossDataType.INT) {
					if (nextRow[colIndex] instanceof Number) {
						ps.setInt(colIndex + 1, ((Number) nextRow[colIndex]).intValue());
					} else {
						Integer value = Utility.getInteger(nextRow[colIndex] + "");
						if (value != null) {
							ps.setInt(colIndex + 1, value);
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.INTEGER);
						}
					}
				} else if (type == SemossDataType.DOUBLE) {
					if (nextRow[colIndex] instanceof Number) {
						double d = ((Number) nextRow[colIndex]).doubleValue();
						if (Double.isFinite(d)) {
							ps.setDouble(colIndex + 1, d);
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.DOUBLE);
						}
					} else {
						Double value = Utility.getDouble(nextRow[colIndex] + "");
						if (value != null && Double.isFinite(value)) {
							ps.setDouble(colIndex + 1, value);
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.DOUBLE);
						}
					}
				} else if (type == SemossDataType.DATE) {
					if (nextRow[colIndex] == null) {
						ps.setNull(colIndex + 1, java.sql.Types.DATE);
					} else if (nextRow[colIndex] instanceof SemossDate) {
						Date d = ((SemossDate) nextRow[colIndex]).getDate();
						if (d != null) {
							ps.setDate(colIndex + 1, new java.sql.Date(d.getTime()));
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.DATE);
						}
					} else {
						SemossDate value = SemossDate.genDateObj(nextRow[colIndex] + "");
						if (value != null) {
							ps.setDate(colIndex + 1, new java.sql.Date(value.getDate().getTime()));
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.DATE);
						}
					}
				} else if (type == SemossDataType.TIMESTAMP) {
					if (nextRow[colIndex] == null) {
						ps.setNull(colIndex + 1, java.sql.Types.DATE);
					} else if (nextRow[colIndex] instanceof SemossDate) {
						Date d = ((SemossDate) nextRow[colIndex]).getDate();
						if (d != null) {
							ps.setTimestamp(colIndex + 1, new java.sql.Timestamp(d.getTime()));
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.TIMESTAMP);
						}
					} else {
						SemossDate value = SemossDate.genDateObj(nextRow[colIndex] + "");
						if (value != null) {
							ps.setTimestamp(colIndex + 1, new java.sql.Timestamp(value.getDate().getTime()));
						} else {
							ps.setNull(colIndex + 1, java.sql.Types.TIMESTAMP);
						}
					}
				} else if (type == SemossDataType.BOOLEAN) {
					if (nextRow[colIndex] == null) {
						ps.setNull(colIndex + 1, java.sql.Types.BOOLEAN);
					} else {
						Boolean var = Boolean.parseBoolean(nextRow[colIndex] + "");
						ps.setBoolean(colIndex + 1, var);
					}
				} else {
					if (nextRow[colIndex] == null) {
						ps.setNull(colIndex + 1, java.sql.Types.VARCHAR);
					} else {
						String value = nextRow[colIndex] + "";
						if (value.length() > 800) {
							value = value.substring(0, 796) + "...";
						}
						ps.setString(colIndex + 1, value + "");
					}
				}
			}
			// add it
			ps.addBatch();

			// batch commit based on size
			if (++count % batchSize == 0) {
				logger.info("Executing batch .... row num = {}", count);
				ps.executeBatch();
			}
		}

		// well, we are done looping through now
		logger.info("Executing final batch .... row num = {}", count);
		ps.executeBatch(); // insert any remaining records
	}
}
