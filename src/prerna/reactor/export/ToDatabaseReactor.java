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

import java.io.IOException;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.SqlTransactionException;
import prerna.engine.api.SqlTransactionResult.Outcome;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.reactor.AbstractReactor;
import prerna.reactor.database.upload.rdbms.RdbmsUploadReactorUtility;
import prerna.reactor.task.TaskBuilderReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EngineSyncUtility;
import prerna.util.InternalUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

public class ToDatabaseReactor extends TaskBuilderReactor {

	private static final Logger classLogger = LogManager.getLogger(ToDatabaseReactor.class);

	private static final String CLASS_NAME = ToDatabaseReactor.class.getName();

	private static final String TARGET_DATABASE = "targetDatabase";
	private static final String TARGET_TABLE = "targetTable";
	private static final String INSERT_ID_KEY = "insertId";
	private static final String IGNORE_OWL_KEY = "ignoreOWL";
	private static final String BATCH_SIZE_KEY = "batchSize";

	private String engineId = null;
	private String targetTable = null;
	private boolean override = false;
	private boolean newTable = false;
	private boolean genId = false;
	private boolean ignoreOWL = false;
	private int batchSize = 5_000;

	public ToDatabaseReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.TASK.getKey(), TARGET_DATABASE, TARGET_TABLE,
				ReactorKeysEnum.OVERRIDE.getKey(), INSERT_ID_KEY, IGNORE_OWL_KEY, BATCH_SIZE_KEY };
	}

	@Override
	public NounMetadata execute() {
		try {
			User user = this.insight.getUser();
			// throw error is user doesn't have rights to export data
			if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
				AbstractReactor.throwUserNotExporterError();
			}

			organizeKeys();
			this.task = getTask();

			this.engineId = this.keyValue.get(TARGET_DATABASE);
			if (!SecurityEngineUtils.userCanEditEngine(this.insight.getUser(), this.engineId)) {
				throw new IllegalArgumentException("Database " + this.engineId
						+ " does not exist or user does not have edit access to the database");
			}

			this.targetTable = this.keyValue.get(TARGET_TABLE);
			// clean up the table name
			this.targetTable = Utility.makeAlphaNumeric(this.targetTable);
			this.override = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.OVERRIDE.getKey()) + "");
			// checks if targetTable doesn't exist in the engine
			this.newTable = !MasterDatabaseUtility.getConceptsWithinDatabaseRDBMS(this.engineId)
					.contains(this.targetTable);
			// boolean check if a unique id will be generated
			this.genId = Boolean.parseBoolean(this.keyValue.get(INSERT_ID_KEY) + "");
			this.ignoreOWL = Boolean.parseBoolean(this.keyValue.get(IGNORE_OWL_KEY) + "");

			String batchSizeStr = this.keyValue.get(BATCH_SIZE_KEY);
			if (batchSizeStr != null && !(batchSizeStr = batchSizeStr.trim()).isEmpty()) {
				try {
					this.batchSize = Integer.parseInt(batchSizeStr);
					if (batchSize < 1) {
						throw new IllegalArgumentException("Batch size cannot be less than 1");
					}
				} catch (NumberFormatException e) {
					classLogger.error("Invalid batch size {}", batchSizeStr, e);
					throw new IllegalArgumentException("Invalid batch size value of " + batchSizeStr);
				}
			}

			if (this.newTable && this.override) {
				// you cannot override a table that doesn't exist
				throw new SemossPixelException(new NounMetadata("Table " + this.targetTable
						+ " cannot be found to override. Please enter an existing table name or turn override to false",
						PixelDataType.CONST_STRING));
			}

			buildTask();
		} catch (Exception e) {
			// clean up
			throw e;
		} finally {
			if (this.task != null) {
				try {
					task.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the task exporting to table {} of database {}", this.targetTable,
							this.engineId, e);
				}
			}
		}
		ClusterUtil.pushEngine(getEngineId());
		return new NounMetadata(true, PixelDataType.BOOLEAN, PixelOperationType.FORCE_SAVE_DATA_EXPORT);
	}

	@Override
	protected void buildTask() {
		Logger logger = this.getLogger(CLASS_NAME);

		logger.info("Persisting data into table = {}", this.targetTable);
		logger.info("Replace existing table data = {}", this.override);

		// grab the engine
		IDatabaseEngine targetDatabase = Utility.getDatabase(engineId);
		// only for RDBMS right now
		if (!(targetDatabase instanceof IRDBMSEngine)) {
			throw new SemossPixelException(
					new NounMetadata("Can only persist data to a relational database at the moment",
							PixelDataType.CONST_STRING, PixelOperationType.ERROR));
		}
		IRDBMSEngine targetEngine = (IRDBMSEngine) targetDatabase;
		AbstractSqlQueryUtil queryUtil = targetEngine.getQueryUtil();
		Map<String, String> typeConversionMap = queryUtil.getTypeConversionMap();
		// create prepared statement of all inserts from task
		List<Map<String, Object>> headerInfo = this.task.getHeaderInfo();

		int size = headerInfo.size();
		int targetSize;
		String[] headers;
		SemossDataType[] types = new SemossDataType[size];
		String[] sqlTypes;
		// if we generate an id need to add an id row to schema
		if (this.genId) {
			headers = new String[size + 1];
			sqlTypes = new String[size + 1];
			targetSize = size + 1;
			if (this.override || this.newTable) {
				headers[0] = targetTable + RdbmsUploadReactorUtility.UNIQUE_ROW_ID;
			} else {
				headers[0] = targetTable;
			}
			sqlTypes[0] = "IDENTITY";
			for (int i = 0; i < size; i++) {
				Map<String, Object> hMap = headerInfo.get(i);
				headers[i + 1] = (String) hMap.get("alias");
				types[i] = SemossDataType.convertStringToDataType((String) hMap.get("dataType"));
				sqlTypes[i + 1] = typeConversionMap.get(types[i].toString());
			}
		} else {
			headers = new String[size];
			sqlTypes = new String[size];
			targetSize = size;

			for (int i = 0; i < size; i++) {
				Map<String, Object> hMap = headerInfo.get(i);
				headers[i] = (String) hMap.get("alias");
				types[i] = SemossDataType.convertStringToDataType((String) hMap.get("dataType"));
				sqlTypes[i] = typeConversionMap.get(types[i].toString());
			}
		}

		if (this.override) {
			replaceTable(targetEngine, queryUtil, headers, sqlTypes, types);
		} else if (this.newTable) {
			logger.info("Creating new table ");
			try {
				targetEngine.insertData(queryUtil.createTable(this.targetTable, headers, sqlTypes));
			} catch (Exception e) {
				classLogger.error("Failed to create table {} in database {}", this.targetTable, this.engineId, e);
				throw new SemossPixelException(new NounMetadata(
						"Error occurred trying to create the new table with message = " + e.getMessage(),
						PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}
			logger.info("Finished creating new table");
		} else {
			// # of columns must match
			List<String> cols = MasterDatabaseUtility.getSpecificConceptProperties(targetTable, engineId);
			if (cols.size() != size) {
				throw new SemossPixelException(new NounMetadata(
						"Header size does not match for existing table. Please create a new table or have override=true",
						PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}
		}

		if (!this.override) {
			DatabaseExportRows.insertDirect(targetEngine, this.targetTable, headers, types, this.task, this.genId,
					this.batchSize, logger);
		}

		if (this.ignoreOWL) {
			logger.info("Ignoring any OWL modifications");
		} else {
			// if it is a new table
			// this is easy
			// just add everything
			if (this.override || this.newTable) {
				long start = System.currentTimeMillis();
				logger.info("Start to add the new exisitng concept from the OWL");
				try (WriteOWLEngine owlEngine = targetEngine.getOWLEngineFactory().getWriteOWL()) {
					ClusterUtil.pullOwl(engineId, owlEngine);

					// if we are overwriting the existing value
					// we need to grab the current concept/columns
					// and we need to delete them
					// then do the add new table logic
					if (this.override) {
						long start2 = System.currentTimeMillis();
						logger.info("Need to first remove the exisitng concept from the OWL");
						owlEngine.removeConcept(targetTable);
						long end2 = System.currentTimeMillis();
						logger.info("Finished removing concept from the OWL. Total time = {} seconds",
								(end2 - start2) / 1000);
					}
					// choose the first column as the prim key
					owlEngine.addConcept(targetTable, null, null);
					owlEngine.addProp(targetTable, headers[0], sqlTypes[0]);
					// add all others as properties
					for (int i = 1; i < targetSize; i++) {
						owlEngine.addProp(targetTable, headers[i], sqlTypes[i], null);
					}

					try {
						logger.info("Persisting engine metadata and synchronizing with local master");
						owlEngine.export();
						InternalUtility.synchronizeEngineMetadata(engineId);
						// also push to cloud
						ClusterUtil.pushOwl(engineId, owlEngine);
						EngineSyncUtility.clearEngineCache(this.engineId);
						logger.info("Finished persisting engine metadata and synchronizing with local master");
					} catch (IOException e) {
						classLogger.error("Failed to save and sync the metadata of database {}", this.engineId, e);
					}

				} catch (InterruptedException | IOException e) {
					classLogger.error("Failed to add table {} to the metadata of database {}", this.targetTable,
							this.engineId, e);
				}
				long end = System.currentTimeMillis();
				logger.info("Finished adding concept to the OWL. Total time = {} seconds", (end - start) / 1000);
			}
		}
	}

	/**
	 * Loads a replacement before changing the destination. The final drop and rename
	 * must commit together, so a failed rename leaves the original table in place.
	 */
	private void replaceTable(IRDBMSEngine engine, AbstractSqlQueryUtil sql, String[] headers, String[] sqlTypes,
			SemossDataType[] types) {
		String stagingTable = "SMSSLOAD" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
		boolean removeStaging = false;
		try {
			boolean transactionalDdl = QueryExecutionUtility.read(engine, connection -> {
				var metadata = connection.getMetaData();
				if (!metadata.supportsTransactions()) {
					throw new IllegalArgumentException("This database cannot safely overwrite a table without transactions");
				}
				return metadata.supportsDataDefinitionAndDataManipulationTransactions()
						&& !metadata.dataDefinitionCausesTransactionCommit()
						&& !metadata.dataDefinitionIgnoredInTransactions();
			});
			if (!transactionalDdl && sql.getDbType() != RdbmsTypeEnum.H2_DB) {
				throw new IllegalArgumentException("This database cannot safely replace an existing table. "
						+ "Load the data into a new table instead");
			}
			engine.insertData(sql.createTable(stagingTable, headers, sqlTypes));
			removeStaging = true;
			DatabaseExportRows.insertStaged(engine, stagingTable, headers, types, this.task, this.genId, this.batchSize,
					this.getLogger(CLASS_NAME));

			if (transactionalDdl) {
				engine.executeInTransaction(List.of(sql.dropTable(this.targetTable),
						sql.alterTableName(stagingTable, this.targetTable)), 0, 0);
				removeStaging = false;
			} else {
				replaceRows(engine, sql, stagingTable, headers);
			}
		} catch (SqlTransactionException e) {
			if (e.getResult().getOutcome() == Outcome.UNKNOWN) {
				removeStaging = false;
				throw new IllegalArgumentException("Could not confirm replacement of " + this.targetTable
						+ ". Check the destination and staging table " + stagingTable + " before retrying", e);
			}
			throw new IllegalArgumentException("Could not replace table " + this.targetTable, e);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalArgumentException("Could not replace table " + this.targetTable + ": " + e.getMessage(), e);
		} finally {
			if (removeStaging) {
				try {
					engine.insertData(sql.dropTable(stagingTable));
				} catch (Exception e) {
					classLogger.warn("Could not remove staging table {} from database {}", stagingTable, this.engineId, e);
				}
			}
		}
	}

	/** Retains the existing schema when the database commits DDL separately. */
	private void replaceRows(IRDBMSEngine engine, AbstractSqlQueryUtil sql, String stagingTable, String[] headers)
			throws Exception {
		String destination = quotedKeyword(sql, this.targetTable);
		QueryExecutionUtility.read(engine, connection -> {
			try (var current = connection.createStatement();
					var staged = connection.createStatement();
					var before = current.executeQuery("SELECT * FROM " + destination + " WHERE 1 = 0");
					var after = staged.executeQuery("SELECT * FROM " + stagingTable + " WHERE 1 = 0")) {
				ResultSetMetaData destinationSchema = before.getMetaData();
				if (!sameSchema(destinationSchema, after.getMetaData())) {
					throw new IllegalArgumentException("This database cannot safely replace a table with a different "
							+ "schema. Load the data into a new table instead");
				}
				try (var references = connection.getMetaData().getExportedKeys(destinationSchema.getCatalogName(1),
						destinationSchema.getSchemaName(1), destinationSchema.getTableName(1))) {
					if (references.next()) {
						throw new IllegalArgumentException("Cannot overwrite a table referenced by a foreign key");
					}
				}
			}
			return null;
		});
		String columns = String.join(", ", Arrays.stream(headers, this.genId ? 1 : 0, headers.length)
				.map(column -> quotedKeyword(sql, column)).toList());
		engine.executeInTransaction(List.of("DELETE FROM " + destination,
				"INSERT INTO " + destination + " (" + columns + ") SELECT " + columns + " FROM " + stagingTable), 0, 0);
	}

	private static boolean sameSchema(ResultSetMetaData before, ResultSetMetaData after) throws SQLException {
		int columns = before.getColumnCount();
		if (columns != after.getColumnCount()) {
			return false;
		}
		for (int column = 1; column <= columns; column++) {
			if (!before.getColumnName(column).equals(after.getColumnName(column))
					|| before.getColumnType(column) != after.getColumnType(column)
					|| before.getPrecision(column) != after.getPrecision(column)
					|| before.getScale(column) != after.getScale(column)
					|| before.isNullable(column) != after.isNullable(column)
					|| before.isAutoIncrement(column) != after.isAutoIncrement(column)) {
				return false;
			}
		}
		return true;
	}

	private static String quotedKeyword(AbstractSqlQueryUtil sql, String name) {
		return sql.isSelectorKeyword(name) ? sql.getEscapeKeyword(name) : name;
	}

	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////

	/**
	 * 
	 * @return
	 */
	private String getEngineId() {
		GenRowStruct grs = this.store.getGenRowStruct(TARGET_DATABASE);
		if (grs != null && !grs.isEmpty()) {
			NounMetadata noun = grs.getNoun(0);
			if (noun.getNounType() == PixelDataType.UPLOAD_RETURN_MAP) {
				Map<String, Object> uploadMap = (Map<String, Object>) noun.getValue();
				return uploadMap.get("app_id").toString();
			}
			return noun.getValue().toString();
		}

		List<String> strInput = this.curRow.getAllStrValues();
		if (strInput != null && !strInput.isEmpty()) {
			return strInput.get(0);
		}

		throw new IllegalArgumentException("Must define the engine to persist the data");
	}

}
