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
package prerna.auth.utils.reactors.admin;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.delete.DeleteSqlInterpreter;
import prerna.query.querystruct.update.UpdateQueryStruct;
import prerna.query.querystruct.update.UpdateSqlInterpreter;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.DatabaseWriteAudit;

public class AdminExecQueryReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminExecQueryReactor.class);

	private static final String REACTOR_NAME = "AdminExecQuery";

	private NounMetadata qStruct = null;

	public AdminExecQueryReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.QUERY_STRUCT.getKey() };
	}

	@Override
	public NounMetadata execute() {
		User user = this.insight.getUser();
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(user);
		if (adminUtils == null) {
			throw new IllegalArgumentException("User must be an admin to perform this function");
		}

		// A query struct set through setQueryStruct is used as is, and otherwise
		// it is read from the inputs
		if (qStruct == null) {
			qStruct = getQueryStruct();
		}

		IDatabaseEngine engine = null;
		AbstractQueryStruct qs = null;

		if (qStruct.getValue() instanceof AbstractQueryStruct) {
			qs = ((AbstractQueryStruct) qStruct.getValue());
			if (qs.getQsType() == AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE
					|| qs.getQsType() == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY) {
				engine = qs.retrieveQueryStructEngine();
				if (engine == null) {
					throw new NullPointerException("No engine passed in to execute the query");
				}
				if (!(engine.getDatabaseType() == IDatabaseEngine.DATABASE_TYPE.RDBMS
						|| IRDFDatabase.isRDFDbType(engine.getDatabaseType()))) {
					throw new IllegalArgumentException("Query update/deletes only works for rdbms/rdf databases");
				}
			} else {
				throw new IllegalArgumentException("Input to admin exec query requires a query struct on an engine");
			}
		} else {
			throw new IllegalArgumentException("Input to exec query requires a query struct");
		}

		// A raw query runs as written, an update query struct becomes an UPDATE,
		// and any other select query struct becomes a DELETE of the rows it
		// filters to
		String query = null;
		if (qs instanceof HardSelectQueryStruct) {
			query = ((HardSelectQueryStruct) qs).getQuery();
		} else if (qs instanceof UpdateQueryStruct) {
			UpdateSqlInterpreter interp = new UpdateSqlInterpreter((UpdateQueryStruct) qs);
			query = interp.composeQuery();
		} else if (qs instanceof SelectQueryStruct) {
			DeleteSqlInterpreter interp = new DeleteSqlInterpreter((SelectQueryStruct) qs);
			query = interp.composeQuery();
		}

		classLogger.info("EXEC QUERY.... {}", query);
		try {
			engine.insertData(query);
		} catch (Exception e) {
			classLogger.error("Unable to execute the admin database query.", e);
			// Recorded as one statement, none of which ran or wrote, so the audit
			// shows the write as rolled back
			DatabaseWriteAudit.recordAsAdmin(this.insight, engine,
					DatabaseWriteAudit.Write.perStatement(REACTOR_NAME, query, 1, 0, 0, e));
			String errorMessage = "An error occurred trying to execute the query in the database";
			if (e.getMessage() != null && !e.getMessage().isEmpty()) {
				errorMessage += ": " + e.getMessage();
			}
			throw new SemossPixelException(NounMetadata.getErrorNounMessage(errorMessage));
		}
		// Recorded as one statement that ran and wrote, so the audit shows it
		// committed
		DatabaseWriteAudit.recordAsAdmin(this.insight, engine,
				DatabaseWriteAudit.Write.perStatement(REACTOR_NAME, query, 1, 1, 1, null));

		return new NounMetadata(true, PixelDataType.BOOLEAN, PixelOperationType.ALTER_DATABASE);
	}

	private NounMetadata getQueryStruct() {
		NounMetadata object = new NounMetadata(null, PixelDataType.QUERY_STRUCT);
		GenRowStruct allNouns = getNounStore().getGenRowStruct(PixelDataType.QUERY_STRUCT.getKey());
		// Without a query struct input a false noun comes back, which execute
		// refuses as not being a query struct
		NounMetadata f = new NounMetadata(false, PixelDataType.BOOLEAN);
		if (allNouns != null) {
			object = allNouns.getNoun(0);
			return object;
		}
		return f;
	}

	public void setQueryStruct(NounMetadata qs) {
		this.qStruct = qs;
	}
}
