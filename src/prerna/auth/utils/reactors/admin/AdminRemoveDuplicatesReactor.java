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

import java.time.LocalDateTime;

import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

public class AdminRemoveDuplicatesReactor extends AbstractReactor {

	private static final String CLASS_NAME = AdminRemoveDuplicatesReactor.class.getName();

	private static final String DROP_OLD_TABLE = "drop";

	public AdminRemoveDuplicatesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.DATABASE.getKey(), ReactorKeysEnum.TABLE.getKey(),
				DROP_OLD_TABLE };
	}

	@Override
	public NounMetadata execute() {
		User user = this.insight.getUser();
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(user);
		if (adminUtils == null) {
			throw new IllegalArgumentException("User must be an admin to perform this function");
		}

		organizeKeys();
		String appId = this.keyValue.get(this.keysToGet[0]);
		String tableName = this.keyValue.get(this.keysToGet[1]);
		boolean dropTable = Boolean.parseBoolean(this.keyValue.get(this.keysToGet[2]) + "");

		Logger logger = getLogger(CLASS_NAME);
		long start = System.currentTimeMillis();

		IRDBMSEngine app = (IRDBMSEngine) Utility.getDatabase(appId);
		AbstractSqlQueryUtil queryUtil = app.getQueryUtil();
		// The old table's name carries the time, with every character that is
		// not a letter or digit turned into an underscore
		String oldTableName = "OLD_" + tableName + "_" + Utility.getLocalDateTimeUTC(LocalDateTime.now());
		oldTableName = oldTableName.replaceAll("[^A-Za-z0-9]", "_");

		String temp = "TEMP_" + Utility.getRandomString(6);
		temp = temp.replaceAll("[^A-Za-z0-9]", "_");

		// make a new table temp with all the same data
		String query1 = "CREATE TABLE " + temp + " AS SELECT DISTINCT * FROM " + tableName;
		// The original table is renamed out of the way and the copy takes its
		// name; the original is dropped only when drop is true
		String query2 = queryUtil.alterTableName(tableName, oldTableName);
		String query3 = queryUtil.alterTableName(temp, tableName);
		String query4 = queryUtil.dropTable(oldTableName);

		try {
			logger.info("Running query {}", query1);
			app.insertData(query1);
			logger.info("Running query {}", query2);
			app.insertData(query2);
			logger.info("Running query {}", query3);
			app.insertData(query3);
			if (dropTable) {
				logger.info("Running query {}", query4);
				app.insertData(query4);
			}
		} catch (Exception e) {
			logger.error("Unable to remove duplicate rows from the target table.", e);
			throw new IllegalArgumentException(e.getMessage());
		}

		long end = System.currentTimeMillis();
		return new NounMetadata("Time to complete the operation = " + (end - start) + "ms", PixelDataType.CONST_STRING);
	}

}
