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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.InsightFile;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.export.AbstractExportTxtReactor;
import prerna.reactor.export.ToExcelReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class AdminExportUserDatabasePermissionsReactor extends ToExcelReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminExportUserDatabasePermissionsReactor.class);

	private static final String CLASS_NAME = AdminExportUserDatabasePermissionsReactor.class.getName();

	public AdminExportUserDatabasePermissionsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_NAME.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.PASSWORD.getKey(), ReactorKeysEnum.DATABASE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		User user = this.insight.getUser();
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(user);
		if (adminUtils == null) {
			throw new IllegalArgumentException("User must be an admin to perform this function");
		}

		organizeKeys();
		this.logger = getLogger(CLASS_NAME);
		this.includeLogo = false;
		String password = this.keyValue.get(ReactorKeysEnum.PASSWORD.getKey());
		String engineid = this.keyValue.get(ReactorKeysEnum.DATABASE.getKey());
		if (password == null || password.isEmpty()) {
			throw new IllegalArgumentException("Must provide a password to encrypt the file");
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__USERID", "USER_ID"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE", "LOGIN_METHOD"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__USERNAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addSelector(new QueryColumnSelector("SMSS_USER__EMAIL"));
		qs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "ROLE"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "DATABASE_ID"));
		qs.addSelector(new QueryColumnSelector("ENGINE__ENGINENAME", "DATABASE_NAME"));

		// The join on SMSS_USER is by id, so it keeps the logins each grant is for:
		// the login of the grant's login type, every login of the id for a grant
		// with no login type, and no login when the id has none
		qs.addRelation("ENGINEPERMISSION__USERID", "SMSS_USER__ID", "left.join");
		qs.addRelation("ENGINEPERMISSION__PERMISSION", "PERMISSION__ID", "left.join");
		qs.addRelation("ENGINE__ENGINEID", "ENGINEPERMISSION__ENGINEID", "left.join");
		OrQueryFilter grantOfLogin = new OrQueryFilter();
		grantOfLogin.addFilter(SimpleQueryFilter.makeColToColFilter("ENGINEPERMISSION__TYPE", "==", "SMSS_USER__TYPE"));
		grantOfLogin.addFilter(
				SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__TYPE", "==", null, PixelDataType.NULL_VALUE));
		grantOfLogin.addFilter(
				SimpleQueryFilter.makeColToValFilter("SMSS_USER__TYPE", "==", null, PixelDataType.NULL_VALUE));
		qs.addExplicitFilter(grantOfLogin);

		if (engineid != null && !engineid.isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__ENGINEID", "==", engineid));
		}

		IRDBMSEngine database = SystemEngineRegistry.getSecurityDb();
		IRawSelectWrapper iterator = null;
		try {
			iterator = WrapperManager.getInstance().getRawWrapper(database, qs);
			this.task = new BasicIteratorTask(qs, iterator);

			// get a random file name
			String prefixName = this.keyValue.get(ReactorKeysEnum.FILE_NAME.getKey());
			if (prefixName == null || prefixName.isEmpty()) {
				prefixName = "Database_Users";
			}
			String exportName = AbstractExportTxtReactor.getExportFileName(user, prefixName, "xlsx");
			// grab file path to write the file
			this.fileLocation = this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());
			// if the file location is not defined generate a random path and set
			// location so that the front end will download
			if (this.fileLocation == null) {
				String insightFolder = this.insight.getInsightFolder();
				{
					Path p = Paths.get(Utility.normalizePath(insightFolder));
					if (!Files.exists(p)) {
						Files.createDirectories(p);
					}
				}
				this.fileLocation = insightFolder + DIR_SEPARATOR + exportName;
			}

			// store the insight file
			// in the insight so the FE can download it
			// only from the given insight
			String downloadKey = UUID.randomUUID().toString();
			InsightFile insightFile = new InsightFile();
			insightFile.setFilePath(this.fileLocation);
			insightFile.setDeleteOnInsightClose(true);
			insightFile.setFileKey(downloadKey);
			this.insight.addExportFile(downloadKey, insightFile);
			NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
					PixelOperationType.FILE_DOWNLOAD);

			buildTask();
			retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the excel file"));
			return retNoun;
		} catch (Exception e) {
			classLogger.error("Unable to export user database permissions.", e);
			throw new IllegalArgumentException(
					"An error occurred retrieving the users. Message is : " + e.getMessage());
		} finally {
			if (iterator != null) {
				try {
					iterator.close();
				} catch (IOException e) {
					classLogger.error("Unable to export user database permissions.", e);
				}
			}
		}
	}

}
