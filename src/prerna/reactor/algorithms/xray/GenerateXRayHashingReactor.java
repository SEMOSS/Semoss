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
package prerna.reactor.algorithms.xray;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.ds.r.RSyntaxHelper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.frame.r.AbstractRFrameReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Hashes the values of databases so their columns can be compared for similar
 * content. Writes one tab separated file of hashes per column, or per table
 * when whole rows are compared, in a folder of the insight, the user's assets
 * or a project. Returns the folder, the space, the database ids, and the files
 * with whether each is {@code new} or {@code existing}. A hash file that could
 * not be made is left out and named in a warning. The user needs access to
 * every database.
 */
public class GenerateXRayHashingReactor extends AbstractRFrameReactor {

	public static final String CLASS_NAME = GenerateXRayHashingReactor.class.getName();
	public static final Logger classLogger = LogManager.getLogger(CLASS_NAME);

	public static final String FILES_KEY = "files";
	public static final String STATUS_KEY = "status";
	public static final String DATABASE_IDS_KEY = "databaseIds";

	public static final String ROW_MATCHING = "rowComparison";

	private String folderPath;
	private Map<String, Object> configMap;

	public GenerateXRayHashingReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.DATABASE.getKey(), ReactorKeysEnum.OVERRIDE.getKey(), ReactorKeysEnum.CONFIG.getKey(),
				GenerateXRayMatchingReactor.ROW_MATCHING };
	}

	@Override
	public NounMetadata execute() {
		// init
		init();
		String[] reqPackages = new String[] { "data.table", "textreuse" };
		this.rJavaTranslator.checkPackages(reqPackages);

		// logger + organize keys
		Logger logger = this.getLogger(CLASS_NAME);
		organizeKeys();

		// check if user is logged in
		String space = this.keyValue.get(this.keysToGet[1]);
		// if security enables, you need proper permissions
		// this takes in the insight and does a user check that the user has access to
		// perform the operations
		String baseFolder = AssetUtility.getRootFolderPath(this.insight, space, true);
		File baseF = new File(baseFolder);
		if (!baseF.exists() || !baseF.isDirectory()) {
			baseF.mkdirs();
		}

		// specify the folder from the base
		String folderName = keyValue.get(keysToGet[0]);
		if (folderName == null || folderName.isEmpty()) {
			folderName = "xray_corpus";
		}
		File xrayFolder = Utility.fileInFolder(baseFolder, folderName);
		this.folderPath = xrayFolder.getPath().replace('\\', '/');
		if (!xrayFolder.exists() || !xrayFolder.isDirectory()) {
			xrayFolder.mkdirs();
		}

		// now we want to go through and save all the file details
		List<String> databaseIds = getDatabases();
		for (String dbId : databaseIds) {
			if (!SecurityEngineUtils.userCanViewEngine(this.insight.getUser(), dbId)) {
				throw new IllegalArgumentException(
						"User does not have permission to view this database or database does not exist");
			}
		}

		// see if we are overriding the existing hash or not
		boolean override = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.OVERRIDE.getKey()) + "");
		boolean rowComparison = Boolean.parseBoolean(this.keyValue.get(GenerateXRayMatchingReactor.ROW_MATCHING) + "");

		// get the config map
		this.configMap = getConfig();

		// source the packages and R script
		this.rJavaTranslator.executeEmptyR(RSyntaxHelper.loadPackages(reqPackages) + "; source(\""
				+ Utility.getBaseFolder().replace('\\', '/') + "/R/XRay/encode_instances.R\", local=TRUE);");

		Map<String, Object> returnMap = new HashMap<>();
		returnMap.put(this.keysToGet[0], folderName);
		returnMap.put(this.keysToGet[1], space);
		List<String> fileNames = new ArrayList<>();
		List<String> status = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		returnMap.put(FILES_KEY, fileNames);
		returnMap.put(STATUS_KEY, status);
		returnMap.put(DATABASE_IDS_KEY, databaseIds);

		// go through and write the database
		for (String databaseId : databaseIds) {
			IDatabaseEngine engine = Utility.getDatabase(databaseId);
			Collection<String> pixelSelectors = MasterDatabaseUtility.getSelectorsWithinDatabaseRDBMS(databaseId);

			List<String> selectorFilters = null;
			if (this.configMap != null && this.configMap.containsKey(databaseId)) {
				selectorFilters = (List<String>) this.configMap.get(databaseId);
			}

			if (rowComparison) {
				// need to group each table into a single query
				Map<String, SelectQueryStruct> tableToQs = new HashMap<>();
				for (String selector : pixelSelectors) {
					// see if its part of the filters
					// but if the selectors is empty, it means we include them all
					if (selectorFilters != null && !selectorFilters.isEmpty() && !selectorFilters.contains(selector)) {
						// ignore the selector
						continue;
					}

					// see if the file already exists
					// so if we are not overriding, we can skip this selector
					String tableName = null;
					if (selector.contains("__")) {
						String[] split = selector.split("__");
						tableName = split[0];
					} else {
						tableName = selector;
					}

					SelectQueryStruct qs = null;
					if (tableToQs.containsKey(tableName)) {
						qs = tableToQs.get(tableName);
					} else {
						qs = new SelectQueryStruct();
						tableToQs.put(tableName, qs);
					}
					qs.addSelector(new QueryColumnSelector(selector));
				}

				// now loop through all the QS we have aggregated and write the tables out
				for (String table : tableToQs.keySet()) {
					SelectQueryStruct qs = tableToQs.get(table);
					String outputFileName = databaseId + ";" + table + ";row_comparison.tsv";

					String outputFile = Utility.fileInFolder(this.folderPath, outputFileName).getPath().replace('\\',
							'/');
					if (!override && new File(outputFile).exists()) {
						logger.info("Hash already exists for {}", Utility.cleanLogString(table));

						// add to list of files used
						fileNames.add(outputFileName);
						status.add("existing");
						continue;
					}

					try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
						File f = Utility.fileInFolder(this.folderPath, table + "_base.tsv");
						String randomFrame = Utility.getRandomString(6);
						try {
							// write file
							// no separator so its all concat together
							Utility.writeResultToFile(f.getAbsolutePath(), wrapper, "");
							// read into R
							this.rJavaTranslator.executeEmptyR(
									RSyntaxHelper.getFReadSyntax(randomFrame, f.getAbsolutePath(), "\t"));
							// run the script which also outputs the file
							// we care about the file name since we use that to split to know the source
							logger.info("Generating hash for {}", Utility.cleanLogString(table));
							// an R error is only logged, so a file that is
							// there after the script has to be the new one
							Files.deleteIfExists(new File(outputFile).toPath());
							this.rJavaTranslator.executeEmptyR(
									"encode_instances(" + randomFrame + ", " + RSyntaxHelper.quote(outputFile) + ")");
							if (!new File(outputFile).exists()) {
								throw new IOException("The R script did not write the hash file");
							}
							logger.info("Done generating hash");

							// add to list of files used
							fileNames.add(outputFileName);
							status.add("new");
						} finally {
							if (f.exists()) {
								f.delete();
							}
							this.rJavaTranslator.executeEmptyR("rm(" + randomFrame + ");");
						}
					} catch (Exception e) {
						failedFiles.add(outputFileName);
						classLogger.error("Failed to generate the row hash of table {} in database {}",
								Utility.cleanLogString(table), databaseId, e);
					}
				}
			} else {
				for (String selector : pixelSelectors) {
					// see if its part of the filters
					// but if the selectors is empty, it means we include them all
					if (selectorFilters != null && !selectorFilters.isEmpty() && !selectorFilters.contains(selector)) {
						// ignore the selector
						continue;
					}

					// see if the file already exists
					// so if we are not overriding, we can skip this selector
					String outputFileName = databaseId + ";";
					if (selector.contains("__")) {
						String[] split = selector.split("__");
						outputFileName += split[0] + ";" + split[1];
					} else {
						outputFileName += selector + ";default_node_value";
					}
					outputFileName += ".tsv";
					String outputFile = Utility.fileInFolder(this.folderPath, outputFileName).getPath().replace('\\',
							'/');
					if (!override && new File(outputFile).exists()) {
						logger.info("Hash already exists for {}", Utility.cleanLogString(selector));

						// add to list of files used
						fileNames.add(outputFileName);
						status.add("existing");
						continue;
					}

					logger.info("Querying data for {}", Utility.cleanLogString(selector));
					SelectQueryStruct qs = new SelectQueryStruct();
					qs.addSelector(new QueryColumnSelector(selector));
					try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
						File f = Utility.fileInFolder(this.folderPath, selector + "_base.tsv");
						String randomFrame = Utility.getRandomString(6);
						try {
							// write file
							Utility.writeResultToFile(f.getAbsolutePath(), wrapper, "\t");
							// read into R
							this.rJavaTranslator.executeEmptyR(
									RSyntaxHelper.getFReadSyntax(randomFrame, f.getAbsolutePath(), "\t"));
							// run the script which also outputs the file
							// we care about the file name since we use that to split to know the source
							logger.info("Generating hash for {}", Utility.cleanLogString(selector));
							// an R error is only logged, so a file that is
							// there after the script has to be the new one
							Files.deleteIfExists(new File(outputFile).toPath());
							this.rJavaTranslator.executeEmptyR(
									"encode_instances(" + randomFrame + ", " + RSyntaxHelper.quote(outputFile) + ")");
							if (!new File(outputFile).exists()) {
								throw new IOException("The R script did not write the hash file");
							}
							logger.info("Done generating hash");

							// add to list of files used
							fileNames.add(outputFileName);
							status.add("new");
						} finally {
							if (f.exists()) {
								f.delete();
							}
							this.rJavaTranslator.executeEmptyR("rm(" + randomFrame + ");");
						}
					} catch (Exception e) {
						failedFiles.add(outputFileName);
						classLogger.error("Failed to generate the hash of column {} in database {}",
								Utility.cleanLogString(selector), databaseId, e);
					}
				}
			}
		}

		NounMetadata noun = new NounMetadata(returnMap, PixelDataType.MAP);
		if (failedFiles.isEmpty()) {
			noun.addAdditionalReturn(
					NounMetadata.getSuccessNounMessage("Successfully stored hash files for databases"));
		} else {
			noun.addAdditionalReturn(NounMetadata
					.getWarningNounMessage("Could not make the hash files " + String.join(", ", failedFiles)));
		}
		return noun;
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Grab values from store
	 */

	/**
	 * Reads the ids of the databases to hash from the inputs.
	 *
	 * @return the ids
	 * @throws IllegalArgumentException when the caller gave no database
	 */
	private List<String> getDatabases() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.DATABASE.getKey());
		if (grs == null || grs.isEmpty()) {
			throw new IllegalArgumentException("Must provide the databases to hash");
		}
		return grs.getAllStrValues();
	}

	/**
	 * Reads the columns to hash for each database id, or null when the caller gave
	 * no map, which hashes every column.
	 */
	private Map<String, Object> getConfig() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.CONFIG.getKey());
		if (grs != null && !grs.isEmpty()) {
			NounMetadata value = grs.getNoun(0);
			if (value.getNounType() == PixelDataType.MAP) {
				return (Map<String, Object>) value.getValue();
			}
		}
		return null;
	}

	/*
	 * Getters for other reactors
	 */
	String getFolderPath() {
		return this.folderPath;
	}

	Map<String, Object> getConfigMap() {
		return this.configMap;
	}
}
