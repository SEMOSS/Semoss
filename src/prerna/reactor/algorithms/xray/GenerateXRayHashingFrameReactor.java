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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.r.RSyntaxHelper;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.reactor.frame.r.AbstractRFrameReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Hashes the values of frames so their columns can be compared for similar
 * content. Writes one tab separated file of hashes per column, or per table
 * when whole rows are compared, in a folder of the insight, the user's assets
 * or a project. Returns the folder, the space, the frame names, and the files
 * with whether each is {@code new} or {@code existing}. A hash file that could
 * not be made is left out and named in a warning.
 */
public class GenerateXRayHashingFrameReactor extends AbstractRFrameReactor {

	public static final String CLASS_NAME = GenerateXRayHashingFrameReactor.class.getName();
	public static final Logger classLogger = LogManager.getLogger(CLASS_NAME);

	public static final String FILES_KEY = "files";
	public static final String STATUS_KEY = "status";
	public static final String FRAME_NAMES_KEY = "frameNames";

	public static final String ROW_MATCHING = "rowComparison";

	private String folderPath;
	private Map<String, Object> configMap;

	public GenerateXRayHashingFrameReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.FRAME.getKey(), ReactorKeysEnum.OVERRIDE.getKey(), ReactorKeysEnum.CONFIG.getKey(),
				GenerateXRayMatchingReactor.ROW_MATCHING };
	}

	@Override
	public NounMetadata execute() {
		init();
		String[] reqPackages = new String[] { "data.table", "textreuse" };
		this.rJavaTranslator.checkPackages(reqPackages);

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
		String folderName = Utility.normalizePath(keyValue.get(keysToGet[0]));
		if (folderName == null || folderName.isEmpty()) {
			folderName = "xray_corpus";
		}
		File xrayFolder = Utility.fileInFolder(baseFolder, folderName);
		this.folderPath = xrayFolder.getPath().replace('\\', '/');
		if (!xrayFolder.exists() || !xrayFolder.isDirectory()) {
			xrayFolder.mkdirs();
		}

		// see if we are overriding the existing hash or not
		boolean override = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.OVERRIDE.getKey()) + "");
		boolean rowComparison = Boolean.parseBoolean(this.keyValue.get(GenerateXRayMatchingReactor.ROW_MATCHING) + "");

		List<Object> frames = getFrames();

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
		List<String> frameNames = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		returnMap.put(FILES_KEY, fileNames);
		returnMap.put(STATUS_KEY, status);
		returnMap.put(FRAME_NAMES_KEY, frameNames);

		// go through and write the database
		for (Object frameObj : frames) {
			ITableDataFrame frame = (ITableDataFrame) frameObj;
			frameNames.add(frame.getName());

			List<String> selectorFilters = null;
			if (this.configMap != null && this.configMap.containsKey(frame.getName())) {
				selectorFilters = (List<String>) this.configMap.get(frame.getName());
			}

			List<String> allSelectors = frame.getMetaData().getFrameSelectors();
			if (selectorFilters != null && !selectorFilters.isEmpty()) {
				allSelectors.retainAll(selectorFilters);
			}

			if (rowComparison) {
				row(allSelectors, override, frame, status, fileNames, failedFiles);
			} else {
				nonRow(allSelectors, override, frame, status, fileNames, failedFiles);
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

	/**
	 * Writes one hash file per table, which compares whole rows. The columns of a
	 * table are read together and joined to one text per row.
	 *
	 * @param selectors   the columns, as {@code Table__Column}
	 * @param override    whether a hash file that is already there is made again
	 * @param frame       the frame to read
	 * @param status      gets {@code new} or {@code existing} for each hash file
	 * @param fileNames   gets the name of each hash file
	 * @param failedFiles gets the name of each hash file that could not be made
	 */
	private void row(List<String> selectors, boolean override, ITableDataFrame frame, List<String> status,
			List<String> fileNames, List<String> failedFiles) {
		// need to group each table into a single query
		Map<String, SelectQueryStruct> tableToQs = new HashMap<>();
		for (String selector : selectors) {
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
			String outputFileName = frame.getName() + ";" + table + ";row_comparison.tsv";

			String outputFile = Utility.fileInFolder(this.folderPath, outputFileName).getPath().replace('\\', '/');
			if (!override && new File(outputFile).exists()) {
				classLogger.info("Hash already exists for {}", Utility.cleanLogString(table));

				// add to list of files used
				fileNames.add(outputFileName);
				status.add("existing");
				continue;
			}

			qs.mergeImplicitFilters(frame.getFrameFilters());
			try (IRawSelectWrapper wrapper = frame.query(qs)) {
				File f = Utility.fileInFolder(this.folderPath, table + "_base.tsv");
				String randomFrame = Utility.getRandomString(6);
				try {
					// write file
					// no separator so its all concat together
					Utility.writeResultToFile(f.getAbsolutePath(), wrapper, "");
					// read into R
					this.rJavaTranslator
							.executeEmptyR(RSyntaxHelper.getFReadSyntax(randomFrame, f.getAbsolutePath(), "\t"));
					// run the script which also outputs the file
					// we care about the file name since we use that to split to know the source
					classLogger.info("Generating hash for {}", Utility.cleanLogString(table));
					// an R error is only logged, so a file that is
					// there after the script has to be the new one
					Files.deleteIfExists(new File(outputFile).toPath());
					this.rJavaTranslator.executeEmptyR(
							"encode_instances(" + randomFrame + ", " + RSyntaxHelper.quote(outputFile) + ")");
					if (!new File(outputFile).exists()) {
						throw new IOException("The R script did not write the hash file");
					}
					classLogger.info("Done generating hash");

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
				classLogger.error("Failed to generate the row hash of table {} in frame {}",
						Utility.cleanLogString(table), frame.getName(), e);
			}
		}
	}

	/**
	 * Writes one hash file per column, which compares the values of that column.
	 *
	 * @param selectors   the columns, as {@code Table__Column}
	 * @param override    whether a hash file that is already there is made again
	 * @param frame       the frame to read
	 * @param status      gets {@code new} or {@code existing} for each hash file
	 * @param fileNames   gets the name of each hash file
	 * @param failedFiles gets the name of each hash file that could not be made
	 */
	private void nonRow(List<String> selectors, boolean override, ITableDataFrame frame, List<String> status,
			List<String> fileNames, List<String> failedFiles) {
		for (String selector : selectors) {
			// see if the file already exists
			// so if we are not overriding, we can skip this selector
			String outputFileName = frame.getName() + ";";
			if (selector.contains("__")) {
				String[] split = selector.split("__");
				outputFileName += split[0] + ";" + split[1];
			} else {
				outputFileName += selector + ";default_node_value";
			}
			outputFileName += ".tsv";
			String outputFile = Utility.fileInFolder(this.folderPath, outputFileName).getPath().replace('\\', '/');
			if (!override && new File(outputFile).exists()) {
				classLogger.info("Hash already exists for {}", Utility.cleanLogString(selector));

				// add to list of files used
				fileNames.add(outputFileName);
				status.add("existing");
				continue;
			}

			classLogger.info("Querying data for {}", Utility.cleanLogString(selector));
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.mergeImplicitFilters(frame.getFrameFilters());
			qs.addSelector(new QueryColumnSelector(selector));
			try (IRawSelectWrapper wrapper = frame.query(qs)) {
				File f = Utility.fileInFolder(this.folderPath, selector + "_base.tsv");
				String randomFrame = Utility.getRandomString(6);
				try {
					// write file
					Utility.writeResultToFile(f.getAbsolutePath(), wrapper, "\t");
					// read into R
					this.rJavaTranslator
							.executeEmptyR(RSyntaxHelper.getFReadSyntax(randomFrame, f.getAbsolutePath(), "\t"));
					// run the script which also outputs the file
					// we care about the file name since we use that to split to know the source
					classLogger.info("Generating hash for {}", Utility.cleanLogString(selector));
					// an R error is only logged, so a file that is
					// there after the script has to be the new one
					Files.deleteIfExists(new File(outputFile).toPath());
					this.rJavaTranslator.executeEmptyR(
							"encode_instances(" + randomFrame + ", " + RSyntaxHelper.quote(outputFile) + ")");
					if (!new File(outputFile).exists()) {
						throw new IOException("The R script did not write the hash file");
					}
					classLogger.info("Done generating hash");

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
				classLogger.error("Failed to generate the hash of column {} in frame {}",
						Utility.cleanLogString(selector), frame.getName(), e);
			}
		}
	}

	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////////////

	/*
	 * Grab values from store
	 */

	/**
	 * Reads the frames to hash from the inputs.
	 *
	 * @return the frames
	 * @throws IllegalArgumentException when the caller gave no frame
	 */
	private List<Object> getFrames() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.FRAME.getKey());
		if (grs == null || grs.isEmpty()) {
			throw new IllegalArgumentException("Must provide the frames to hash");
		}
		return grs.getValuesOfType(PixelDataType.FRAME);
	}

	/**
	 * Reads the columns to hash for each frame, or null when the caller gave no
	 * map, which hashes every column.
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
