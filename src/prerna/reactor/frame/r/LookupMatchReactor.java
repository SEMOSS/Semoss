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
package prerna.reactor.frame.r;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.logging.log4j.Logger;

import prerna.ds.r.RSyntaxHelper;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Finds the values of a saved lookup table that are closest to each of the
 * given instances. Returns a map from each instance to its matches, where each
 * match is a map from the column name to the value.
 */
public class LookupMatchReactor extends AbstractRFrameReactor {
	private static final String CLASS_NAME = LookupMatchReactor.class.getName();
	private Logger logger = null;

	public static final String COUNT = "count";

	public LookupMatchReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_NAME.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.INSTANCE_KEY.getKey(), COUNT };
		this.keyRequired = new int[] { 1, 0, 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		// initialize the r connection
		init();
		// check packages
		String[] packages = new String[] { "qs" };
		this.rJavaTranslator.checkPackages(packages);
		this.logger = getLogger(CLASS_NAME);

		// get inputs
		List<String> instances = getInstances();
		String count = getCount();

		// get the location to save
		String space = this.keyValue.get(this.keysToGet[1]);
		// if security enables, you need proper permissions
		// this takes in the insight and does a user check that the user has access to
		// perform the operations
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, true);
		String fileName = Utility.normalizePath(this.keyValue.get(keysToGet[0]));
		String catalogFile = Utility.fileInFolder(assetFolder, fileName + ".qs").getPath().replace("\\", "/");
		// the other files of the lookup table are next to it, and their names start
		// with this path
		String catalogPath = catalogFile.substring(0, catalogFile.length() - ".qs".length());

		// get the output frame
		String rand = Utility.getRandomString(6);
		String matchFrame = "LookupMatch" + rand;
		String catalog = "LookupCatalog" + rand;

		// get the current working directory
		String currentWd = this.rJavaTranslator.getString(RSyntaxHelper.getWorkingDirectory());

		// load the script
		String base = Utility.getBaseFolder().replace("\\", "/");

		StringBuilder script = new StringBuilder();
		script.append(RSyntaxHelper.loadPackages(packages));
		script.append("source(\"" + base + "/R/Lookup/fuzzy_lookup.r" + "\");");
		// change working directory as new files will be generated
		script.append(RSyntaxHelper.setWorkingDirectory(assetFolder));
		// load catalog
		// TODO check if the file is qs
		script.append(RSyntaxHelper.qread(catalog, catalogFile));
		script.append(matchFrame + " <- fuzzy_lookup(catalog=" + catalog + ",");
		script.append("catalog_fn=" + RSyntaxHelper.quote(catalogPath) + ", ");
		script.append("request=" + RSyntaxHelper.createStringRColVec(instances) + ", ");
		script.append("topMatches=" + count);
		script.append(")");

		logger.info("Finding matches for {} in the lookup table.", Utility.cleanLogString(instances.toString()));

		String[] matchCols = new String[0];
		List<Object[]> matchData = new ArrayList<Object[]>();
		try {
			// run it
			this.rJavaTranslator.runR(script.toString());
			this.addExecutedCode(script.toString());

			// get the data
			Boolean matchFrameExists = this.rJavaTranslator.getBoolean("exists(\"" + matchFrame + "\")");
			if (matchFrameExists) {
				matchCols = this.rJavaTranslator.getColumns(matchFrame);
				matchData = this.rJavaTranslator.getBulkDataRow(matchFrame, matchCols);
			}
		} finally {
			// clean up r temp variables
			// change the working directory to the original
			this.rJavaTranslator.runR(
					"rm(" + matchFrame + ", " + catalog + ");gc();" + RSyntaxHelper.setWorkingDirectory(currentWd));
		}

		// convert to {instance:[{}]} (easier processing)
		Map<String, List<Map<String, Object>>> returnData = new HashMap<String, List<Map<String, Object>>>();

		int instanceIdx = 0;
		int instanceLen = instances.size();
		for (; instanceIdx < instanceLen; instanceIdx++) {
			String instance = instances.get(instanceIdx);
			// create the instance if it isn't there
			if (!returnData.containsKey(instance)) {
				returnData.put(instance, new ArrayList<Map<String, Object>>());
			}

			for (int matchDataIdx = matchData.size() - 1; matchDataIdx >= 0; matchDataIdx--) {
				Object[] row = matchData.get(matchDataIdx);

				// check if the request column is the same as the instance column
				if (row[0].equals(instance)) {
					Map<String, Object> holder = new HashMap<String, Object>();
					for (int colIdx = 0; colIdx < row.length; colIdx++) {
						holder.put(matchCols[colIdx], row[colIdx]);
					}

					returnData.get(instance).add(holder);

					// remove the instance
					matchData.remove(matchDataIdx);
				}
			}
			// it comes back sorted
		}

		return new NounMetadata(returnData, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);
	}

	/**
	 * Reads how many matches to return for each instance.
	 *
	 * @return the number as text, or 5 when none is given
	 * @throws IllegalArgumentException when the value is not a number
	 */
	private String getCount() {
		GenRowStruct grs = this.store.getGenRowStruct(COUNT);
		if (grs != null && !grs.isEmpty()) {
			try {
				int value = ((Number) grs.get(0)).intValue();

				return String.valueOf(value);
			} catch (ClassCastException e) {
				throw new IllegalArgumentException("Count is not a valid number");
			}
		}
		return "5";
	}

	/**
	 * Reads the values to look up.
	 *
	 * @return the values as text, in the order given
	 * @throws IllegalArgumentException when none are given, or one of them is null
	 */
	private List<String> getInstances() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.INSTANCE_KEY.getKey());

		if (grs != null && !grs.isEmpty()) {
			List<String> values = new Vector<String>();
			for (NounMetadata n : grs.vector) {
				if (n.getValue() == null) {
					throw new IllegalArgumentException("Instances need to be defined");
				}
				values.add(n.getValue().toString());
			}

			return values;
		}

		throw new IllegalArgumentException("Instances need to be defined");
	}
}
