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

import java.io.File;

import org.apache.logging.log4j.Logger;

import prerna.ds.r.RDataTable;
import prerna.ds.r.RSyntaxHelper;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Saves one column of an R frame as a lookup table, which LookupMatch searches
 * for the closest values. The files are written to the insight, user or project
 * space the caller names, under the file name given.
 */
public class LookupGenerateReactor extends AbstractRFrameReactor {
	private static final String CLASS_NAME = LookupGenerateReactor.class.getName();
	private Logger logger = null;

	public LookupGenerateReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.COLUMN.getKey(), ReactorKeysEnum.FILE_NAME.getKey(),
				ReactorKeysEnum.SPACE.getKey(), ReactorKeysEnum.COMMENT_KEY.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		// initialize the reactor
		init();
		this.logger = getLogger(CLASS_NAME);

		// get frame
		RDataTable frame = (RDataTable) getFrame();

		// get frame name
		String frameName = frame.getName();

		// get inputs
		String column = getColumn();
		// clean column name
		if (column.contains("__")) {
			column = column.substring(column.indexOf("__") + 2);
		}

		// get the location to save
		String space = this.keyValue.get(this.keysToGet[2]);
		// if security enables, you need proper permissions
		// this takes in the insight and does a user check that the user has access to
		// perform the operations
		String filePath = getSpaceFile(this.keyValue.get(keysToGet[1]), space, true).getPath().replace("\\", "/");

		// load the script
		String base = Utility.getBaseFolder().replace("\\", "/");

		StringBuilder script = new StringBuilder();
		script.append("source(\"" + base + "/R/Lookup/fuzzy_lookup.r" + "\");");
		script.append("prepare_catalog(");
		script.append(frameName + ", ");
		script.append("catalog_fn=" + RSyntaxHelper.quote(filePath) + ", ");
		script.append("catalog_col=" + RSyntaxHelper.quote(column));
		script.append(")");

		logger.info("Running script to generate lookup table.");

		File catalogFile = new File(filePath + ".qs");
		long savedBefore = catalogFile.lastModified();
		this.rJavaTranslator.runR(script.toString());
		this.addExecutedCode(script.toString());
		// R saves no table when the frame is empty or too large, or when the script
		// fails
		if (!catalogFile.isFile() || catalogFile.lastModified() == savedBefore) {
			throw new IllegalArgumentException("Could not generate the lookup table "
					+ this.keyValue.get(this.keysToGet[1]) + " from the column " + column);
		}

		return NounMetadata.getSuccessNounMessage("Successfully generated Lookup Table.");
	}

	/**
	 * Reads the name of the column to save from the column key.
	 *
	 * @return the column name as the caller gave it, which can start with the frame
	 *         name and two underscores
	 * @throws IllegalArgumentException when no column is given
	 */
	private String getColumn() {
		GenRowStruct columnGRS = this.store.getGenRowStruct(keysToGet[0]);
		if (columnGRS != null && !columnGRS.isEmpty()) {
			NounMetadata noun1 = columnGRS.getNoun(0);
			String column = noun1.getValue() + "";
			if (column.length() == 0) {
				throw new IllegalArgumentException("Need to select column to generate a lookup table");
			}
			return column;
		}
		throw new IllegalArgumentException("Need to select column to generate a lookup table");
	}
}
