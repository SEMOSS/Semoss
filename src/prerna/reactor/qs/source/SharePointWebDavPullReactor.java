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

package prerna.reactor.qs.source;

import java.io.File;
import java.io.IOException;
import java.util.Map;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.poi.main.helper.CSVFileHelper;
import prerna.poi.main.helper.FileHelperUtil;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.reactor.qs.AbstractQueryStructReactor;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;

/**
 * Reads a csv file from a SharePoint folder that is mounted on the server. The
 * file is copied to the insight folder, and the import deletes the copy.
 */
public class SharePointWebDavPullReactor extends AbstractQueryStructReactor {

	private static final Logger classLogger = LogManager.getLogger(SharePointWebDavPullReactor.class);

	public SharePointWebDavPullReactor() {
		this.keysToGet = new String[] { "path" };
	}

	@Override
	protected SelectQueryStruct createQueryStruct() {
		// get keys
		organizeKeys();
		String filePath = this.keyValue.get(this.keysToGet[0]);
		if (filePath == null || filePath.length() <= 0) {
			throw new IllegalArgumentException("Need to specify file path");
		}

		// the copy goes into the insight folder
		String filePathDest = Utility.normalizePath(this.insight.getInsightFolder()) + DIR_SEPARATOR
				+ Utility.getRandomString(10) + ".csv";
		try {
			File source = new File(filePath);
			File destination = new File(filePathDest);
			FileUtils.copyFile(source, destination);
		} catch (IOException e) {
			classLogger.error("Failed to copy the SharePoint file {}", Utility.cleanLogString(filePath), e);
			// nothing imports a failed copy, so remove what was written of it
			FileSystemUtil.deleteFileIfExists(filePathDest);
			throw new IllegalArgumentException("Could not read the SharePoint file", e);
		}
		// get datatypes
		CSVFileHelper helper = new CSVFileHelper();
		helper.setDelimiter(',');
		helper.parse(filePathDest);
		Map[] predictionMaps = FileHelperUtil.generateDataTypeMapsFromPrediction(helper.getHeaders(),
				helper.predictTypes());
		Map<String, String> dataTypes = predictionMaps[0];
		Map<String, String> additionalDataTypes = predictionMaps[1];
		CsvQueryStruct qs = new CsvQueryStruct();
		for (String key : dataTypes.keySet()) {
			qs.addSelector("DND", key);
		}
		helper.clear();
		qs.merge(this.qs);
		qs.setFilePath(filePathDest);
		// a download is fetched again on every run, so the import deletes the file once
		// its rows are in the frame
		qs.setSource(CsvQueryStruct.ORIG_SOURCE.API_CALL);
		qs.setDelimiter(',');
		qs.setColumnTypes(dataTypes);
		qs.setAdditionalTypes(additionalDataTypes);
		return qs;
	}

}