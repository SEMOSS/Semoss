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
package prerna.reactor.insights.recipemanagement;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityInsightUtils;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.reactor.insights.AbstractInsightReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Writes the recipe of a saved insight to a text file, one step per line, and
 * returns the key to download it with. The user must be able to view the
 * insight, and the file is deleted when the open insight closes.
 */
public class DownloadInsightRecipeReactor extends AbstractInsightReactor {

	private static final Logger classLogger = LogManager.getLogger(DownloadInsightRecipeReactor.class);

	public DownloadInsightRecipeReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.ID.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		// get the recipe for the insight
		// need the engine name and id that has the recipe
		String projectId = this.keyValue.get(this.keysToGet[0]);
		String rdbmsId = this.keyValue.get(this.keysToGet[1]);
		if (!SecurityInsightUtils.userCanViewInsight(this.insight.getUser(), projectId, rdbmsId)) {
			throw new IllegalArgumentException("User does not have access to this insight");
		}

		// pull the insight from the security db
		Insight newInsight = SecurityInsightUtils.getInsight(projectId, rdbmsId);

		// the file is named with the insight and the time it is made
		Date date = new Date();
		SimpleDateFormat formatter = new SimpleDateFormat("yyyy_MM_dd_HH_mm_ss_SSSS");
		formatter.setTimeZone(TimeZone.getTimeZone(Utility.getApplicationTimeZoneId()));
		String modifiedDate = formatter.format(date);
		File recipeFile = getExportFile("insight_recipe_" + rdbmsId + "_" + modifiedDate + ".txt");
		String fileLocation = recipeFile.getPath();
		try {
			recipeFile.createNewFile();
		} catch (IOException e) {
			classLogger.error("Failed to create the recipe file {}", fileLocation, e);
			throw new IllegalArgumentException("Error occurred creating the recipe file", e);
		}

		List<String> recipeSteps = newInsight.getPixelList().getPixelRecipe();

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setFilePath(fileLocation);
		insightFile.setDeleteOnInsightClose(true);

		try (FileWriter fw = new FileWriter(recipeFile); PrintWriter pw = new PrintWriter(fw)) {
			for (String step : recipeSteps) {
				pw.println(step);
			}
			// a PrintWriter does not throw, it only remembers that a write failed
			if (pw.checkError()) {
				throw new IOException("Not every step was written");
			}
		} catch (Exception e) {
			classLogger.error("Failed to write the recipe of insight {} to {}", Utility.cleanLogString(rdbmsId),
					fileLocation, e);
			throw new IllegalArgumentException("Error occurred writing the recipe to file", e);
		}

		// store the insight file
		// in the insight so the FE can download it
		// only from the given insight
		this.insight.addExportFile(downloadKey, insightFile);

		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the recipe file"));
		return retNoun;
	}
}