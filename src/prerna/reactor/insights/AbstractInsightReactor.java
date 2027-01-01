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
package prerna.reactor.insights;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.codec.binary.Base64;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.quartz.CronExpression;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.auth.utils.SecurityInsightUtils;
import prerna.engine.api.IEngine;
import prerna.io.connector.couch.CouchException;
import prerna.io.connector.couch.CouchUtil;
import prerna.om.Pixel;
import prerna.om.PixelList;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.EngineUtility;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;
import prerna.util.insight.InsightUtility;

/**
 * Base of the reactors that save, update and open insights. It reads the inputs
 * they share, such as the project, name, tags and cache settings, and stores
 * the files of a saved insight: its image, its pipeline and the data files its
 * recipe reads.
 */
public abstract class AbstractInsightReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AbstractInsightReactor.class);

	// used for saving a base insight
	protected static final String IMAGE_THEME_FILE = "insight_theme.json";
	protected static final String IMAGE_NAME = "image.png";
	protected static final String CACHEABLE = "cache";
	protected static final String CACHE_MINUTES = "cacheMinutes";
	protected static final String CACHE_CRON = "cacheCron";
	protected static final String CACHE_ENCRYPT = "cacheEncrypt";
	protected static final String PIPELINE_FILE = "pipeline.json";
	protected static final String USE_EXISTING_OPEN = "useExistingIfOpen";
	// used for jdbc
	protected static final String SCHEMA_NAME = "schemaName";

	public static final String USER_SPACE_KEY = "USER";
	public static final String SPACE = ReactorKeysEnum.SPACE.getKey();

	/**
	 * Returns the project of the insight: the project key, else the first text
	 * passed without a key, else the app key.
	 *
	 * @return the project id
	 * @throws IllegalArgumentException when the project is given in none of these
	 *                                  ways
	 */
	protected String getProject() {
		String projectId = null;
		// look at all the ways the insight panel could be passed
		// look at store if it was passed in
		GenRowStruct genericEngineGrs = this.store.getGenRowStruct(ReactorKeysEnum.PROJECT.getKey());
		if (genericEngineGrs != null && !genericEngineGrs.isEmpty()) {
			projectId = (String) genericEngineGrs.get(0);
		}

		if (projectId == null) {
			// see if it is in the curRow
			// if it was passed directly in as a variable
			List<NounMetadata> stringNouns = this.curRow.getNounsOfType(PixelDataType.CONST_STRING);
			if (stringNouns != null && !stringNouns.isEmpty()) {
				return (String) stringNouns.get(0).getValue();
			}
		}

		// the key app names the project too
		if (projectId == null) {
			genericEngineGrs = this.store.getGenRowStruct("app");
			if (genericEngineGrs != null && !genericEngineGrs.isEmpty()) {
				projectId = (String) genericEngineGrs.get(0);
			}
		}

		if (projectId == null) {
			// well, you are out of luck
			throw new IllegalArgumentException("Need to define the project where the insight currently exists");
		}

		return projectId;
	}

	/**
	 * Returns the name of the insight: the insightName key, else the second of the
	 * texts passed without a key, as in Save(project, insightName).
	 *
	 * @return the name, or null when neither is given
	 */
	protected String getInsightName() {
		// look at all the ways the insight panel could be passed
		// look at store if it was passed in
		GenRowStruct genericEngineGrs = this.store.getGenRowStruct(ReactorKeysEnum.INSIGHT_NAME.getKey());
		if (genericEngineGrs != null && !genericEngineGrs.isEmpty()) {
			return (String) genericEngineGrs.get(0);
		}

		// see if it is in the curRow
		// if it was passed directly in as a variable
		// this will be the second input! (i.e. index 1)
		List<NounMetadata> stringNouns = this.curRow.getNounsOfType(PixelDataType.CONST_STRING);
		if (stringNouns != null && stringNouns.size() > 1) {
			return (String) stringNouns.get(1).getValue();
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns the id the insight is saved with, from the id key.
	 *
	 * @return the insight id
	 * @throws IllegalArgumentException when no id is given
	 */
	protected String getRdbmsId() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(ReactorKeysEnum.ID.getKey());
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			return genericIdGrs.get(0).toString();
		}

		// well, you are out of luck
		throw new IllegalArgumentException("Need to define the insight id");
	}

	/**
	 * Returns whether the insight is open to everybody, from the global key.
	 *
	 * @return the value, false when none is given
	 */
	protected boolean getGlobal() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(ReactorKeysEnum.GLOBAL.getKey());
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			return (boolean) genericIdGrs.get(0);
		}

		// well, you are out of luck
		return false;
	}

	/**
	 * Returns whether the user wants the insight cached, from the cache key.
	 *
	 * @return the value, or null when none is given
	 */
	protected Boolean getUserDefinedCacheable() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(CACHEABLE);
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			return (boolean) genericIdGrs.get(0);
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns how many minutes the cache of the insight is kept, from the
	 * cacheMinutes key.
	 *
	 * @return the minutes, or null when none are given
	 */
	protected Integer getUserDefinedCacheMinutes() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(CACHE_MINUTES);
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			return (int) genericIdGrs.get(0);
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns the cron expression for the cache of the insight, from the cacheCron
	 * key.
	 *
	 * @return the trimmed expression, empty text when a blank one is given, or null
	 *         when none is given
	 * @throws IllegalArgumentException when the expression is not valid
	 */
	protected String getUserDefinedCacheCron() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(CACHE_CRON);
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			String cronExpression = (String) genericIdGrs.get(0);
			if (cronExpression != null) {
				cronExpression = cronExpression.trim();
				if (cronExpression.isEmpty()) {
					return "";
				}
				if (!CronExpression.isValidExpression(cronExpression)) {
					throw new IllegalArgumentException(
							"Cron expression '" + cronExpression + "' is not of a valid format");
				}
				return cronExpression;
			}
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns whether the user wants the cache of the insight encrypted, from the
	 * cacheEncrypt key.
	 *
	 * @return the value, or null when none is given
	 */
	protected Boolean getUserDefinedCacheEncrypt() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(CACHE_ENCRYPT);
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			return (boolean) genericIdGrs.get(0);
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns the value of the url key.
	 *
	 * @return the url, or null when none is given
	 */
	protected String getUrl() {
		// see if it was passed directly in with the lower case key ornaments
		GenRowStruct genericIdGrs = this.store.getGenRowStruct(ReactorKeysEnum.URL.getKey());
		if (genericIdGrs != null && !genericIdGrs.isEmpty()) {
			return genericIdGrs.get(0).toString();
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns the pixels of the recipe key, in order.
	 *
	 * @return the pixels, or null when none are given
	 */
	protected List<String> getRecipe() {
		// it must be passed directly into its own grs
		GenRowStruct genericRecipeGrs = this.store.getGenRowStruct(ReactorKeysEnum.RECIPE.getKey());
		if (genericRecipeGrs != null && !genericRecipeGrs.isEmpty()) {
			int size = genericRecipeGrs.size();
			List<String> recipe = new ArrayList<>(size);
			for (int i = 0; i < size; i++) {
				recipe.add(genericRecipeGrs.get(i).toString());
			}
			return recipe;
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns the layout of the insight, from the layout key.
	 *
	 * @return the layout, grid when none is given
	 */
	protected String getLayout() {
		// it must be passed directly into its own grs
		GenRowStruct genericLayoutGrs = this.store.getGenRowStruct(ReactorKeysEnum.LAYOUT_KEY.getKey());
		if (genericLayoutGrs != null && !genericLayoutGrs.isEmpty()) {
			return genericLayoutGrs.get(0).toString();
		}

		// TODO: there can be more than 1 layout given clone...
		return "grid";
	}

	/**
	 * Returns the image for the insight, from the image key.
	 *
	 * @return the location of the image file, or null when none is given
	 */
	protected String getImage() {
		GenRowStruct genericBaseURLGrs = this.store.getGenRowStruct(ReactorKeysEnum.IMAGE.getKey());
		if (genericBaseURLGrs != null && !genericBaseURLGrs.isEmpty()) {
			String image = genericBaseURLGrs.get(0).toString();
			return image;
		}

		// well, you are out of luck
		return null;
	}

	/**
	 * Returns the values of the params key.
	 *
	 * @return the value, a list when there are several, or null when none is given
	 */
	@Deprecated
	protected Object getExecutionParams() {
		GenRowStruct paramGrs = this.store.getGenRowStruct(ReactorKeysEnum.PARAM_KEY.getKey());
		if (paramGrs == null || paramGrs.isEmpty()) {
			return null;
		}

		if (paramGrs.size() == 1) {
			return paramGrs.get(0);
		} else {
			List<Object> params = new ArrayList<Object>();
			for (int i = 0; i < paramGrs.size(); i++) {
				params.add(paramGrs.get(i));
			}
			return params;
		}
	}

	/**
	 * Returns the values for the parameters of the insight.
	 *
	 * @return the value of each parameter by its name, or null when none are given
	 */
	protected Map<String, Object> getInsightParamValueMap() {
		GenRowStruct paramValues = this.store.getGenRowStruct(ReactorKeysEnum.PARAM_VALUES_MAP.getKey());
		if (paramValues != null && !paramValues.isEmpty()) {
			return (Map<String, Object>) paramValues.get(0);
		}

		// the insight runs without parameter values
		return null;
	}

	/**
	 * Returns the tags to set for the insight, from the tags key.
	 *
	 * @return the tags, empty when none are given
	 */
	protected List<String> getTags() {
		List<String> tags = new ArrayList<>();
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.TAGS.getKey());
		if (grs != null && !grs.isEmpty()) {
			for (int i = 0; i < grs.size(); i++) {
				tags.add(grs.get(i).toString());
			}
		}

		return tags;
	}

	/**
	 * Returns the description for the insight, from the description key.
	 *
	 * @return the description, or null when none is given
	 */
	protected String getDescription() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.DESCRIPTION.getKey());
		if (grs != null && !grs.isEmpty()) {
			return grs.get(0).toString();
		}

		return null;
	}

	/**
	 * Returns whether an insight that is already open is used again, from the
	 * useExistingIfOpen key.
	 *
	 * @return the value, false when none is given
	 */
	protected boolean useExistingInsightIfOpen() {
		GenRowStruct grs = this.store.getGenRowStruct(USE_EXISTING_OPEN);
		if (grs != null && !grs.isEmpty()) {
			return Boolean.parseBoolean(grs.get(0).toString());
		}

		return false;
	}

	/**
	 * Returns where the call comes from, from the origin key.
	 *
	 * @return the origin, or NO ORIGIN when none is given
	 */
	protected String getOrigin() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.ORIGIN.getKey());
		if (grs != null && !grs.isEmpty()) {
			return grs.get(0).toString();
		}

		return "NO ORIGIN";
	}

	/**
	 * Makes a file in the folder of a saved insight its image. The file is renamed
	 * to {@code image} with its own extension, and the image the insight had before
	 * is deleted. Nothing happens when there is no such file. When the file cannot
	 * be renamed the insight keeps the image it had, which is logged and shown in
	 * the console of the user.
	 *
	 * @param fileName    the path of the file in the folder of the insight
	 * @param insightId   the insight
	 * @param projectId   the project of the insight
	 * @param projectName the name of the project
	 */
	protected void storeImageFromFile(final String fileName, final String insightId, final String projectId,
			final String projectName) {
		// set up path to save image to file
		final String DIR_SEP = java.nio.file.FileSystems.getDefault().getSeparator();
		final String basePath = EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT, projectId,
				projectName) + DIR_SEP + insightId;
		// the image is one in the folder of the insight, since it is moved below
		final File newImage = Utility.fileInFolder(basePath, fileName);

		// TODO: potentially throw error
		if (!newImage.isFile()) {
			return;
		}

		final String saveImageFileAs = basePath + DIR_SEP + "image." + FilenameUtils.getExtension(fileName);
		final File saveImageFile = new File(saveImageFileAs);

		// The new image is in place before the old one is deleted. A file that already
		// has the right name stays as it is
		try {
			Files.move(newImage.toPath(), saveImageFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
		} catch (IOException e) {
			classLogger.error("Failed to save {} as the image of insight {}", saveImageFileAs, insightId, e);
			getLogger(this.getClass().getName()).info("Unable to store the insight image...");
			return;
		}

		// an image with another extension is the one the insight had before
		File[] oldImages = InsightUtility.findImageFile(basePath);
		for (File oldI : oldImages) {
			if (!oldI.getName().equals(saveImageFile.getName())) {
				oldI.delete();
			}
		}

		if (CouchUtil.COUCH_ENABLED) {
			try {
				Map<String, String> selectors = new HashMap<>();
				selectors.put(CouchUtil.INSIGHT, insightId);
				selectors.put(CouchUtil.PROJECT, projectId);
				CouchUtil.upload(CouchUtil.INSIGHT, selectors, saveImageFile);
			} catch (CouchException e) {
				classLogger.error("Failed to upload the image of insight {} in project {} to CouchDB", insightId,
						projectId, e);
			}
		}
	}

	/**
	 * Saves a base64 encoded png as the image of an insight, the file image.png in
	 * its folder. A failure to write the file is logged.
	 *
	 * @param base64Image the encoded image
	 * @param insightId   the insight
	 * @param projectId   the project of the insight
	 * @param projectName the name of the project
	 */
	protected void storeImageFromPng(String base64Image, String insightId, String projectId, String projectName) {
		// set up path to save image to file
		final String DIR_SEP = java.nio.file.FileSystems.getDefault().getSeparator();
		final String imagePath = EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT, projectId,
				projectName) + DIR_SEP + insightId + DIR_SEP + "image.png";

		// decode image and write to file
		byte[] data = Base64.decodeBase64(base64Image);
		try (OutputStream stream = new FileOutputStream(imagePath)) {
			stream.write(data);
		} catch (FileNotFoundException e) {
			classLogger.error("Failed to create the image file {} for insight {}", imagePath, insightId, e);
		} catch (IOException e) {
			classLogger.error("Failed to write the image of insight {} to {}", insightId, imagePath, e);
		}
	}

	/**
	 * Copies the files that a recipe reads into the data folder of the saved
	 * insight, and points the recipe at the copies. Files of the insight and of the
	 * user are copied. Files of a project stay where they are.
	 *
	 * @param insightPixelList         the recipe to save
	 * @param projectId                the project of the saved insight
	 * @param projectName              the name of the project
	 * @param newInsightId             the id of the saved insight
	 * @param deleteOrigFile           whether a file of the insight is deleted once
	 *                                 it is copied
	 * @param originalInsightPixelList the recipe of the open insight, which gets
	 *                                 the same changes
	 * @return whether any file was copied
	 */
	protected boolean saveFilesInInsight(PixelList insightPixelList, String projectId, String projectName,
			String newInsightId, boolean deleteOrigFile, PixelList originalInsightPixelList) {
		boolean filesSaved = false;
		final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();

		for (Pixel p : insightPixelList) {
			// use the metadata captured to determine if this is a file read
			// that needs to be modified
			if (p.isFileRead()) {
				// shift any csv files to be moved into the insight folder for the new insight
				List<Map<String, Object>> datasources = PixelUtility.getDatasourcesMetadata(this.insight.getUser(),
						p.getPixelString());
				for (int i = 0; i < datasources.size(); i++) {
					Map<String, Object> datasourceMap = datasources.get(i);
					String datasourceType = datasourceMap.get("type").toString().toUpperCase();
					if (datasourceType.equals("FILEREAD")) {
						// we have a file we want to shift
						String filePixelPortion = ((Map<String, List<String>>) datasourceMap.get("params"))
								.get("filePath").get(0);
						String space = null;
						if (((Map<String, List<String>>) datasourceMap.get("params")).containsKey("space")) {
							space = ((Map<String, List<String>>) datasourceMap.get("params")).get("space").get(0);
						}

						// the same file that FileRead reads for this path and space
						String fileLoc = UploadInputUtility.getFilePath(this.insight, filePixelPortion, space);

						String baseFile = FilenameUtils.getBaseName(fileLoc);
						String extension = FilenameUtils.getExtension(fileLoc);
						String fileEnding = extension.isEmpty() ? "" : "." + extension;
						String filename = baseFile + fileEnding;
						// we only want to shift if it is an insight file
						// or if it is a user file
						// if project - keep in current project folder
						boolean isUserSpace = space != null && space.toUpperCase().equals(AssetUtility.USER_SPACE_KEY);
						if (space == null || space.isEmpty() || isUserSpace) {
							File origF = new File(fileLoc);
							if (!origF.exists() || origF.isDirectory()) {
								// without such a file the recipe stays as it is
								continue;
							}
							String newFileLoc = AssetUtility.getProjectVersionFolder(projectName, projectId)
									+ DIR_SEPARATOR + newInsightId + DIR_SEPARATOR + "data";
							// create parent directory
							File newF = new File(newFileLoc);
							newF.mkdirs();
							newF = new File(newFileLoc + DIR_SEPARATOR + filename);
							// if the file is already in the correct folder
							// there is nothing to do
							if (origF.getParentFile().getAbsolutePath()
									.equals(newF.getParentFile().getAbsolutePath())) {
								continue;
							}
							// make sure the file name is unique when we move it over
							if (newF.exists()) {
								int counter = 1;
								while (newF.exists()) {
									filename = baseFile + " (" + ++counter + ")" + fileEnding;
									newF = new File(newFileLoc + DIR_SEPARATOR + filename);
								}
							}
							try {
								FileUtils.copyFile(origF, newF);
								String newFilePixel = "data" + DIR_SEPARATOR + filename;
								// need to make new pixel
								String newPixel = p.getPixelString().replace(filePixelPortion, newFilePixel);
								// if user, need to replace the space to be an empty string
								if (isUserSpace) {
									newPixel = newPixel.replace("space = [ \"" + space + "\" ]", "space = [\"\"]");
								}
								p.setPixelString(newPixel);
								filesSaved = true;

								Pixel originalP = originalInsightPixelList.getPixel(p.getId());
								originalP.setPixelString(newPixel);

								// only after successful setting of everything will we delete the original F
								if (!isUserSpace && deleteOrigFile) {
									origF.delete();
								}
							} catch (IOException e) {
								classLogger.error("Failed to copy {} into the data folder of insight {}", fileLoc,
										newInsightId, e);
							}
						}
					}
				}
			}
		}

		return filesSaved;
	}

	/**
	 * Returns the file that holds the pipeline of a saved insight, whether or not
	 * it exists.
	 *
	 * @param projectId   the project of the insight
	 * @param projectName the name of the project
	 * @param rdbmsID     the id the insight is saved with
	 * @return the pipeline file in the folder of the insight
	 */
	protected File getPipelineFileLocation(String projectId, String projectName, String rdbmsID) {
		String pipelinePath = EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT, projectId,
				projectName) + DIR_SEPARATOR + rdbmsID;

		File f = new File(pipelinePath + DIR_SEPARATOR + PIPELINE_FILE);
		return f;
	}

	/**
	 * Writes the pipeline of a saved insight as JSON to its pipeline file, in place
	 * of the one that was there.
	 *
	 * @param appId    the project of the insight
	 * @param appName  the name of the project
	 * @param rdbmsID  the id the insight is saved with
	 * @param pipeline the pipeline
	 * @return the pipeline file
	 * @throws IllegalArgumentException when the file cannot be written
	 */
	protected File writePipelineToFile(String appId, String appName, String rdbmsID, Map pipeline) {
		File f = getPipelineFileLocation(appId, appName, rdbmsID);
		// delete file if it already exists
		if (f.exists()) {
			f.delete();
		}

		FileWriter writer = null;
		try {
			writer = new FileWriter(f);
			Gson gson = new GsonBuilder().setPrettyPrinting().create();
			gson.toJson(pipeline, writer);
		} catch (Exception e) {
			throw new IllegalArgumentException("An error occurred with saving the pipeline", e);
		} finally {
			if (writer != null) {
				try {
					writer.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the pipeline file {}", f.getAbsolutePath(), e);
				}
			}
		}

		return f;
	}

	/**
	 * Returns the schema name of an insight: the schemaName key, else the default
	 * name, made unique within the project.
	 *
	 * @param projectId   the project of the insight
	 * @param defaultName the name to use when the user gives none
	 * @return the unique name, or null when there is no project or no name
	 */
	protected String getUserSchemaNameOrDefaultAndValidate(String projectId, String defaultName) {
		if (projectId == null) {
			return null;
		}
		String potentialName = defaultName;
		GenRowStruct genericEngineGrs = this.store.getGenRowStruct(SCHEMA_NAME);
		if (genericEngineGrs != null && !genericEngineGrs.isEmpty()) {
			potentialName = (String) genericEngineGrs.get(0);
		}

		if (potentialName == null || (potentialName = potentialName.trim()).isEmpty()) {
			return null;
		}

		return SecurityInsightUtils.makeInsightSchemaNameUnique(projectId, potentialName);
	}

	/**
	 * Returns the schema name of an existing insight: the schemaName key, made
	 * unique within the project, else the name the insight already has.
	 *
	 * @param projectId         the project of the insight
	 * @param existingInsightId the id the insight is saved with
	 * @return the schema name, or null when there is no project
	 */
	protected String getUserSchemaNameOrExistingSchemaName(String projectId, String existingInsightId) {
		if (projectId == null) {
			return null;
		}
		GenRowStruct genericEngineGrs = this.store.getGenRowStruct(SCHEMA_NAME);
		if (genericEngineGrs != null && !genericEngineGrs.isEmpty()) {
			String potentialName = (String) genericEngineGrs.get(0);
			if (potentialName != null && !(potentialName = potentialName.trim()).isEmpty()) {
				return SecurityInsightUtils.makeInsightSchemaNameUnique(projectId, potentialName);
			}
		}

		return SecurityInsightUtils.getInsightSchemaName(projectId, existingInsightId);
	}

}
