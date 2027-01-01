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
package prerna.reactor.utils;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Takes an image of each saved insight of a project, by opening it in a browser
 * without a window, and stores it in the folder of the insight. The user has to
 * be able to edit the project.
 */
public class ImageCaptureReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ImageCaptureReactor.class);

	private static final String CLASS_NAME = ImageCaptureReactor.class.getName();
	protected static final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();

	public ImageCaptureReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.URL.getKey(),
				ReactorKeysEnum.PARAM_KEY.getKey(), ReactorKeysEnum.IMAGE_WAIT_TIME.getKey() };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		logger.info("Starting image capture...");
		logger.info("Operation can take up to 10 seconds to complete");

		organizeKeys();
		String projectId = this.keyValue.get(this.keysToGet[0]);
		String feUrl = this.keyValue.get(this.keysToGet[1]);
		String param = this.keyValue.get(this.keysToGet[2]);
		String sessionId = ThreadStore.getSessionId();
		requireScreenshotAddress(feUrl);
		if (projectId == null || projectId.trim().isEmpty()) {
			throw new IllegalArgumentException("Project is required.");
		}
		if (!SecurityProjectUtils.userCanEditProject(this.insight.getUser(), projectId)) {
			throw new IllegalArgumentException(
					"Project does not exist or user does not have access to edit the project.");
		}

		Integer waitTime = null;
		String waitTimeStr = this.keyValue.get(this.keysToGet[3]);
		if (waitTimeStr != null && !(waitTimeStr = waitTimeStr.trim()).isEmpty()) {
			try {
				waitTime = Integer.parseInt(waitTimeStr);
			} catch (NumberFormatException e) {
				throw new IllegalArgumentException(
						"Invalid wait time option = '" + waitTimeStr + "'. Error is: " + e.getMessage(), e);
			}
		}

		IProject coreProject = Utility.getProject(projectId);
		if (!coreProject.getProjectType().holdsInsights()) {
			throw new IllegalArgumentException("Project " + projectId + " is a " + coreProject.getProjectType()
					+ " project, which does not hold insights");
		}
		// loop through the insights
		List<String> failedInsights = new ArrayList<>();
		IDatabaseEngine insightsEng = coreProject.getInsightDatabase();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(insightsEng,
				"select distinct id from question_id")) {
			while (wrapper.hasNext()) {
				String id = wrapper.next().getValues()[0] + "";
				try {
					runImageCapture(feUrl, projectId, id, param, sessionId, waitTime);
				} catch (Exception e) {
					// one insight without an image does not stop the others
					classLogger.error("Failed to capture the image of insight {} of project {}", id, projectId, e);
					failedInsights.add(id);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to read the insights of project {}", projectId, e);
			throw new IllegalArgumentException("Could not read the insights of project " + projectId, e);
		}

		ClusterUtil.pushProject(projectId);
		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		if (!failedInsights.isEmpty()) {
			noun.addAdditionalReturn(getWarning(
					"The image could not be captured of these insights: " + String.join(", ", failedInsights)));
		}
		return noun;
	}

	/**
	 * Takes the image of a saved insight and stores it in the folder of the
	 * insight.
	 *
	 * @param feUrl     the address of the front end, which has to be one of the web
	 * @param projectId the project of the insight
	 * @param insightId the insight
	 * @param params    the parameters to open the insight with, already encoded, or
	 *                  null for none
	 * @param sessionId the session the browser opens the insight in
	 * @param waitTime  how long the page gets to render, in milliseconds, or null
	 *                  for the default
	 * @throws IllegalArgumentException when there is no such project, or the
	 *                                  address is not one of the web
	 */
	public static void runImageCapture(String feUrl, String projectId, String insightId, String params,
			String sessionId, Integer waitTime) {
		IProject coreProject = Utility.getProject(projectId);
		if (coreProject == null) {
			throw new IllegalArgumentException("Cannot find project = " + projectId);
		}
		runImageCapture(feUrl, coreProject, projectId, insightId, params, sessionId, waitTime);
	}

	/**
	 * Takes the image of a saved insight and stores it in the folder of the
	 * insight. No image is taken when the insight cannot be loaded, or when its
	 * recipe is one that is not cached and there are no parameters.
	 *
	 * @param feUrl       the address of the front end, which has to be one of the
	 *                    web
	 * @param coreProject the project of the insight
	 * @param appId       the id of the project
	 * @param insightId   the insight
	 * @param params      the parameters to open the insight with, already encoded,
	 *                    or null for none
	 * @param sessionId   the session the browser opens the insight in
	 * @param waitTime    how long the page gets to render, in milliseconds, or null
	 *                    for the default
	 * @throws IllegalArgumentException when the address is not one of the web
	 */
	public static void runImageCapture(String feUrl, IProject coreProject, String appId, String insightId,
			String params, String sessionId, Integer waitTime) {
		requireScreenshotAddress(feUrl);
		Insight insight = null;
		try {
			insight = coreProject.getInsight(insightId).get(0);
		} catch (Exception e) {
			classLogger.error("Failed to load insight {} of project {} for its image", insightId, appId, e);
		}
		if (insight == null) {
			return;
		}
		List<String> recipe = insight.getPixelList().getPixelRecipe();
		if (params != null || !PixelUtility.isNotCacheable(recipe)) {
			runHeadlessChrome(feUrl, insight, params, sessionId, waitTime);
		}
	}

	/**
	 * Opens the insight in a browser without a window and saves the image of it. An
	 * insight that is opened with parameters has an image for each set of them, in
	 * a folder below the one of the insight.
	 *
	 * @param feUrl     the address of the front end
	 * @param insight   the insight
	 * @param params    the parameters, already encoded, or null for none
	 * @param sessionId the session the browser opens the insight in
	 * @param waitTime  how long the page gets to render, in milliseconds, or null
	 *                  for the default
	 */
	private static void runHeadlessChrome(String feUrl, Insight insight, String params, String sessionId,
			Integer waitTime) {
		feUrl = feUrl.trim();
		String id = insight.getRdbmsId();
		String projectId = insight.getProjectId();
		String projectName = insight.getProjectName();
		String imageDirStr = "";
		if (params == null) {
			imageDirStr = AssetUtility.getProjectVersionFolder(projectName, projectId) + DIR_SEPARATOR + id;
		} else {
			// params is already encoded, and names a folder below the one of the insight
			Path paramsFolder = Path.of(AssetUtility.getProjectVersionFolder(projectName, projectId), id, "params");
			imageDirStr = Utility.resolveWithin(paramsFolder, params).toString();
		}

		String url = null;
		if (params != null) {
			url = feUrl + "#!/insight?type=multi&engine=" + projectId + "&id=" + id + "&parameters=" + params
					+ "&hideMenu=true&drop=5000&animation=false";
		} else {
			url = feUrl + "#!/insight?type=multi&engine=" + projectId + "&id=" + id
					+ "&hideMenu=true&drop=5000&animation=false";
		}
		insight.getChromeDriver().captureImage(feUrl, url, imageDirStr + DIR_SEPARATOR + "image.png", sessionId,
				waitTime);
	}

}
