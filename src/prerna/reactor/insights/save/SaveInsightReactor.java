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
package prerna.reactor.insights.save;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cache.InsightCacheUtility;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.InsightAdministrator;
import prerna.om.PixelList;
import prerna.project.api.IProject;
import prerna.query.parsers.ParamStruct;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.insights.AbstractInsightReactor;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserTrackingUtils;
import prerna.util.AssetUtility;
import prerna.util.FileSystemUtil;
import prerna.util.MosfetSyncHelper;
import prerna.util.Utility;
import prerna.util.git.GitPushUtils;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.GitUtils;
import prerna.util.insight.InsightUtility;

/**
 * Saves a new insight in a project, with the recipe that is passed in or else
 * the steps of the insight the user is working in. The files of the insight go
 * to its folder in the project, which is committed to git and pushed to cloud
 * storage. The user has to be able to edit the project.
 */
public class SaveInsightReactor extends AbstractInsightReactor {

	private static final Logger classLogger = LogManager.getLogger(SaveInsightReactor.class);
	private static final String CLASS_NAME = SaveInsightReactor.class.getName();

	public SaveInsightReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.INSIGHT_NAME.getKey(),
				ReactorKeysEnum.LAYOUT_KEY.getKey(), ReactorKeysEnum.GLOBAL.getKey(), ReactorKeysEnum.RECIPE.getKey(),
				ReactorKeysEnum.PARAM_KEY.getKey(), ReactorKeysEnum.DESCRIPTION.getKey(), ReactorKeysEnum.TAGS.getKey(),
				ReactorKeysEnum.IMAGE.getKey(), CACHEABLE, CACHE_MINUTES, CACHE_ENCRYPT, SCHEMA_NAME };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = this.getLogger(CLASS_NAME);
		// get the recipe for the insight
		// need the engine name and id that has the recipe
		boolean savingThisInsight = false;
		String projectId = getProject();

		User user = this.insight.getUser();
		if (!SecurityProjectUtils.userCanEditProject(this.insight.getUser(), projectId)) {
			throw new IllegalArgumentException("User does not have permission to add insights in the project");
		}

		// Get the user's email
		AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
		String email = accessToken.getEmail();
		String author = accessToken.getUsername();

		String insightName = getInsightName();
		if (insightName == null || (insightName = insightName.trim()).isEmpty()) {
			throw new IllegalArgumentException("Need to define the insight name");
		}

		if (SecurityInsightUtils.insightNameExists(projectId, insightName) != null) {
			throw new IllegalArgumentException("Insight name already exists");
		}

		String schemaName = getUserSchemaNameOrDefaultAndValidate(projectId, insightName);

		PixelList insightPixelList = null;
		List<String> recipeToSave = getRecipe();
		List<String> recipeIds = null;
		List<String> additionalSteps = null;
		List<ParamStruct> params = null;
		Set<String> queriedDatabaseIds = null;

		String layout = getLayout();
		boolean global = getGlobal();
		if (global && AbstractSecurityUtils.adminOnlyInsightSetPublic()) {
			if (!SecurityAdminUtils.userIsAdmin(user)) {
				throw new IllegalArgumentException("Only an admin can set an insight as public");
			}
		}
		Boolean cacheable = getUserDefinedCacheable();
		if (cacheable == null) {
			cacheable = Utility.getApplicationCacheInsight();
		}
		Integer cacheMinutes = getUserDefinedCacheMinutes();
		if (cacheMinutes == null) {
			cacheMinutes = Utility.getApplicationCacheInsightMinutes();
		}
		String cacheCron = getUserDefinedCacheCron();
		if (cacheCron == null || cacheCron.isEmpty()) {
			cacheCron = Utility.getApplicationCacheCron();
		}
		Boolean cacheEncrypt = getUserDefinedCacheEncrypt();
		if (cacheEncrypt == null) {
			cacheEncrypt = Utility.getApplicationCacheEncrypt();
		}
		// we cache on open insight, not on save
		ZonedDateTime cachedOn = null;

		// saving an empty recipe?
		if (recipeToSave == null || recipeToSave.isEmpty()) {
			savingThisInsight = true;
			// optimize the recipe
			insightPixelList = PixelUtility.getOptimizedPixelList(this.insight);

			recipeToSave = insightPixelList.getPixelRecipe();
			recipeIds = insightPixelList.getPixelIds();

			// now add the additional pixel steps on save
			int counter = 0;
			additionalSteps = PixelUtility.getMetaInsightRecipeSteps(this.insight, insightPixelList);
			for (String step : additionalSteps) {
				recipeToSave.add(step);
				// in case we are saving a not run recipe like forms
				if (recipeIds != null) {
					recipeIds.add(counter++ + "_additionalStep");
				}
			}
			params = InsightUtility.getInsightParams(this.insight);
			queriedDatabaseIds = this.insight.getQueriedDatabaseIds();
		} else {
			// the caller passed the recipe, so its databases are read from its pixels
			queriedDatabaseIds = PixelUtility.getDatabaseIds(user, recipeToSave);
		}

		IProject project = Utility.getProject(projectId);
		if (!project.getProjectType().holdsInsights()) {
			throw new IllegalArgumentException("Project " + projectId + " is a " + project.getProjectType()
					+ " project, which does not hold insights");
		}

		// pull the insights db again incase someone just saved something
		ClusterUtil.pullProjectFolder(project,
				AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId));

		// get an updated recipe if there are files used
		// and save the files in the correct location
		// get the new insight id
		String newInsightId = UUID.randomUUID().toString();
		if (insightPixelList != null) {
			try {
				// if we are saving a saved insight as another insight
				// do not delete the file from this insight
				if (saveFilesInInsight(insightPixelList, projectId, project.getProjectName(), newInsightId,
						!this.insight.isSavedInsight(), this.insight.getPixelList())) {
					// need to pull the new saved recipe
					recipeToSave = insightPixelList.getPixelRecipe();
				}
			} catch (Exception e) {
				throw new IllegalArgumentException(
						"An error occurred trying to identify file based sources to parameterize. The source error message is: "
								+ e.getMessage(),
						e);
			}
		}

		// put the parameters of the insight into the recipe
		if (params != null && !params.isEmpty()) {
			try {
				recipeToSave = PixelUtility.parameterizeRecipe(this.insight, recipeToSave, recipeIds, params,
						insightName);
			} catch (Exception e) {
				classLogger.error("Failed to parameterize the recipe of insight {} in project {}",
						Utility.cleanLogString(insightName), projectId, e);
				throw new IllegalArgumentException(
						"An error occurred trying to parameterize the insight recipe. The source error message is: "
								+ e.getMessage(),
						e);
			}
		}

		// to append preApplied parameters to the save recipe
		recipeToSave = PixelUtility.appendPreAppliedParameter(this.insight, recipeToSave);

		int stepCounter = 1;
		// add the recipe to the insights database
		InsightAdministrator admin = new InsightAdministrator(project.getInsightDatabase());
		logger.info("{}) Add insight {} to rdbms store...", stepCounter, Utility.cleanLogString(insightName));
		admin.addInsight(newInsightId, insightName, layout, recipeToSave, global, cacheable, cacheMinutes, cacheCron,
				cachedOn, cacheEncrypt, schemaName);
		logger.info("{}) Done...", stepCounter);
		stepCounter++;

		String description = getDescription();
		List<String> tags = getTags();

		logger.info("{}) Register insight...", stepCounter);
		registerInsightAndMetadata(project, newInsightId, insightName, layout, global, cacheable, cacheMinutes,
				cacheCron, cachedOn, cacheEncrypt, recipeToSave, description, tags,
				this.insight.getVarStore().getFrames(), queriedDatabaseIds, schemaName);
		logger.info("{}) Done...", stepCounter);
		stepCounter++;

		// what could not be saved next to the insight itself, which the user is told
		List<String> warnings = new ArrayList<>();

		// Move assets to new insight folder
		File tempInsightFolder = new File(this.insight.getInsightFolder());
		File newInsightFolder = new File(AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId)
				+ DIR_SEPARATOR + newInsightId);
		if (tempInsightFolder.exists()) {
			try {
				logger.info("{}) Moving assets...", stepCounter);
				FileSystemUtil.copyDirectory(tempInsightFolder, newInsightFolder, tempInsightFolder.getPath());
				logger.info("{}) Done...", stepCounter);
			} catch (IOException e) {
				SaveInsightReactor.classLogger.error("Failed to copy the assets of insight {} from {} to {}",
						newInsightId, tempInsightFolder, newInsightFolder, e);
				logger.info("{}) Unable to move assets...", stepCounter);
				warnings.add("The insight is saved, but its files could not be copied to it");
			}
		} else {
			logger.info("{}) No asset folder exists to move...", stepCounter);
		}
		stepCounter++;
		// delete the cache folder for the new insight
		InsightCacheUtility.deleteCache(project.getProjectId(), project.getProjectName(), newInsightId, null, false);

		// write recipe to file
		// force = true to delete any existing mosfet files that were pulled from asset
		// folder
		logger.info("{}) Add recipe to file...", stepCounter);
		try {
			MosfetSyncHelper.makeMosfitFile(project.getProjectId(), project.getProjectName(), newInsightId, insightName,
					layout, recipeToSave, global, cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt,
					description, tags, schemaName, true);
			logger.info("{}) Done...", stepCounter);
		} catch (IOException e) {
			SaveInsightReactor.classLogger.error("Failed to write the mosfet file of insight {} in project {}",
					newInsightId, projectId, e);
			logger.info("{}) Unable to save recipe file...", stepCounter);
			warnings.add("The insight is saved, but its recipe file could not be written");
		}
		stepCounter++;

		// get file we are saving as an image
		String imageFile = getImage();
		if (imageFile != null && !imageFile.trim().isEmpty()) {
			logger.info("{}) Storing insight image...", stepCounter);
			storeImageFromFile(imageFile, newInsightId, project.getProjectId(), project.getProjectName());
			logger.info("{}) Done...", stepCounter);
			stepCounter++;
		}

		// adding insight files to git
		try (Stream<Path> walk = Files.walk(Paths.get(newInsightFolder.toURI()))) {
			String projectVersion = AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId);
			// grab relative file paths
			List<String> files = walk
					.map(x -> newInsightId + DIR_SEPARATOR
							+ newInsightFolder.toURI().relativize(new File(x.toString()).toURI()).getPath().toString())
					.collect(Collectors.toList());
			logger.info("{}) Adding insight to git...", stepCounter);
			GitRepoUtils.addSpecificFiles(projectVersion, files);
			GitRepoUtils.commitAddedFiles(projectVersion,
					GitUtils.getDateMessage("Saved insight '" + newInsightId + "' (" + insightName + ") on"), author,
					email);
			AuthProvider projectGitProvider = project.getGitProvider();
			if (user != null && projectGitProvider != null && user.getAccessToken(projectGitProvider) != null) {
				List<Map<String, String>> remotes = GitRepoUtils.listConfigRemotes(projectVersion);
				if (remotes != null && !remotes.isEmpty()) {
					AccessToken userToken = user.getAccessToken(projectGitProvider);
					String token = userToken.getAccess_token();
					for (Map<String, String> thisRemote : remotes) {
						GitPushUtils.push(projectVersion, thisRemote.get("url"), null, token, projectGitProvider, 1);
					}
				}
			}
			logger.info("{}) Done...", stepCounter);
		} catch (Exception e) {
			SaveInsightReactor.classLogger.error("Failed to add insight {} to the git history of project {}",
					newInsightId, projectId, e);
			logger.info("{}) Unable to add insight to git...", stepCounter);
		}
		stepCounter++;

		// update the workspace cache for the saved insight
		this.insight.setProjectId(projectId);
		this.insight.setProjectName(project.getProjectName());
		this.insight.setRdbmsId(newInsightId);
		this.insight.setInsightName(insightName);
		// this is to reset it
		this.insight.setInsightFolder(null);
		this.insight.setAppFolder(null);

		// add to the users opened insights
		if (savingThisInsight && this.insight.getUser() != null) {
			this.insight.getUser().addOpenInsight(projectId, newInsightId, this.insight.getInsightId());
		}

		// push only the insight folder
		ClusterUtil.pushProjectFolder(project,
				AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId), newInsightId);

		Map<String, Object> returnMap = new HashMap<String, Object>();
		// TODO: delete app_ and only send project_
		returnMap.put("app_insight_id", newInsightId);
		returnMap.put("app_name", project.getProjectName());
		returnMap.put("app_id", projectId);

		returnMap.put("name", insightName);
		returnMap.put("project_insight_id", newInsightId);
		returnMap.put("project_name", project.getProjectName());
		returnMap.put("project_id", projectId);
		returnMap.put("recipe", recipeToSave);
		returnMap.put("cacheable", cacheable);
		returnMap.put("cacheMinutes", cacheMinutes);
		returnMap.put("cacheCron", cacheCron);
		returnMap.put("cacheEncrypt", cacheEncrypt);
		returnMap.put("isPublic", global);
		NounMetadata noun = new NounMetadata(returnMap, PixelDataType.CUSTOM_DATA_STRUCTURE,
				PixelOperationType.SAVE_INSIGHT);
		for (String warning : warnings) {
			noun.addAdditionalReturn(getWarning(warning));
		}
		return noun;
	}

	/**
	 * Adds a new insight to the security database, with the user as its creator,
	 * and saves its description, tags and frames.
	 *
	 * @param project            the project of the insight
	 * @param insightIdToSave    the id of the insight
	 * @param insightName        the name of the insight
	 * @param layout             the layout of the insight
	 * @param global             whether the insight is public
	 * @param cacheable          whether the insight is cached
	 * @param cacheMinutes       how long the cache is used, in minutes
	 * @param cacheCron          the schedule that renews the cache, or null for
	 *                           none
	 * @param cachedOn           when the insight was last cached, or null for never
	 * @param cacheEncrypt       whether the cache is encrypted
	 * @param recipe             the pixels of the insight
	 * @param description        the description, or null for none
	 * @param tags               the tags, or null for none
	 * @param insightFrames      the frames of the insight, or null for none
	 * @param queriedDatabaseIds the databases the insight reads, which are counted
	 *                           as used
	 * @param schemaName         the name of the schema
	 */
	private void registerInsightAndMetadata(IProject project, String insightIdToSave, String insightName, String layout,
			boolean global, boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn,
			boolean cacheEncrypt, List<String> recipe, String description, List<String> tags,
			Set<ITableDataFrame> insightFrames, Set<String> queriedDatabaseIds, String schemaName) {
		String projectId = project.getProjectId();
		SecurityInsightUtils.addInsight(this.insight.getUser(), projectId, insightIdToSave, insightName, global, layout,
				cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, recipe, schemaName);
		if (this.insight.getUser() != null) {
			SecurityInsightUtils.addUserInsightCreator(this.insight.getUser(), projectId, insightIdToSave);
		}
		InsightAdministrator admin = new InsightAdministrator(project.getInsightDatabase());
		if (description != null) {
			admin.updateInsightDescription(insightIdToSave, description);
			SecurityInsightUtils.updateInsightDescription(this.insight.getUser(), projectId, insightIdToSave,
					description);
		}
		if (tags != null) {
			admin.updateInsightTags(insightIdToSave, tags);
			SecurityInsightUtils.updateInsightTags(this.insight.getUser(), projectId, insightIdToSave, tags);
		}
		if (insightFrames != null && !insightFrames.isEmpty()) {
			SecurityInsightUtils.updateInsightFrames(this.insight.getUser(), projectId, insightIdToSave, insightFrames);
		}
		// keep track of any engines used
		UserTrackingUtils.addEngineUsage(queriedDatabaseIds, insightIdToSave, projectId);
	}

	/**
	 * Marks the tool as one that asks the user before it runs and shows in the
	 * sidebar.
	 *
	 * @return the MCP metadata of the tool
	 */
	@Override
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = new HashMap<>();
		// an agent asks the user before it saves an insight
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		// sidebar to view default json for reactor input+output
		meta.put(MCPUtility.UI_DISPLAY_LOCATION, MCPUtility.MCPDisplayOption.SIDEBAR.getValue());
		return meta;
	}
}
