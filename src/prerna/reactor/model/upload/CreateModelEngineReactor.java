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
package prerna.reactor.model.upload;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.ModelCapabilityEnum;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.ModelRouterEngine;
import prerna.reactor.AbstractReactor;
import prerna.reactor.security.CatalogDependencyDerivation;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.PythonVariableValidator;
import prerna.util.Settings;
import prerna.util.StaticModelMetadataCatalog;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public class CreateModelEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateModelEngineReactor.class);

	private static final String CATALOG_NAME_KEYS = ReactorKeysEnum.CATALOG_NAME.getKey() + ","
			+ ReactorKeysEnum.MODEL.getKey();
	/** The model detail with the tags of the new model, as text or a list */
	private static final String TAG_DETAIL = "TAG";
	/**
	 * The tag the model pickers find a model by: chats, agents and automations
	 * offer the models tagged text-generation, and the vector database forms the
	 * ones tagged embeddings. A model router offers the models tagged
	 * text-generation or not at all, so the reranking tag keeps those models out
	 */
	private static final Map<String, String> TAG_BY_CAPABILITY = Map.of(ModelCapabilityEnum.TEXT_GENERATION.name(),
			"text-generation", ModelCapabilityEnum.EMBEDDING.name(), "embeddings", ModelCapabilityEnum.RERANKING.name(),
			"reranking");
	/**
	 * The tag of a model that is answered on the person's own computer. It
	 * generates text, but only for work started where its command can answer, so it
	 * is offered there by this tag and not to every chat, agent and automation
	 */
	private static final String DESKTOP_TAG = "desktop-cli";
	/** The capability of the model types that are made for one use */
	private static final Map<String, String> CAPABILITY_BY_MODEL_TYPE = Map.of(
			ModelTypeEnum.TEXT_GENERATION.getModelName(), ModelCapabilityEnum.TEXT_GENERATION.name(),
			ModelTypeEnum.MODEL_ROUTER.getModelName(), ModelCapabilityEnum.TEXT_GENERATION.name(),
			ModelTypeEnum.TEXT_EMBEDDINGS.getModelName(), ModelCapabilityEnum.EMBEDDING.name(),
			ModelTypeEnum.RERANK.getModelName(), ModelCapabilityEnum.RERANKING.name());

	public CreateModelEngineReactor() {
		this.keysToGet = new String[] { CATALOG_NAME_KEYS, ReactorKeysEnum.MODEL_DETAILS.getKey(),
				ReactorKeysEnum.GLOBAL.getKey() };
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();

		// throw error is user doesn't have rights to publish new databases
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(this.insight.getUser())) {
			throwUserNotPublisherError();
		}

		// When adding model engines is kept for admins, a user who is not an admin
		// is refused
		if (CatalogAdminSettings.adminOnly(Resource.MODEL, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();

		String modelName = getModelName();
		// if model name is not valid, throw error
		if (!Utility.validateName(modelName)) {
			// error and redirect to try again
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		// The static catalog fills in what the caller left out and the values are
		// validated; the description and tags are saved as engine metadata,
		// everything else goes to MODELMETADATA, and the smss gets only the
		// properties it keeps
		Map<String, Object> suppliedModelDetails = new LinkedHashMap<>(getModelDetails());
		StaticModelMetadataCatalog.applyStaticDefaults(suppliedModelDetails);
		Map<String, Object> modelMetadata = SecurityModelMetadataUtils.normalizeModelDetails(suppliedModelDetails);
		Map<String, Object> engineMetadata = takeEngineMetadata(modelMetadata);
		Map<String, Object> modelDetails = SecurityModelMetadataUtils.getModelEngineProperties(modelMetadata);
		boolean global = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.GLOBAL.getKey()) + "");

		NounMetadata warning = null;
		// When making models public is kept for admins, a public request from a
		// user who is not an admin creates a private engine and returns a warning
		if (global) {
			if (CatalogAdminSettings.adminOnly(IEngine.CATALOG_TYPE.MODEL, Operation.SET_PUBLIC)
					&& !SecurityAdminUtils.userIsAdmin(user)) {
				warning = NounMetadata.getWarningNounMessage(
						"Public access can only be enabled by administrators. This item will be created as private.");
				global = false;
			}
		}

		String modelTypeStr = (String) modelDetails.get(IModelEngine.MODEL_TYPE);
		if (modelTypeStr == null || (modelTypeStr = modelTypeStr.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define the model type");
		}
		ModelTypeEnum modelType = null;
		try {
			modelType = ModelTypeEnum.getEnumFromName(modelTypeStr);
		} catch (Exception e) {
			throw new IllegalArgumentException("Invalid model type " + modelTypeStr);
		}

		if (modelDetails.containsKey(Settings.VAR_NAME)) {
			// need to validate this is alphanumeric underscore and does not start with a
			// number
			String varName = (String) modelDetails.get(Settings.VAR_NAME);
			if (!PythonVariableValidator.isValidPythonVariableName(varName)) {
				throw new IllegalArgumentException("The variable '" + varName
						+ "' is not a valid variable name. It must be alphanumeric underscore, cannot start with a digit, and cannot be a reserved word.");
			}
		}

		String modelId = UUID.randomUUID().toString();
		File tempSmss = null;
		File smssFile = null;
		File specificEngineFolder = null;
		IModelEngine model = null;
		try {
			// validate engine
			UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.MODEL, user, modelName, modelId);
			specificEngineFolder = UploadUtilities.generateSpecificEngineFolder(IEngine.CATALOG_TYPE.MODEL, modelId,
					modelName);

			String modelClass = modelType.getModelClass();
			model = (IModelEngine) Class.forName(modelClass).newInstance();
			tempSmss = UploadUtilities.createTemporaryModelSmss(modelId, modelName, modelClass, modelDetails);

			// store in DIHelper so that when we move temp smss to smss it doesn't try to
			// reload again
			UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(modelId, tempSmss.getAbsolutePath());
			// Limits are stored only in MODELMETADATA and must exist before open.
			SecurityModelMetadataUtils.upsertModelMetadata(modelId, modelMetadata);
			model.open(tempSmss.getAbsolutePath());

			smssFile = new File(tempSmss.getAbsolutePath().replace(".temp", ".smss"));
			FileUtils.copyFile(tempSmss, smssFile);
			tempSmss.delete();
			model.setSmssFilePath(smssFile.getAbsolutePath());
			UploadUtilities.addEngineToDIHelper(modelId, modelName, model, smssFile);
			SecurityEngineUtils.addEngine(modelId, global, user);
			Object routerConfig = modelDetails.get(ModelRouterEngine.ROUTER_CONFIG_JSON);
			// A router's config names the models it sends to, which are saved as
			// its dependencies
			if (routerConfig instanceof String routerJson) {
				CatalogDependencyDerivation.syncRouterJson(user, modelId, routerJson);
			}
			if (!engineMetadata.isEmpty()) {
				SecurityEngineUtils.updateEngineMetadata(user, modelId, engineMetadata);
			}

			SecurityEngineUtils.addEngineOwner(user, modelId);

			ClusterUtil.pushEngine(modelId);
			UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.MODEL_CREATE, AuditTargetType.MODEL, modelId,
					modelName, Map.of("global", global, "modelType", modelType.getModelName()));
		} catch (Exception e) {
			classLogger.error("Failed to create model engine {} ({})", modelName, modelId, e);
			UploadUtilities.cleanUpCreateNewError(model, modelId, tempSmss, smssFile, specificEngineFolder);
			// cleanUpCreateNewError leaves the security database alone, so the
			// engine's rows there, its model metadata included, are deleted here
			if (SecurityEngineUtils.containsEngineId(modelId)) {
				SecurityEngineUtils.deleteEngine(user, modelId);
			}
			throw new IllegalArgumentException("Unable to create model engine " + modelName, e);
		}

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), modelId);
		NounMetadata retNoun = new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP,
				PixelOperationType.MARKET_PLACE_ADDITION);
		if (warning != null) {
			retNoun.addAdditionalReturn(warning);
		}
		return retNoun;

	}

	/**
	 * Takes what is saved as engine metadata out of the model details: the
	 * description and the tags. The tags are the ones given and the one the model
	 * pickers look for.
	 *
	 * @param modelDetails the normalized model details, which lose both
	 * @return the engine metadata to save, with only the values there are
	 */
	private static Map<String, Object> takeEngineMetadata(Map<String, Object> modelDetails) {
		Map<String, Object> engineMetadata = new LinkedHashMap<>();
		Object description = modelDetails.remove(Constants.DESCR);
		if (description != null) {
			engineMetadata.put(Constants.DESCRIPTION, description);
		}
		Set<String> tags = new LinkedHashSet<>(ValueUtils.splitValues(modelDetails.remove(TAG_DETAIL), true));
		String pickerTag = getPickerTag(modelDetails);
		if (pickerTag != null) {
			tags.add(pickerTag);
		}
		if (!tags.isEmpty()) {
			engineMetadata.put(Constants.TAG, new ArrayList<>(tags));
		}
		return engineMetadata;
	}

	/**
	 * Returns the tag the model pickers find a model by.
	 *
	 * @param modelDetails the normalized model details
	 * @return the tag, or null for a model that does not chat, embed or rerank
	 */
	private static String getPickerTag(Map<String, Object> modelDetails) {
		String capability = ValueUtils.trimToNull(modelDetails.get(Constants.MODEL_CAPABILITY));
		String modelType = ValueUtils.trimToNull(modelDetails.get(IModelEngine.MODEL_TYPE));
		if (ModelTypeEnum.DESKTOP_CLI.getModelName().equalsIgnoreCase(modelType)) {
			return DESKTOP_TAG;
		}
		// A model router and a self hosted chat model are created without a
		// capability, and their model type says what they are for
		if (capability == null && modelType != null) {
			capability = CAPABILITY_BY_MODEL_TYPE.get(modelType.toUpperCase(Locale.ROOT));
		}
		return capability == null ? null : TAG_BY_CAPABILITY.get(capability);
	}

	/**
	 * 
	 * @return
	 */
	private String getModelName() {
		List<String> strValues = getListStringForAliasedKey(CATALOG_NAME_KEYS);
		if (!strValues.isEmpty()) {
			return strValues.get(0).trim();
		}

		strValues = this.curRow.getAllStrValues();
		if (strValues != null && !strValues.isEmpty()) {
			return strValues.get(0).trim();
		}

		throw new NullPointerException("Must define the name of the new model engine");
	}

	/**
	 * 
	 * @return
	 */
	private Map<String, Object> getModelDetails() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.MODEL_DETAILS.getKey());
		if (grs != null && !grs.isEmpty()) {
			List<NounMetadata> mapNouns = grs.getNounsOfType(PixelDataType.MAP);
			if (mapNouns != null && !mapNouns.isEmpty()) {
				return (Map<String, Object>) mapNouns.get(0).getValue();
			}
		}

		List<NounMetadata> mapNouns = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapNouns != null && !mapNouns.isEmpty()) {
			return (Map<String, Object>) mapNouns.get(0).getValue();
		}

		throw new NullPointerException("Must define the properties for the new model engine");
	}

}
