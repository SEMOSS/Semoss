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
package prerna.reactor.security;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.SmssFile;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.EngineSyncUtility;
import prerna.util.InternalUtility;
import prerna.util.StaticModelMetadataCatalog;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Changes the provider model id a model engine calls: the {@code MODEL} value
 * of its smss, which the engine sends its provider on every call. With a secret
 * store, the id is saved there, as every smss save does, since an engine reads
 * those values over its smss file when it opens; without one, it is saved in the
 * smss file. The engine closes so its next use opens it with the new id, and in
 * a cluster the other nodes close it too, pulling the new smss file when the file
 * changed. The engine's stored model id changes with
 * it and the catalog entry picked for the old id is cleared
 * ({@link SecurityModelMetadataUtils#setModelId(String, String)}). The result
 * names the catalog entry the new id resolves to, if any, so the caller can
 * offer that entry's settings. Only the engine's owners can change the id, as
 * with every change to an engine's smss.
 * <p>
 * The id is written into the smss as it is, and the python model engines put it
 * inside a quoted string of their start script, so it may hold only the
 * characters provider model ids use.
 */
public class SetModelIdReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(SetModelIdReactor.class);

	private static final int MAX_MODEL_ID_LENGTH = 255;
	private static final Pattern MODEL_ID_PATTERN = Pattern.compile("[A-Za-z0-9._:/@+-]+");
	private static final String MODEL_ID_CHARACTERS = "letters, digits and . _ - : / @ +";

	private static final String ENGINE_ID_OUTPUT = "engineId";
	private static final String MODEL_ID_OUTPUT = "modelId";
	private static final String PREVIOUS_MODEL_ID_OUTPUT = "previousModelId";
	private static final String CATALOG_KEY_OUTPUT = "catalogKey";

	private static final String METADATA_MODEL_ID_KEY = "modelId";

	/**
	 * Where {@link #saveModelId(String, String)} saved a model id, and the id it
	 * replaced.
	 *
	 * @param previousModelId the model id the engine called before, or null when it
	 *                        had none
	 * @param inSecretStore   whether the id is saved in the secret store, which
	 *                        leaves the smss file as it was
	 */
	private record SavedModelId(String previousModelId, boolean inSecretStore) {
	}

	public SetModelIdReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.MODEL_ID.getKey() };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String engineId = ValueUtils.requireNonBlank(this.keyValue.get(ReactorKeysEnum.ENGINE.getKey()),
				"Must input a model engine id");
		if (!SecurityEngineUtils.userIsOwner(user, engineId)) {
			throw new IllegalArgumentException("Engine " + engineId
					+ " does not exist or user does not have permissions to change its model id. "
					+ "User must be the owner to perform this function.");
		}
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		if (typeAndSubtype[0] != IEngine.CATALOG_TYPE.MODEL) {
			throw new IllegalArgumentException("Engine " + engineId + " is not a model engine");
		}
		if (ModelTypeEnum.MODEL_ROUTER.toString().equals(typeAndSubtype[1])) {
			throw new IllegalArgumentException("Engine " + engineId
					+ " is a model router, which calls the models of its routes and has no model id of its own");
		}
		String modelId = requireValidModelId(this.keyValue.get(ReactorKeysEnum.MODEL_ID.getKey()));

		SavedModelId saved;
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		try {
			saved = saveModelId(engineId, modelId);
			if (!modelId.equals(saved.previousModelId())) {
				EngineSyncUtility.closeLoadedEngine(engineId);
			}
		} finally {
			lock.unlock();
		}

		String previousModelId = saved.previousModelId();
		boolean changed = !modelId.equals(previousModelId);
		if (changed || !modelId.equals(getStoredModelId(engineId))) {
			SecurityModelMetadataUtils.setModelId(engineId, modelId);
		}
		if (changed) {
			Map<String, Object> details = new LinkedHashMap<>();
			details.put("field", MODEL_ID_OUTPUT);
			details.put(MODEL_ID_OUTPUT, modelId);
			if (previousModelId != null) {
				details.put(PREVIOUS_MODEL_ID_OUTPUT, previousModelId);
			}
			UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_METADATA_UPDATE,
					AuditTargetType.MODEL, engineId, SecurityEngineUtils.getEngineDisplayNameForId(engineId), details);
			if (saved.inSecretStore()) {
				ClusterUtil.publishEngineClose(engineId);
			} else {
				ClusterUtil.pushEngineSmss(engineId);
			}
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put(ENGINE_ID_OUTPUT, engineId);
		result.put(MODEL_ID_OUTPUT, modelId);
		result.put(PREVIOUS_MODEL_ID_OUTPUT, previousModelId);
		result.put(CATALOG_KEY_OUTPUT, findCatalogKey(modelId));
		NounMetadata noun = new NounMetadata(result, PixelDataType.MAP);
		noun.addAdditionalReturn(NounMetadata.getSuccessNounMessage(
				changed ? "The engine now calls " + modelId + ". It restarts on its next use."
						: "The engine already calls " + modelId + "."));
		return noun;
	}

	/**
	 * Read a model id from the caller, trimmed, and check that it can be written
	 * into an smss and a python start script as it is.
	 *
	 * @param value the model id the caller passed
	 * @return the model id, trimmed
	 * @throws IllegalArgumentException when it is blank, too long, or holds a
	 *                                  character provider model ids do not use
	 */
	private static String requireValidModelId(String value) {
		String modelId = ValueUtils.requireNonBlank(value, "Must input a model id");
		if (modelId.length() > MAX_MODEL_ID_LENGTH) {
			throw new IllegalArgumentException("A model id can be at most " + MAX_MODEL_ID_LENGTH + " characters");
		}
		if (!MODEL_ID_PATTERN.matcher(modelId).matches()) {
			throw new IllegalArgumentException("A model id can hold only " + MODEL_ID_CHARACTERS);
		}
		return modelId;
	}

	/**
	 * Save a model id as the engine's {@code MODEL} where an smss save would put
	 * it: in the secret store when one is configured, which the engine reads over
	 * its smss file when it opens, otherwise in the smss file. Nothing is written
	 * when the engine already calls the id. The caller holds the engine lock.
	 *
	 * @param engineId the model engine
	 * @param modelId  the model id to save
	 * @return the model id the engine called before, the secret store's when it
	 *         holds one, otherwise the smss file's, and where the id is saved
	 * @throws IllegalArgumentException when the engine has no smss file
	 * @throws IllegalStateException    when the secret store or the file cannot be
	 *                                  written
	 */
	private static SavedModelId saveModelId(String engineId, String modelId) {
		String smssPath = InternalUtility.getEngineSmssPath(engineId);
		if (smssPath == null || !new File(smssPath).isFile()) {
			throw new IllegalArgumentException("Engine " + engineId + " has no smss file to change");
		}
		Properties smssProp = Utility.loadProperties(smssPath);
		String fileModelId = ValueUtils.trimToNull(smssProp.getProperty(Constants.MODEL));

		ISecrets secretStore = SecretsFactory.getSecretConnector();
		if (secretStore == null) {
			if (!modelId.equals(fileModelId)) {
				try {
					SmssFile.update(Path.of(smssPath), Constants.MODEL, modelId);
				} catch (IOException e) {
					throw new IllegalStateException("Failed to save the model id in the smss of engine " + engineId,
							e);
				}
			}
			return new SavedModelId(fileModelId, false);
		}

		String engineName = smssProp.getProperty(Constants.ENGINE_ALIAS);
		Map<String, Object> secrets = secretStore.getEngineSecrets(IEngine.CATALOG_TYPE.MODEL, engineId, engineName);
		Map<String, Object> updatedSecrets = secrets == null ? new HashMap<>() : new HashMap<>(secrets);
		String previousModelId = updatedSecrets.containsKey(Constants.MODEL)
				? ValueUtils.trimToNull(updatedSecrets.get(Constants.MODEL))
				: fileModelId;
		if (!modelId.equals(previousModelId)) {
			updatedSecrets.put(Constants.MODEL, modelId);
			if (!secretStore.writeEngineSecrets(IEngine.CATALOG_TYPE.MODEL, engineId, engineName, updatedSecrets)) {
				throw new IllegalStateException(
						"Failed to save the model id of engine " + engineId + " in the secret store");
			}
		}
		return new SavedModelId(previousModelId, true);
	}

	/**
	 * The model id the engine's model metadata holds, which the model settings and
	 * the prices its usage limits count at read.
	 *
	 * @param engineId the model engine
	 * @return the stored model id, or null when there is none
	 */
	private static String getStoredModelId(String engineId) {
		Map<String, Object> metadata = SecurityModelMetadataUtils.getModelMetadata(engineId);
		return metadata == null ? null : ValueUtils.trimToNull(metadata.get(METADATA_MODEL_ID_KEY));
	}

	/**
	 * The model catalog entry a model id resolves to. The id is already saved when
	 * this runs and the entry only tells the caller which settings it can offer, so
	 * a catalog that cannot be read gives no entry.
	 *
	 * @param modelId the model id
	 * @return the exact catalog key, or null when the catalog has no entry for it
	 */
	private static String findCatalogKey(String modelId) {
		Path metadataFile = StaticModelMetadataCatalog.getMetadataFile();
		if (!Files.isRegularFile(metadataFile)) {
			return null;
		}
		try {
			return StaticModelMetadataCatalog.findModelKey(metadataFile, modelId);
		} catch (RuntimeException e) {
			classLogger.warn("Unable to look up model {} in the model catalog", Utility.cleanLogString(modelId), e);
			return null;
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Changes the provider model id a model engine calls, the MODEL value of its smss, and "
						+ "saves it as the engine's model id, clearing the model catalog entry picked for the old id. "
						+ "The engine restarts on its next use. Only the engine's owners can change it")
				.key(ReactorKeysEnum.ENGINE, "The id of the model engine")
				.key(ReactorKeysEnum.MODEL_ID, "The provider model id the engine is to call, such as "
						+ "claude-sonnet-5-5. It may hold only " + MODEL_ID_CHARACTERS)
				.output(Map.class, "The engine id, its new and previous model ids, and the model catalog entry the "
						+ "new id resolves to, or null when the catalog has none");
	}
}
