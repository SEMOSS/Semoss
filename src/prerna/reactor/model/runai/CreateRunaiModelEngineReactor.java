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
package prerna.reactor.model.runai;

import prerna.auth.User;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.engine.impl.model.runai.RunaiModelStatus;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Creates a SEMOSS OpenAI-compatible Model Engine pointing at an NVIDIA Run:ai
 * inference workload's discovered endpoint and links it with {@code RUNAI_*}
 * metadata for {@code ServedModelGuard} and dynamic Bearer token auth.
 */
public class CreateRunaiModelEngineReactor extends AbstractRunaiReactor {

	static final String ENGINE_NAME = "engineName";
	static final String MODEL_NAME = "modelName";
	static final String ENDPOINT = "endpoint";
	static final String CONTEXT_WINDOW = "contextWindow";
	static final String MAX_TOKENS = "maxTokens";
	static final String APPEND_V1 = "appendV1";
	static final String CATALOG_KEY = "catalogKey";

	public CreateRunaiModelEngineReactor() {
		this.keysToGet = new String[] { WORKLOAD_ID, ENGINE_NAME, MODEL_NAME, ENDPOINT, TEMPLATE_ID, CONTEXT_WINDOW,
				MAX_TOKENS, APPEND_V1, ReactorKeysEnum.GLOBAL.getKey(), PROJECT_ID, CLUSTER_ID, CATALOG_KEY };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		RunaiModelStatus status = service.getModelStatus(getRequiredKey(WORKLOAD_ID, "workload UUID or name"),
				getOptionalKey(PROJECT_ID), getOptionalKey(CLUSTER_ID));
		return result(RunaiModelEngines.create(this.insight, status, getOptionalKey(ENGINE_NAME),
				getOptionalKey(MODEL_NAME), getOptionalKey(ENDPOINT), getOptionalKey(TEMPLATE_ID),
				getIntegerKey(CONTEXT_WINDOW), getIntegerKey(MAX_TOKENS), getBooleanKey(APPEND_V1, true),
				getBooleanKey(ReactorKeysEnum.GLOBAL.getKey(), false), getOptionalKey(CATALOG_KEY)));
	}

	@Override
	public String getReactorDescription() {
		return "Creates a SEMOSS OpenAI-compatible model engine wired to a Run:ai inference endpoint with guard and auth metadata. Admins only";
	}
}
