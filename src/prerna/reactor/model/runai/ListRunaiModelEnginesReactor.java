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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.engine.impl.model.runai.RunaiModelStatus;
import prerna.reactor.model.runai.RunaiModelEngineLinks.ModelEngine;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Lists SEMOSS model engines linked to or calling NVIDIA Run:ai inference
 * models.
 */
public class ListRunaiModelEnginesReactor extends AbstractRunaiReactor {

	/**
	 * Note: avoid naming a Pixel reactor key {@code "all"} because
	 * {@link prerna.sablecc2.om.NounStore#all} uses {@code "all"} for positional
	 * {@code curRow} values, which {@code organizeKeys()} would otherwise copy into
	 * later optional keys.
	 */
	static final String INCLUDE_ALL = "includeAll";

	public ListRunaiModelEnginesReactor() {
		this.keysToGet = new String[] { INCLUDE_ALL, PROJECT_ID, CLUSTER_ID };
		this.keyRequired = new int[] { 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		boolean includeAll = getBooleanKey(INCLUDE_ALL, false);
		List<RunaiModelStatus> models = service.listModels("all", getOptionalKey(PROJECT_ID),
				getOptionalKey(CLUSTER_ID), null);
		List<Map<String, Object>> engines = new ArrayList<>();
		for (ModelEngine engine : RunaiModelEngineStore.modelEngines()) {
			List<String> calls = RunaiModelEngineLinks.calls(engine, models);
			if (includeAll || engine.isLinked() || !calls.isEmpty()) {
				engines.add(engine.toMap(calls));
			}
		}
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("count", engines.size());
		result.put("engines", engines);
		return result(result);
	}

	@Override
	public String getReactorDescription() {
		return "Lists SEMOSS model engines linked to or calling NVIDIA Run:ai inference models. Admins only";
	}
}
