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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.engine.impl.model.runai.RunaiModelStatus;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Lists NVIDIA Run:ai inference workloads with optional state, project,
 * cluster, and search filters.
 */
public class ListRunaiModelsReactor extends AbstractRunaiReactor {

	static final String STATE = "state";
	static final String SEARCH = "search";

	public ListRunaiModelsReactor() {
		this.keysToGet = new String[] { STATE, PROJECT_ID, CLUSTER_ID, SEARCH };
		this.keyRequired = new int[] { 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String state = getOptionalKey(STATE);
		String projectId = getOptionalKey(PROJECT_ID);
		String clusterId = getOptionalKey(CLUSTER_ID);
		String search = getOptionalKey(SEARCH);

		List<RunaiModelStatus> models = service.listModels(state, projectId, clusterId, search);
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("count", models.size());
		result.put("models", models.stream().map(RunaiModelStatus::toSummaryMap).toList());
		return result(result);
	}

	@Override
	public String getReactorDescription() {
		return "Lists inference models deployed in NVIDIA Run:ai with their state, phase, GPU allocation, and endpoints. Admins only";
	}

	@Override
	protected String getDescriptionForKey(String key) {
		if (STATE.equals(key)) {
			return "Optional state filter: all (default), active, ready or scaled_to_zero";
		}
		if (SEARCH.equals(key)) {
			return "Optional free-text search string";
		}
		return super.getDescriptionForKey(key);
	}
}
