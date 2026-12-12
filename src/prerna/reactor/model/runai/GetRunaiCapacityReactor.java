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

import java.util.Map;

import prerna.auth.User;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Returns real-time GPU capacity, GPU memory, project quota vs. allocated GPUs,
 * and active GPU holders from NVIDIA Run:ai telemetry.
 */
public class GetRunaiCapacityReactor extends AbstractRunaiReactor {

	static final String REQUESTED_GPUS = "requestedGpus";

	public GetRunaiCapacityReactor() {
		this.keysToGet = new String[] { CLUSTER_ID, PROJECT_ID, NODE_POOL, REQUESTED_GPUS };
		this.keyRequired = new int[] { 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String clusterId = getOptionalKey(CLUSTER_ID);
		if (clusterId == null) {
			try {
				clusterId = service.resolveClusterId(null);
			} catch (IllegalArgumentException e) {
				clusterId = service.getConfig().defaultClusterId();
			}
		}
		String projectId = service.resolveOptionalProjectId(getOptionalKey(PROJECT_ID), clusterId);
		String nodePool = getOptionalKey(NODE_POOL);
		Map<String, Object> capacity = service.capacity().getCapacity(clusterId, projectId, nodePool);

		Double requestedGpus = getDoubleKey(REQUESTED_GPUS);
		if (requestedGpus != null) {
			capacity.put("check", service.capacity().checkCanStart(clusterId, projectId, nodePool, requestedGpus)
					.toMap());
		}
		return result(capacity);
	}

	@Override
	public String getReactorDescription() {
		return "Returns cluster/node-pool GPU capacity, memory usage, project GPU quota, and active GPU holders from NVIDIA Run:ai. Admins only";
	}
}
