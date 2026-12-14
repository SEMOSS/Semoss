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

import java.util.List;

import prerna.auth.User;
import prerna.engine.impl.model.runai.RunaiMetricsService.TimeRange;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Returns historical cluster-wide and/or per-node GPU utilization, memory,
 * allocation, and quota time-series metrics from NVIDIA Run:ai.
 */
public class GetRunaiGpuMetricsReactor extends AbstractRunaiReactor {

	static final String NODE_ID = "nodeId";
	static final String GROUP_BY = "groupBy";
	static final String WINDOW = "window";
	static final String START = "start";
	static final String END = "end";
	static final String SAMPLES = "numberOfSamples";
	static final String METRIC_TYPES = "metricTypes";

	public GetRunaiGpuMetricsReactor() {
		this.keysToGet = new String[] { CLUSTER_ID, PROJECT_ID, NODE_ID, NODE_POOL, GROUP_BY, WINDOW, START, END,
				SAMPLES, METRIC_TYPES };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String nodeId = getOptionalKey(NODE_ID);
		String clusterId = getOptionalKey(CLUSTER_ID);
		if (clusterId == null && nodeId == null) {
			try {
				clusterId = service.resolveClusterId(null);
			} catch (IllegalArgumentException e) {
				clusterId = null;
			}
		}
		String projectId = service.resolveOptionalProjectId(getOptionalKey(PROJECT_ID), clusterId);
		TimeRange range = service.metrics().resolveRange(getOptionalKey(WINDOW), getOptionalKey(START),
				getOptionalKey(END), getIntegerKey(SAMPLES));
		List<String> customMetrics = getStringListArgument(METRIC_TYPES);
		return result(service.metrics().getGpuMetrics(clusterId, projectId, nodeId, getOptionalKey(NODE_POOL),
				getOptionalKey(GROUP_BY), range, customMetrics));
	}

	@Override
	public String getReactorDescription() {
		return "Returns historical cluster and per-node GPU metrics from NVIDIA Run:ai over 15m, 1h, 6h, 24h or a custom range. Admins only";
	}
}
