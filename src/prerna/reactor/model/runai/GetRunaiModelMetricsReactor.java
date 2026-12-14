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
 * Returns inference serving metrics (throughput, latency), workload/pod GPU
 * utilization and memory, and optional NIM serving metrics (queue depth, TTFT,
 * KV cache) for an NVIDIA Run:ai inference model.
 */
public class GetRunaiModelMetricsReactor extends AbstractRunaiReactor {

	static final String POD_ID = "podId";
	static final String WINDOW = "window";
	static final String START = "start";
	static final String END = "end";
	static final String SAMPLES = "numberOfSamples";
	static final String METRIC_TYPES = "metricTypes";
	static final String INCLUDE_NIM = "includeNimMetrics";

	public GetRunaiModelMetricsReactor() {
		this.keysToGet = new String[] { WORKLOAD_ID, POD_ID, WINDOW, START, END, SAMPLES, METRIC_TYPES, INCLUDE_NIM,
				PROJECT_ID, CLUSTER_ID };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String workloadId = service.resolveWorkloadId(getRequiredKey(WORKLOAD_ID, "workload UUID or name"),
				getOptionalKey(PROJECT_ID), getOptionalKey(CLUSTER_ID));
		TimeRange range = service.metrics().resolveRange(getOptionalKey(WINDOW), getOptionalKey(START),
				getOptionalKey(END), getIntegerKey(SAMPLES));
		List<String> customMetrics = getStringListArgument(METRIC_TYPES);
		boolean includeNim = getBooleanKey(INCLUDE_NIM, true);
		return result(service.metrics().getModelMetrics(workloadId, getOptionalKey(POD_ID), range, customMetrics,
				includeNim));
	}

	@Override
	public String getReactorDescription() {
		return "Returns live throughput, latency, GPU utilization/memory, and NIM serving metrics for a Run:ai inference model. Admins only";
	}
}
