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
import prerna.usertracking.AuditEventType;

/**
 * Live-updates an NVIDIA Run:ai inference workload's autoscaling (including
 * scale-to-zero), GPU/compute requests, node pools, or priority via
 * {@code PATCH /api/v1/workloads/inferences/{workloadId}}.
 */
public class ScaleRunaiModelReactor extends AbstractRunaiReactor {

	static final String MIN_REPLICAS = "minReplicas";
	static final String MAX_REPLICAS = "maxReplicas";
	static final String SCALE_TO_ZERO_RETENTION = "scaleToZeroRetentionSeconds";
	static final String SCALE_DOWN_DELAY = "scaleDownDelaySeconds";
	static final String METRIC = "metric";
	static final String METRIC_THRESHOLD = "metricThreshold";
	static final String GPU_DEVICES = "gpuDevicesRequest";
	static final String GPU_PORTION = "gpuPortionRequest";
	static final String SPEC = "spec";

	public ScaleRunaiModelReactor() {
		this.keysToGet = new String[] { WORKLOAD_ID, MIN_REPLICAS, MAX_REPLICAS, SCALE_TO_ZERO_RETENTION,
				SCALE_DOWN_DELAY, METRIC, METRIC_THRESHOLD, GPU_DEVICES, GPU_PORTION, NODE_POOL, SPEC, PROJECT_ID,
				CLUSTER_ID };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String workload = getRequiredKey(WORKLOAD_ID, "workload UUID or name");
		Map<String, Object> specUpdates = new LinkedHashMap<>();
		Map<String, Object> rawSpec = getMapArgument(SPEC);
		if (rawSpec != null) {
			specUpdates.putAll(rawSpec);
		}

		Map<String, Object> autoscaling = mergeSubMap(specUpdates, "autoscaling");
		putIfNotNull(autoscaling, "minReplicas", getIntegerKey(MIN_REPLICAS));
		putIfNotNull(autoscaling, "maxReplicas", getIntegerKey(MAX_REPLICAS));
		putIfNotNull(autoscaling, "scaleToZeroRetentionSeconds", getIntegerKey(SCALE_TO_ZERO_RETENTION));
		putIfNotNull(autoscaling, "scaleDownDelaySeconds", getIntegerKey(SCALE_DOWN_DELAY));
		putIfNotNull(autoscaling, "metric", getOptionalKey(METRIC));
		putIfNotNull(autoscaling, "metricThreshold", getDoubleKey(METRIC_THRESHOLD));
		if (!autoscaling.isEmpty()) {
			specUpdates.put("autoscaling", autoscaling);
		}

		Map<String, Object> compute = mergeSubMap(specUpdates, "compute");
		putIfNotNull(compute, "gpuDevicesRequest", getIntegerKey(GPU_DEVICES));
		putIfNotNull(compute, "gpuPortionRequest", getDoubleKey(GPU_PORTION));
		if (!compute.isEmpty()) {
			specUpdates.put("compute", compute);
		}

		String nodePool = getOptionalKey(NODE_POOL);
		if (nodePool != null) {
			specUpdates.put("nodePools", List.of(nodePool));
		}

		RunaiModelStatus updated = service.scaleModel(workload, getOptionalKey(PROJECT_ID), getOptionalKey(CLUSTER_ID),
				specUpdates);
		auditModelAction(user, AuditEventType.MODEL_SERVING_SCALE, updated.getWorkloadId(), updated.getName(),
				Map.of("minReplicas", String.valueOf(updated.getMinReplicas()), "maxReplicas",
						String.valueOf(updated.getMaxReplicas())));
		return result(updated.toDetailMap());
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> mergeSubMap(Map<String, Object> parent, String key) {
		Map<String, Object> result = new LinkedHashMap<>();
		Object existing = parent.get(key);
		if (existing instanceof Map<?, ?> map) {
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				if (entry.getKey() != null) {
					result.put(entry.getKey().toString(), entry.getValue());
				}
			}
		}
		return result;
	}

	private static void putIfNotNull(Map<String, Object> map, String key, Object value) {
		if (value != null) {
			map.put(key, value);
		}
	}

	@Override
	public String getReactorDescription() {
		return "Updates replicas, scale-to-zero, autoscaling thresholds, GPU compute, or node pools on a Run:ai inference workload. Admins only";
	}
}
