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
import java.util.Map;

import prerna.auth.User;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.engine.impl.model.runai.RunaiModelService.StartRequest;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;

/**
 * Spins up an NVIDIA Run:ai inference model either from a saved inference
 * template ({@code templateId} + {@code name}), by waking an existing
 * scaled-to-zero workload ({@code workloadId}), or from a raw {@code spec} map.
 */
public class StartRunaiModelReactor extends AbstractRunaiReactor {

	static final String SPEC = "spec";
	static final String FORCE = "force";
	static final String USE_NAME_PREFIX = "useGivenNameAsPrefix";

	public StartRunaiModelReactor() {
		this.keysToGet = new String[] { NAME, TEMPLATE_ID, WORKLOAD_ID, PROJECT_ID, CLUSTER_ID, NODE_POOL, SPEC, FORCE,
				USE_NAME_PREFIX };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		StartRequest request = new StartRequest(getOptionalKey(WORKLOAD_ID), getOptionalKey(NAME),
				getOptionalKey(TEMPLATE_ID), getOptionalKey(PROJECT_ID), getOptionalKey(CLUSTER_ID),
				getOptionalKey(NODE_POOL), getMapArgument(SPEC), getBooleanKey(FORCE, false),
				getBooleanKey(USE_NAME_PREFIX, false));
		Map<String, Object> started = service.startModel(request);

		String targetId = started.get("workloadId") != null ? started.get("workloadId").toString()
				: (request.name() != null ? request.name() : request.workloadId());
		String targetName = started.get("name") != null ? started.get("name").toString() : targetId;
		Map<String, Object> auditDetails = new LinkedHashMap<>();
		auditDetails.put("action", started.get("action"));
		if (request.templateId() != null) {
			auditDetails.put("templateId", request.templateId());
		}
		if (started.get("projectId") != null) {
			auditDetails.put("projectId", started.get("projectId"));
		}
		auditModelAction(user, AuditEventType.MODEL_SERVING_START, targetId, targetName, auditDetails);
		return result(started);
	}

	@Override
	public String getReactorDescription() {
		return "Spins up a Run:ai inference model from a template, custom spec, or existing scaled-to-zero workload after checking GPU capacity. Admins only";
	}

	@Override
	protected String getDescriptionForKey(String key) {
		return switch (key) {
		case SPEC -> "Optional Run:ai InferenceSpec map (overrides template or defines raw image/compute/servingPort/autoscaling)";
		case FORCE -> "true to bypass pre-flight GPU/quota check and queue in Run:ai; default false";
		case USE_NAME_PREFIX -> "true to let Run:ai append a random suffix to name; default false";
		default -> super.getDescriptionForKey(key);
		};
	}
}
