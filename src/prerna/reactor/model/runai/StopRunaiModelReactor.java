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
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.util.runai.RunaiSettings.StopMode;

/**
 * Spins down an NVIDIA Run:ai inference workload via {@code delete} (default),
 * {@code scale_to_zero} ({@code minReplicas=0}), or {@code suspend}.
 */
public class StopRunaiModelReactor extends AbstractRunaiReactor {

	static final String MODE = "mode";

	public StopRunaiModelReactor() {
		this.keysToGet = new String[] { WORKLOAD_ID, MODE, PROJECT_ID, CLUSTER_ID };
		this.keyRequired = new int[] { 1, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String workload = getRequiredKey(WORKLOAD_ID, "workload UUID or name");
		StopMode mode = StopMode.parse(getOptionalKey(MODE), service.getConfig().defaultStopMode());
		Map<String, Object> stopped = service.stopModel(workload, getOptionalKey(PROJECT_ID),
				getOptionalKey(CLUSTER_ID), mode);

		String targetId = stopped.get("workloadId") != null ? stopped.get("workloadId").toString() : workload;
		String targetName = stopped.get("name") != null ? stopped.get("name").toString() : targetId;
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("mode", mode.label());
		auditModelAction(user, AuditEventType.MODEL_SERVING_STOP, targetId, targetName, details);
		return result(stopped);
	}

	@Override
	public String getReactorDescription() {
		return "Spins down a Run:ai inference model by deleting it (default), scaling to zero, or suspending. Admins only";
	}

	@Override
	protected String getDescriptionForKey(String key) {
		if (MODE.equals(key)) {
			return "Optional spin-down mode: delete (default), scale_to_zero, or suspend";
		}
		return super.getDescriptionForKey(key);
	}
}
