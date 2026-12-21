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
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Returns troubleshooting diagnostics for an NVIDIA Run:ai inference workload:
 * warning events, full event log, phase history, pods, and inference rollout
 * revisions (with per-revision events and pods).
 */
public class GetRunaiModelDiagnosticsReactor extends AbstractRunaiReactor {

	static final String INCLUDE_REVISIONS = "includeRevisions";
	static final String LIMIT = "limit";

	public GetRunaiModelDiagnosticsReactor() {
		this.keysToGet = new String[] { WORKLOAD_ID, INCLUDE_REVISIONS, LIMIT, PROJECT_ID, CLUSTER_ID };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String workloadId = service.resolveWorkloadId(getRequiredKey(WORKLOAD_ID, "workload UUID or name"),
				getOptionalKey(PROJECT_ID), getOptionalKey(CLUSTER_ID));
		boolean includeRevisions = getBooleanKey(INCLUDE_REVISIONS, true);
		Integer limit = getIntegerKey(LIMIT);
		return result(service.diagnostics().getDiagnostics(workloadId, includeRevisions, limit == null ? 50 : limit));
	}

	@Override
	public String getReactorDescription() {
		return "Returns events, phase history, pods, and rollout revisions for diagnosing a Run:ai inference model. Admins only";
	}
}
