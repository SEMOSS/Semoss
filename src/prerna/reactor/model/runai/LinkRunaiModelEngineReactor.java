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
import prerna.reactor.model.runai.RunaiModelEngineLinks.Link;
import prerna.reactor.model.runai.RunaiModelEngineLinks.ModelEngine;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Links an existing SEMOSS model engine to an NVIDIA Run:ai inference workload
 * (writing {@code RUNAI_*} properties to its {@code .smss} file and loaded
 * instance).
 */
public class LinkRunaiModelEngineReactor extends AbstractRunaiReactor {

	public LinkRunaiModelEngineReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), WORKLOAD_ID, TEMPLATE_ID, PROJECT_ID,
				CLUSTER_ID };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		ModelEngine engine = RunaiModelEngineStore.modelEngine(getEngineId());
		RunaiModelStatus status = service.getModelStatus(getRequiredKey(WORKLOAD_ID, "workload UUID or name"),
				getOptionalKey(PROJECT_ID), getOptionalKey(CLUSTER_ID));
		Link link = Link.fromStatus(status, getOptionalKey(TEMPLATE_ID));
		boolean changed = RunaiModelEngineStore.link(engine, link);
		if (changed) {
			auditEngineLink(user, engine.engineId(), engine.engineName(), link.workloadId(), link.workloadName(), true);
		}
		ModelEngine updated = engine.withLink(link);
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("changed", changed);
		result.put("engine", updated.toMap(RunaiModelEngineLinks.calls(updated, List.of(status))));
		return result(result);
	}

	@Override
	public String getReactorDescription() {
		return "Links an existing SEMOSS model engine to a Run:ai inference workload for guard explanations and token auth. Admins only";
	}
}
