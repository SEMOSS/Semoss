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
import prerna.usertracking.AuditEventType;

/**
 * Creates a reusable NVIDIA Run:ai inference template.
 */
public class CreateRunaiInferenceTemplateReactor extends AbstractRunaiReactor {

	static final String SCOPE = "scope";
	static final String DEPARTMENT_ID = "departmentId";
	static final String DESCRIPTION = "description";
	static final String SPEC = "spec";

	public CreateRunaiInferenceTemplateReactor() {
		this.keysToGet = new String[] { NAME, SPEC, SCOPE, PROJECT_ID, DEPARTMENT_ID, CLUSTER_ID, DESCRIPTION };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String name = getRequiredKey(NAME, "template name");
		Map<String, Object> spec = getMapArgument(SPEC);
		Map<String, Object> created = service.createTemplate(name, getOptionalKey(SCOPE), getOptionalKey(PROJECT_ID),
				getOptionalKey(DEPARTMENT_ID), getOptionalKey(CLUSTER_ID), getOptionalKey(DESCRIPTION), spec);
		String id = created.get("templateId") != null ? created.get("templateId").toString() : name;
		auditModelAction(user, AuditEventType.MODEL_SERVING_DEFINE, id, name, Map.of("templateName", name));
		return result(created);
	}

	@Override
	public String getReactorDescription() {
		return "Creates a reusable inference template in NVIDIA Run:ai. Admins only";
	}
}
