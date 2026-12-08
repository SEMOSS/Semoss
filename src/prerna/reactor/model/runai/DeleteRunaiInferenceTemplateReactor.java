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
 * Deletes an NVIDIA Run:ai inference template by ID.
 */
public class DeleteRunaiInferenceTemplateReactor extends AbstractRunaiReactor {

	public DeleteRunaiInferenceTemplateReactor() {
		this.keysToGet = new String[] { TEMPLATE_ID };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	protected NounMetadata run(User user, RunaiModelService service) {
		String templateId = getRequiredKey(TEMPLATE_ID, "inference template UUID");
		Map<String, Object> deleted = service.deleteTemplate(templateId);
		auditModelAction(user, AuditEventType.MODEL_SERVING_REMOVE, templateId, templateId,
				Map.of("templateId", templateId));
		return result(deleted);
	}

	@Override
	public String getReactorDescription() {
		return "Deletes an inference template from NVIDIA Run:ai. Admins only";
	}
}
