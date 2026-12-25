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
package prerna.engine.impl.model.inferencetracking.reactors.workspaces;

import prerna.auth.utils.PersonaWorkspaces;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Creates a shareable persona for the calling user, made the way
 * {@link AddWorkspaceReactor} makes one, that answers from copies of emails,
 * chats and files its owner adds to its files. It is marked
 * ({@link SecurityProjectUtils#DIGITAL_TWIN_METAKEY}) so it can only ever be
 * shared with named people. The server may limit active personas per creator.
 *
 * <pre>
 * AddDigitalTwin(name, description, systemPrompt, mcp, prompts, skills, useDefaultAgentTools)
 * </pre>
 */
public class AddDigitalTwinReactor extends AddWorkspaceReactor {

	@Override
	public NounMetadata execute() {
		PersonaWorkspaces.requireCapacity(requireUser());
		return createWorkspace(
				(user, workspaceId, project) -> SecurityProjectUtils.markDigitalTwin(user, workspaceId));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Create a persona that answers from copies of emails, chats and files its owner adds. "
						+ "It can only be shared with named people. BrainGetSettings returns the active persona "
						+ "limit in personaMaxActive.")
				.key(NAME,
						"The persona's name. It starts with a letter and holds letters, numbers, spaces, hyphens "
								+ "and underscores.")
				.output(String.class, "The new persona's id");
	}

}
