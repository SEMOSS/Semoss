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

import java.util.Arrays;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.PersonaArchetype;
import prerna.auth.utils.PersonaWorkspaces;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.PixelDataType;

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

	private static final Logger classLogger = LogManager.getLogger(AddDigitalTwinReactor.class);
	private static final String ARCHETYPE = "archetype";

	public AddDigitalTwinReactor() {
		super();
		int n = this.keysToGet.length;
		this.keysToGet = Arrays.copyOf(this.keysToGet, n + 1);
		this.keysToGet[n] = ARCHETYPE;
		this.keyRequired = Arrays.copyOf(this.keyRequired, n + 1);
	}

	@Override
	public NounMetadata execute() {
		PersonaWorkspaces.requireCapacity(requireUser());
		organizeKeys();
		// checked before anything is made, so a bad archetype creates nothing
		String archetype = this.keyValue.get(ARCHETYPE);
		boolean hasArchetype = archetype != null && !archetype.isBlank();
		if (hasArchetype) {
			PersonaArchetype.fromId(archetype.trim());
		}
		NounMetadata created = createWorkspace(true);
		if (hasArchetype && created.getNounType() != PixelDataType.ERROR) {
			try {
				SecurityProjectUtils.setPersonaArchetype(requireUser(), (String) created.getValue(), archetype);
			} catch (RuntimeException e) {
				// the persona stays; its owner can set the archetype again
				classLogger.warn("Persona {} was created without its archetype", created.getValue(), e);
			}
		}
		return created;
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
				.key(ARCHETYPE, "Optional archetype tag: one of " + String.join(", ", PersonaArchetype.ids()))
				.output(String.class, "The new persona's id");
	}

}
