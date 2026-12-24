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

import java.util.Map;

import prerna.auth.User;
import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.a2a.ExternalAgents;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Checks that an external agent can be reached and spoken to, by reading its
 * card, and returns what the card says. Nothing is saved, and no message is
 * sent.
 */
public class TestExternalAgentReactor extends AbstractReactor {

	public TestExternalAgentReactor() {
		this.keysToGet = new String[] { ExternalAgentKeys.ADDRESS, ExternalAgentKeys.AUTH_TYPE,
				ExternalAgentKeys.AUTH_HEADER, ExternalAgentKeys.AUTH_TOKEN, ReactorKeysEnum.WORKSPACE_ID.getKey() };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		// The saved token of an agent is used only for its owner, at its own address
		String workspaceId = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.WORKSPACE_ID.getKey()));
		Connection saved = workspaceId == null ? null
				: ProjectExternalAgent.read(ExternalAgentKeys.requireOwned(user, workspaceId));
		Connection connection = ProjectExternalAgent.resolve(saved, this.keyValue.get(ExternalAgentKeys.ADDRESS),
				this.keyValue.get(ExternalAgentKeys.AUTH_TYPE), this.keyValue.get(ExternalAgentKeys.AUTH_HEADER),
				this.keyValue.get(ExternalAgentKeys.AUTH_TOKEN));
		if (saved == null) {
			ExternalAgentKeys.requireUserCanAdd(user, connection.address());
		} else {
			ProjectExternalAgent.requireUserCanSet(user, connection.address(), saved.address());
		}
		return new NounMetadata(ExternalAgentKeys.describe(ExternalAgents.readCard(connection)), PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Check that an agent outside the platform can be reached over A2A 1.0, and return what its card says. \
				Nothing is saved and no message is sent to it.""")
				.key(ExternalAgentKeys.ADDRESS, ExternalAgentKeys.ADDRESS_DESCRIPTION)
				.key(ExternalAgentKeys.AUTH_TYPE, ExternalAgentKeys.AUTH_TYPE_DESCRIPTION)
				.key(ExternalAgentKeys.AUTH_HEADER, ExternalAgentKeys.AUTH_HEADER_DESCRIPTION)
				.key(ExternalAgentKeys.AUTH_TOKEN, ExternalAgentKeys.AUTH_TOKEN_DESCRIPTION)
				.key(ReactorKeysEnum.WORKSPACE_ID, "An external agent you own, to use its saved token when none is given")
				.output(Map.class, """
						The card's name, description, version, provider, skills, streaming and message_address""");
	}
}
