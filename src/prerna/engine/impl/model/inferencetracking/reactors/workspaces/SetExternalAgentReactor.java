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
import prerna.project.api.IProject;
import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.a2a.ExternalAgents;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Changes where an external agent is and how it is signed in to. A saved token
 * is kept only while the address and the way to sign in stay the same.
 */
public class SetExternalAgentReactor extends AbstractReactor {

	public SetExternalAgentReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.WORKSPACE_ID.getKey(), ExternalAgentKeys.ADDRESS,
				ExternalAgentKeys.AUTH_TYPE, ExternalAgentKeys.AUTH_HEADER, ExternalAgentKeys.AUTH_TOKEN };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String workspaceId = this.keyValue.get(ReactorKeysEnum.WORKSPACE_ID.getKey());
		IProject project = ExternalAgentKeys.requireOwned(user, workspaceId);
		Connection saved = ProjectExternalAgent.read(project);
		Connection connection = ProjectExternalAgent.resolve(saved, this.keyValue.get(ExternalAgentKeys.ADDRESS),
				this.keyValue.get(ExternalAgentKeys.AUTH_TYPE), this.keyValue.get(ExternalAgentKeys.AUTH_HEADER),
				this.keyValue.get(ExternalAgentKeys.AUTH_TOKEN));
		ProjectExternalAgent.requireUserCanSet(user, connection.address(), saved == null ? null : saved.address());
		// A connection that does not work is not saved over one that may
		ExternalAgents.readCard(connection);
		ProjectExternalAgent.save(project, connection);
		return new NounMetadata(ExternalAgentKeys.describe(workspaceId, connection), PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Change the address and sign in of an external agent, after checking that the agent answers there. The \
				user must own the agent. When only admins can connect external agents \
				(ADMIN_ONLY_WORKSPACE_EXTERNAL_AGENT), another owner can change the sign in but not the address.""")
				.key(ReactorKeysEnum.WORKSPACE_ID, "The external agent")
				.key(ExternalAgentKeys.ADDRESS, ExternalAgentKeys.ADDRESS_DESCRIPTION)
				.key(ExternalAgentKeys.AUTH_TYPE, ExternalAgentKeys.AUTH_TYPE_DESCRIPTION)
				.key(ExternalAgentKeys.AUTH_HEADER, ExternalAgentKeys.AUTH_HEADER_DESCRIPTION)
				.key(ExternalAgentKeys.AUTH_TOKEN, """
						The bearer token or API key. Leave it out, or send the mask GetExternalAgent returns, to keep the \
						saved one; a new address or way to sign in needs it again.""")
				.output(Map.class, "The saved workspace_id, address, auth_type, auth_header, and auth_token as a mask");
	}
}
