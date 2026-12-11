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
package prerna.reactor.agent.mcp;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Points a project's MCP at an external/remote MCP server instead of the tools
 * generated inside the project. The endpoint and optional credential are stored
 * on the project smss, so the change survives a restart and is pushed to the
 * cluster.
 */
public class SetRemoteMCPReactor extends AbstractReactor {

	public SetRemoteMCPReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.MCP_ENDPOINT.getKey(),
				ReactorKeysEnum.MCP_AUTH_SCHEME.getKey(), ReactorKeysEnum.MCP_AUTH_TOKEN.getKey() };
		this.keyRequired = new int[] { 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		String projectId = this.keyValue.get(ReactorKeysEnum.PROJECT.getKey());
		if (projectId == null || (projectId = projectId.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must input a project id");
		}
		if (!SecurityProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalArgumentException("Project " + projectId
					+ " does not exist or user does not have permissions to set the remote MCP. User must be the owner to perform this function.");
		}

		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Could not find project " + projectId);
		}

		String endpoint = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.MCP_ENDPOINT.getKey()));
		String authScheme = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.MCP_AUTH_SCHEME.getKey()));
		String authToken = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey()));
		// When only admins can point a project at an external MCP server, an owner
		// who is not an admin can clear or keep the current endpoint but not set a
		// different one
		ProjectRemoteMCP.requireUserCanSet(user, endpoint, project.getRemoteMCPEndpoint());

		Properties smssProp = project.getSmssProp();
		String existingToken = smssProp == null ? null : smssProp.getProperty(IProject.MCP_AUTH_TOKEN);

		// Switching to managed signing also clears a masked token from the previous scheme.
		if (ProjectRemoteMCP.usesPrivateKeyJwt(authScheme)) {
			authToken = null;
		} else if (Constants.SENSITIVE_INFO_MASK.equals(authToken)) {
			authToken = ValueUtils.trimToNull(existingToken);
		}

		// a blank endpoint disconnects and falls back to the project's own MCP
		ProjectRemoteMCP.save(project, endpoint, authScheme, authToken);
		String successMessage = endpoint == null ? "Successfully removed the remote MCP for the project"
				: "Successfully set the remote MCP for the project";

		Map<String, Object> retMap = new HashMap<>();
		retMap.put("project_id", projectId);
		retMap.put("project_remote_mcp", endpoint != null);
		retMap.put("project_remote_mcp_endpoint", endpoint == null ? "" : endpoint);
		retMap.put("project_remote_mcp_auth_scheme", authScheme == null ? "" : authScheme);
		// A stored token comes back as the mask, never the secret, and only while
		// an endpoint is set
		retMap.put("project_remote_mcp_auth_token",
				(endpoint != null && authToken != null) ? Constants.SENSITIVE_INFO_MASK : "");

		NounMetadata noun = new NounMetadata(retMap, PixelDataType.MAP);
		noun.addAdditionalReturn(NounMetadata.getSuccessNounMessage(successMessage));
		return noun;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description(
						"""
								Points a project's MCP at an external/remote MCP server rather than the tools generated inside the project.

								Access: the caller must be the owner of the project. When only admins can point a project at an \
								external MCP server (ADMIN_ONLY_PROJECT_EXTERNAL_MCP), an owner who is not an admin can clear the \
								endpoint, or keep the one the project has and change its credential, but cannot set a new endpoint.

								The endpoint and optional credential are written to the project smss (MCP_ENDPOINT, MCP_AUTH_SCHEME, \
								MCP_AUTH_TOKEN), the cached MCP handler is dropped so the next call uses the new endpoint, and the smss \
								is pushed to the cluster.

								Passing an empty mcpEndpoint clears all three properties, which disconnects the remote MCP and reverts \
								the project to serving its own generated tools.

								Because ProjectInfo returns the stored token as a mask rather than the secret, sending that same mask \
								value back as mcpAuthToken leaves the existing token untouched.

								Returns a map of project_id, project_remote_mcp, project_remote_mcp_endpoint, \
								project_remote_mcp_auth_scheme, and project_remote_mcp_auth_token (masked, never the secret).
								""")
				.key(ReactorKeysEnum.PROJECT, "Id of the project to set the remote MCP on")
				.key(ReactorKeysEnum.MCP_ENDPOINT,
						"The http/https url of the remote MCP server; pass empty to disconnect the remote MCP")
				.key(ReactorKeysEnum.MCP_AUTH_SCHEME,
					"Use private_key_jwt for the project's server-managed signing profile, or a static scheme such as Bearer (default) or Basic")
				.key(ReactorKeysEnum.MCP_AUTH_TOKEN,
						"Optional credential for the remote MCP; pass the masked value returned by ProjectInfo to leave the stored token unchanged");
	}

}
