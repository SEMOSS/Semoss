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

import java.util.LinkedHashMap;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.reactor.AbstractReactor;
import prerna.reactor.agent.a2a.A2AAgentCard;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * The keys, checks and outputs the reactors for external agents share.
 */
final class ExternalAgentKeys {

	/** The agent's address. */
	static final String ADDRESS = "address";
	/** How to sign in to the agent. */
	static final String AUTH_TYPE = "authType";
	/** The header an API key goes in. */
	static final String AUTH_HEADER = "authHeader";
	/** The token or API key. */
	static final String AUTH_TOKEN = "authToken";

	static final String ADDRESS_DESCRIPTION = """
			The agent's https address: the one its A2A card is under, the address of the card itself, or the \
			one its messages go to""";
	static final String AUTH_TYPE_DESCRIPTION = "How to sign in to the agent: none, bearer or api_key. Defaults to none.";
	static final String AUTH_HEADER_DESCRIPTION = "The name of the header the API key goes in, for api_key";
	static final String AUTH_TOKEN_DESCRIPTION = "The bearer token or API key. It is never returned.";

	private ExternalAgentKeys() {
	}

	/**
	 * Refuses a user who could not add an external agent, before their address is
	 * called or saved.
	 */
	static void requireUserCanAdd(User user, String address) {
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(user)) {
			AbstractReactor.throwUserNotPublisherError();
		}
		if (CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.WORKSPACE, Operation.ADD)
				&& !SecurityAdminUtils.userIsAdmin(user)) {
			AbstractReactor.throwFunctionalityOnlyExposedForAdminsError();
		}
		ProjectExternalAgent.requireUserCanSet(user, address, null);
	}

	/**
	 * The project of an external agent the user owns.
	 *
	 * @throws IllegalArgumentException when it does not exist, is not an external
	 *                                  agent, or the user does not own it
	 */
	static IProject requireOwned(User user, String workspaceId) {
		if (ValueUtils.isBlank(workspaceId) || !SecurityProjectUtils.userIsOwner(user, workspaceId)) {
			throw new IllegalArgumentException(
					"The agent does not exist, or you are not an owner. Only an owner can change its connection");
		}
		return requireExternal(workspaceId);
	}

	/** The project of an external agent the user can edit. */
	static IProject requireEditable(User user, String workspaceId) {
		if (ValueUtils.isBlank(workspaceId) || !SecurityProjectUtils.userCanEditProject(user, workspaceId)) {
			throw new IllegalArgumentException("The agent does not exist, or you cannot edit it");
		}
		return requireExternal(workspaceId);
	}

	private static IProject requireExternal(String workspaceId) {
		IProject project = SecurityProjectUtils.isExternalAgent(workspaceId) ? Utility.getProject(workspaceId) : null;
		if (project == null) {
			throw new IllegalArgumentException("This is not an external agent");
		}
		return project;
	}

	/** A connection for its editors, with a saved token as its mask. */
	static Map<String, Object> describe(String workspaceId, Connection connection) {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put("workspace_id", workspaceId);
		map.put("address", connection == null ? "" : connection.address());
		map.put("auth_type", connection == null ? "none" : connection.authType().value());
		map.put("auth_header", connection == null ? "" : ValueUtils.trimToEmpty(connection.authHeader()));
		map.put("auth_token", connection == null || connection.authToken() == null ? "" : Constants.SENSITIVE_INFO_MASK);
		return map;
	}

	/** What an agent's card says, for the person connecting it. */
	static Map<String, Object> describe(A2AAgentCard card) {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put("name", card.name());
		map.put("description", ValueUtils.trimToEmpty(card.description()));
		map.put("version", ValueUtils.trimToEmpty(card.version()));
		map.put("provider", ValueUtils.trimToEmpty(card.provider()));
		map.put("skills", card.skills());
		map.put("streaming", card.streaming());
		map.put("message_address", card.url().toString());
		return map;
	}
}
