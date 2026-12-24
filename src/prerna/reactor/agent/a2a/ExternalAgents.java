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
package prerna.reactor.agent.a2a;

import java.io.IOException;

import org.apache.hc.core5.util.Timeout;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.util.ValueUtils;

/**
 * Tells agents that run outside the platform from the ones it runs itself. Every
 * caller, a UI or another server, names the same harness for any agent, so the
 * server picks the one for an external agent here.
 */
public final class ExternalAgents {

	/** How long connecting an agent waits for its card. */
	private static final Timeout CARD_TIMEOUT = Timeout.ofSeconds(20);

	private ExternalAgents() {
	}

	/**
	 * The harness that runs an agent: an external agent's own whatever was asked
	 * for, and otherwise the one asked for.
	 *
	 * @param workspaceId the agent, or null for none
	 * @param requested   the harness asked for, or null
	 * @return the harness's name, or null when none was asked for
	 * @throws IllegalArgumentException when the external agent harness is asked for
	 *                                  and the agent is not external
	 */
	public static String harnessFor(String workspaceId, String requested) {
		if (!ValueUtils.isBlank(workspaceId) && SecurityProjectUtils.isExternalAgent(workspaceId.trim())) {
			return A2AAgentHarness.NAME;
		}
		if (isExternalHarness(requested)) {
			throw new IllegalArgumentException("Only an external agent can run with harnessType=" + A2AAgentHarness.NAME);
		}
		return requested;
	}

	/**
	 * Whether a harness name is the external agents' one.
	 *
	 * @param harnessType the name, or null
	 * @return true for {@link A2AAgentHarness#NAME}
	 */
	public static boolean isExternalHarness(String harnessType) {
		return A2AAgentHarness.NAME.equalsIgnoreCase(ValueUtils.trimToNull(harnessType));
	}

	/**
	 * Reads the card of the agent a connection leads to, which shows that it can be
	 * reached and spoken to.
	 *
	 * @param connection where the agent is and how to sign in
	 * @return its card
	 * @throws A2AException             when the agent cannot be reached or used
	 * @throws IllegalArgumentException when its address is not allowed
	 */
	public static A2AAgentCard readCard(Connection connection) {
		try (A2AClient client = new A2AClient(connection, CARD_TIMEOUT)) {
			return client.readCard();
		} catch (IOException e) {
			throw new A2AException("The connection to the agent could not be closed", e);
		}
	}
}
