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
package prerna.reactor.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.AdminSecurityGroupUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.project.RequestProjectReactor;

/**
 * Asking for access to an engine or a project. A person may ask when it is
 * discoverable or they can use it now, and a level a team gives them is not
 * their own, so it never stops a request.
 */
class RequestAccessReactorsUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String REQUESTED = "Successfully requested";

	@Test
	void aPersonWithNoAccessCannotAskForWhatIsNotDiscoverable() {
		String engine = String.valueOf(
				run(new RequestEngineReactor(), this.requester, Map.of("engine", ENGINE, "permission", "READ_ONLY"))
						.getValue());
		assertTrue(engine.contains("is not requestable"));
		assertNull(SecurityEngineUtils.getUserWaitingAccessRequest(this.requester, ENGINE));
	}

	/**
	 * Asking again for the same level is refused, and another level is a new
	 * request.
	 */
	@Test
	void askingTwiceForTheSameLevelOnAnEngineIsRefused() throws Exception {
		SecurityEngineUtils.setEngineDiscoverable(this.owner, ENGINE, true);
		Map<String, Object> request = Map.of("engine", ENGINE, "permission", "READ_ONLY");
		assertTrue(String.valueOf(run(new RequestEngineReactor(), this.requester, request).getValue())
				.contains(REQUESTED));

		IllegalArgumentException again = assertThrows(IllegalArgumentException.class,
				() -> run(new RequestEngineReactor(), this.requester, request));
		assertTrue(again.getMessage().contains("has already requested access to this engine"));

		assertTrue(String
				.valueOf(run(new RequestEngineReactor(), this.requester, Map.of("engine", ENGINE, "permission", "EDIT"))
						.getValue())
				.contains(REQUESTED));
		assertEquals("EDIT", SecurityEngineUtils.getUserWaitingAccessRequest(this.requester, ENGINE).get("permission"));
	}

	/**
	 * The level a team gives is not the person's own, so they may ask for a higher
	 * one or for that same level.
	 */
	@Test
	void aPersonATeamGivesAccessMayAskForALevelOfTheirOwn() throws Exception {
		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(this.admin);
		teams.addGroup(this.admin, "team", "CUSTOM", "the requester's team");
		teams.addUserToGroup(this.admin, "team", REQUESTER_ID, "NATIVE", null);
		teams.addGroupEnginePermission(this.admin, "team", "CUSTOM", ENGINE, AccessPermissionEnum.READ_ONLY.getId(),
				null);
		teams.addGroupProjectPermission(this.admin, "team", "CUSTOM", PROJECT, AccessPermissionEnum.READ_ONLY.getId(),
				null);

		String higher = String
				.valueOf(run(new RequestEngineReactor(), this.requester, Map.of("engine", ENGINE, "permission", "EDIT"))
						.getValue());
		assertTrue(higher.contains(REQUESTED));
		assertEquals("EDIT", SecurityEngineUtils.getUserWaitingAccessRequest(this.requester, ENGINE).get("permission"));

		String same = String.valueOf(
				run(new RequestProjectReactor(), this.requester, Map.of("project", PROJECT, "permission", "READ_ONLY"))
						.getValue());
		assertTrue(same.contains(REQUESTED));
		assertEquals("READ_ONLY",
				SecurityProjectUtils.getUserWaitingAccessRequest(this.requester, PROJECT).get("permission"));
	}
}
