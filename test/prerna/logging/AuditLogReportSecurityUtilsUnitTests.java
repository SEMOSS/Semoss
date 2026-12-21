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
package prerna.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.AdminSecurityGroupUtils;
import prerna.logging.AuditLogReportSecurityUtils.AuditLogAccess;
import prerna.om.Insight;

/**
 * Who may read an audit log report of a project or an engine, and whose logs
 * they may read: the level in effect decides, a team's grant included.
 */
class AuditLogReportSecurityUtilsUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String SOMEONE = "someoneid";
	private static final String SOMEONES_TYPE = "MICROSOFT";

	@Test
	void aPersonWithNoAccessIsRefused() {
		IllegalArgumentException project = assertThrows(IllegalArgumentException.class,
				() -> authorize(this.requester, PROJECT, null));
		assertTrue(project.getMessage().contains("does not have access"));
		assertThrows(IllegalArgumentException.class, () -> authorize(this.requester, null, ENGINE));
	}

	@Test
	void anOwnerMayFilterOnAnyUserAndAnEditorOnlyOnThemselves() {
		AuditLogAccess asOwner = authorize(anOwnerWhoIsNotAnAdmin(), PROJECT, null);
		assertTrue(asOwner.isOwner());
		assertEquals(SOMEONE, asOwner.getFilterUserId());
		assertEquals(SOMEONES_TYPE, asOwner.getFilterUserType());

		AuditLogAccess asEditor = authorize(anEditorWhoIsNotAnAdmin(), null, ENGINE);
		assertFalse(asEditor.isOwner());
		assertEquals("editorid", asEditor.getFilterUserId());
		assertEquals("NATIVE", asEditor.getFilterUserType());
	}

	@Test
	void anOwnerWhoGivesNoLoginTypeFiltersOnTheIdAlone() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(anOwnerWhoIsNotAnAdmin());
		AuditLogAccess asOwner = AuditLogReportSecurityUtils.authorize(insight, PROJECT, null, null, SOMEONE, " ");
		assertEquals(SOMEONE, asOwner.getFilterUserId());
		assertNull(asOwner.getFilterUserType());
	}

	@Test
	void anOwnerThroughATeamIsAnOwner() throws Exception {
		AdminSecurityGroupUtils teams = theRequestersTeam();
		teams.addGroupProjectPermission(this.admin, "team", "CUSTOM", PROJECT, AccessPermissionEnum.OWNER.getId(),
				null);
		teams.addGroupEnginePermission(this.admin, "team", "CUSTOM", ENGINE, AccessPermissionEnum.READ_ONLY.getId(),
				null);

		AuditLogAccess onProject = authorize(this.requester, PROJECT, null);
		assertTrue(onProject.isOwner());
		assertEquals(SOMEONE, onProject.getFilterUserId());

		AuditLogAccess onEngine = authorize(this.requester, null, ENGINE);
		assertFalse(onEngine.isOwner());
		assertEquals(REQUESTER_ID, onEngine.getFilterUserId());
		assertEquals("NATIVE", onEngine.getFilterUserType());
	}

	/**
	 * Makes a custom team with the requester in it.
	 *
	 * @return the team utilities, to give the team its permissions
	 */
	private AdminSecurityGroupUtils theRequestersTeam() throws Exception {
		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(this.admin);
		teams.addGroup(this.admin, "team", "CUSTOM", "the requester's team");
		teams.addUserToGroup(this.admin, "team", REQUESTER_ID, "NATIVE", null);
		return teams;
	}

	/**
	 * Asks for a report as a user, with a filter on another person's logs.
	 *
	 * @param user      the signed in user
	 * @param projectId the project, or null
	 * @param engineId  the engine, or null
	 * @return what the user may read
	 */
	private static AuditLogAccess authorize(User user, String projectId, String engineId) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		return AuditLogReportSecurityUtils.authorize(insight, projectId, engineId, null, SOMEONE, SOMEONES_TYPE);
	}
}
