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
package prerna.reactor.agent;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.util.sandbox.ISandbox;

class AgentRunnerSandboxGrantUnitTests {

	@Test
	void grantTargetToSandboxGrantsProjectForProjectTarget() {
		User user = mock(User.class);
		ISandbox sandbox = mock(ISandbox.class);
		Insight insight = mock(Insight.class);
		IProject project = mock(IProject.class);
		when(insight.getUser()).thenReturn(user);
		when(user.getSandbox()).thenReturn(sandbox);
		when(project.getProjectId()).thenReturn("proj-123");

		AgentRunTarget target = AgentRunTarget.project(project, "/opt/semosshome/project/Test__proj-123/app_root/version/assets",
				"/opt/semosshome/project/Test__proj-123/app_root/version");
		AgentRunner.grantTargetToSandbox(insight, target);

		verify(sandbox).grantProject(user, "proj-123");
	}

	@Test
	void grantTargetToSandboxGrantsFolderForInsightTarget() {
		User user = mock(User.class);
		ISandbox sandbox = mock(ISandbox.class);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(user.getSandbox()).thenReturn(sandbox);

		AgentRunTarget target = AgentRunTarget.insight("/opt/semosshome/room/room-456");
		AgentRunner.grantTargetToSandbox(insight, target);

		verify(sandbox).grantFolder("/opt/semosshome/room/room-456");
	}

	@Test
	void grantTargetToSandboxNoOpsOnNullInputs() {
		ISandbox sandbox = mock(ISandbox.class);
		AgentRunner.grantTargetToSandbox(null, AgentRunTarget.insight("/tmp/r"));
		verifyNoInteractions(sandbox);
	}
}
