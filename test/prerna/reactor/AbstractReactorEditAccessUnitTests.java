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
package prerna.reactor;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Who the edit check a custom reactor inherits from AbstractReactor lets
 * through: the editors and owners of the engine or project.
 */
class AbstractReactorEditAccessUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	@Test
	void anEditorPassesTheEditCheck() {
		User user = anEditorWhoIsNotAnAdmin();

		assertDoesNotThrow(() -> checkEditAccess(engine(), user));
		assertDoesNotThrow(() -> checkEditAccess(project(), user));
	}

	@Test
	void someoneWithReadOnlyAccessIsRefused() throws Exception {
		SecurityEngineUtils.addEngineUser(this.owner, REQUESTER_ID, null, ENGINE, "READ_ONLY", null, null);
		SecurityProjectUtils.addProjectUser(this.owner, REQUESTER_ID, null, PROJECT, "READ_ONLY", null);

		assertRefused(engine());
		assertRefused(project());
	}

	private void assertRefused(IEngine target) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> checkEditAccess(target, this.requester));
		assertTrue(refusal.getMessage().contains(NO_PERMISSION), refusal.getMessage());
	}

	private void checkEditAccess(IEngine target, User user) {
		run(new EditingReactor(target), user, Map.of());
	}

	private static IEngine engine() {
		IEngine engine = mock(IEngine.class);
		when(engine.getEngineId()).thenReturn(ENGINE);
		return engine;
	}

	private static IProject project() {
		IProject project = mock(IProject.class);
		when(project.getEngineId()).thenReturn(PROJECT);
		return project;
	}

	/** A reactor that only makes the check, as a custom reactor does. */
	private static final class EditingReactor extends AbstractReactor {

		private final IEngine target;

		private EditingReactor(IEngine target) {
			this.target = target;
		}

		@Override
		public NounMetadata execute() {
			checkEngineEditSecurity(this.target, this.insight.getUser());
			return null;
		}

	}

}
