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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.reactors.admin.AdminCloneEngineReactor;
import prerna.engine.api.IEngine;
import prerna.reactor.AbstractReactor;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.EngineCloneUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * The names CloneEngine and AdminCloneEngine give a clone: a name given for it
 * follows the rules for creating an engine, and the default name, made from the
 * source's display name, always follows them.
 */
class CloneEngineNameUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String INVALID_NAME = "Invalid Name: It must start with a letter and can only contain "
			+ "letters, numbers, and spaces.";
	private static final String CLONE_ID = "clone-1";

	@ParameterizedTest
	@ValueSource(strings = { "Sales.v2", "2024 Sales", "Sales/Data", "Sales (copy)" })
	void cloneEngineRefusesANameAnEngineCannotHaveBeforeCopyingAnything(String name) {
		assertNameRefused(new CloneEngineReactor(), anOwnerWhoIsNotAnAdmin(), name);
	}

	@ParameterizedTest
	@ValueSource(strings = { "Sales.v2", "2024 Sales", "Sales/Data", "Sales (copy)" })
	void adminCloneEngineRefusesANameAnEngineCannotHaveBeforeCopyingAnything(String name) {
		assertNameRefused(new AdminCloneEngineReactor(), anAdminWhoHoldsNothing(), name);
	}

	@Test
	void cloneEngineLeavesOutOfTheDefaultNameTheCharactersANameCannotHold() {
		assertDefaultName(new CloneEngineReactor(), anOwnerWhoIsNotAnAdmin(), "Sales (2024).v2", "Sales 2024 v2 Copy");
	}

	@Test
	void adminCloneEngineLeavesOutOfTheDefaultNameTheCharactersANameCannotHold() {
		assertDefaultName(new AdminCloneEngineReactor(), anAdminWhoHoldsNothing(), "2024/Sales.v2", "Sales v2 Copy");
	}

	/**
	 * Checks that a reactor refuses the name with the message the create reactors
	 * give, before anything of the source is copied.
	 *
	 * @param reactor the clone reactor
	 * @param user    a user the reactor lets clone the engine
	 * @param name    the name to refuse
	 */
	private void assertNameRefused(AbstractReactor reactor, User user, String name) {
		try (MockedStatic<EngineCloneUtility> clone = Mockito.mockStatic(EngineCloneUtility.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> run(reactor, user, Map.of("engineId", ENGINE, "catalogName", name)));

			assertEquals(INVALID_NAME, refusal.getMessage());
			clone.verifyNoInteractions();
		}
	}

	/**
	 * Checks the name a reactor gives a clone when none is given, for a source with
	 * the given display name.
	 *
	 * @param reactor      the clone reactor
	 * @param user         a user the reactor lets clone the engine
	 * @param displayName  the source's display name
	 * @param expectedName the name the clone should get
	 */
	private void assertDefaultName(AbstractReactor reactor, User user, String displayName, String expectedName) {
		IEngine source = mock(IEngine.class);
		when(source.getDisplayName()).thenReturn(displayName);
		// Utility hands back the mocked source and runs everything else for real, so
		// the name rules are the real ones
		try (MockedStatic<Utility> utility = Mockito.mockStatic(Utility.class,
				invocation -> "getEngine".equals(invocation.getMethod().getName()) ? source
						: invocation.callRealMethod());
				MockedStatic<EngineCloneUtility> clone = Mockito.mockStatic(EngineCloneUtility.class);
				MockedStatic<UserAuditTrailUtils> audit = Mockito.mockStatic(UserAuditTrailUtils.class);
				MockedStatic<UploadUtilities> uploads = Mockito.mockStatic(UploadUtilities.class)) {
			clone.when(() -> EngineCloneUtility.cloneEngine(eq(user), eq(ENGINE), eq(expectedName), any()))
					.thenReturn(CLONE_ID);
			uploads.when(() -> UploadUtilities.getEngineReturnData(user, CLONE_ID)).thenReturn(Map.of());

			run(reactor, user, Map.of("engineId", ENGINE));

			clone.verify(() -> EngineCloneUtility.cloneEngine(eq(user), eq(ENGINE), eq(expectedName), any()));
		}
	}
}
