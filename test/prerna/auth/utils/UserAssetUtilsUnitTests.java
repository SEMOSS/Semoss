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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;

import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;

/**
 * The project that holds the files of one person, one for each of their logins.
 */
class UserAssetUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	///
	/// Constants
	///

	@Test
	void theAssetProjectNameAndTheHiddenFileNameAreFixed() {
		assertEquals("Asset", UserAssetUtils.ASSET_APP_NAME);
		assertEquals(".semoss", UserAssetUtils.HIDDEN_FILE);
	}

	///
	/// registerUserAssetProject
	///

	@Test
	void registerUserAssetProject_savesTheProjectOfALogin() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		AccessToken token = user.getAccessToken(AuthProvider.NATIVE);
		String projectId = UUID.randomUUID().toString();

		UserAssetUtils.registerUserAssetProject(token, projectId);

		// Verify the asset was registered
		String retrievedProjectId = UserAssetUtils.getUserAssetProject(token);
		assertEquals(projectId, retrievedProjectId);
	}

	@Test
	void registerUserAssetProject_savesTheProjectOfAUserAndProvider() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		String projectId = UUID.randomUUID().toString();

		UserAssetUtils.registerUserAssetProject(user, AuthProvider.NATIVE, projectId);

		// Verify the asset was registered
		String retrievedProjectId = UserAssetUtils.getUserAssetProject(user, AuthProvider.NATIVE);
		assertEquals(projectId, retrievedProjectId);
	}

	///
	/// getUserAssetProject
	///

	@Test
	void getUserAssetProject_isNullWhenNoneIsRegistered() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		String retrievedProjectId = UserAssetUtils.getUserAssetProject(user, AuthProvider.NATIVE);
		assertNull(retrievedProjectId);
	}

	///
	/// isAssetProject
	///

	@Test
	void isAssetProject_isTrueForARegisteredAssetProject() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		String projectId = UUID.randomUUID().toString();

		UserAssetUtils.registerUserAssetProject(user, AuthProvider.NATIVE, projectId);

		assertTrue(UserAssetUtils.isAssetProject(projectId));
	}

	@Test
	void isAssetProject_isFalseForAnOrdinaryProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		assertFalse(UserAssetUtils.isAssetProject("pid1"));
	}

	@Test
	void isAssetProject_isFalseForAnUnknownId() {
		String projectId = UUID.randomUUID().toString();

		assertFalse(UserAssetUtils.isAssetProject(projectId));
	}

	///
	/// Multiple Users
	///

	@Test
	void getUserAssetProject_returnsEachPersonsOwnProject() throws Exception {
		User user1 = UnitTestSecurityAuthUtils.createUser("user1", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		String projectId1 = UUID.randomUUID().toString();
		String projectId2 = UUID.randomUUID().toString();

		UserAssetUtils.registerUserAssetProject(user1, AuthProvider.NATIVE, projectId1);
		UserAssetUtils.registerUserAssetProject(user2, AuthProvider.NATIVE, projectId2);

		assertEquals(projectId1, UserAssetUtils.getUserAssetProject(user1, AuthProvider.NATIVE));
		assertEquals(projectId2, UserAssetUtils.getUserAssetProject(user2, AuthProvider.NATIVE));
	}
}
