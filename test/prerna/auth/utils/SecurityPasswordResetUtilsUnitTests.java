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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AuthProvider;

/**
 * A person with a native account asks for a new password by email and sets it
 * with the token they are sent.
 */
class SecurityPasswordResetUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	private static final String ID = "test123";
	private static final String EMAIL = "test123@test.com";
	private static final String NATIVE = "NATIVE";
	private static final String NEW_PASSWORD = "newPass123456!";

	@BeforeEach
	void registerTheUser() {
		assertTrue(SecurityUpdateUtils.registerUser(null, ID, "Test User", EMAIL, "password123", NATIVE, "5551234567",
				"001", "US", true, false, false, null));
	}

	@Test
	void userEmailExists_isTrueOnlyForAnEmailWithAnAccount() throws Exception {
		assertTrue(SecurityPasswordResetUtils.userEmailExists(EMAIL, NATIVE));
		assertFalse(SecurityPasswordResetUtils.userEmailExists("test234", NATIVE));
	}

	@Test
	void getUserIdFromEmail_returnsTheIdOrNullForAnUnknownEmail() throws Exception {
		assertEquals(ID, SecurityPasswordResetUtils.getUserIdFromEmail(EMAIL, NATIVE));
		assertNull(SecurityPasswordResetUtils.getUserIdFromEmail("invalid", NATIVE));
	}

	@Test
	void allowUserResetPassword_givesATokenOnlyForAKnownNativeEmail() throws Exception {
		assertFalse(SecurityPasswordResetUtils.allowUserResetPassword(EMAIL, NATIVE).isEmpty());

		IllegalArgumentException unknownEmail = assertThrows(IllegalArgumentException.class,
				() -> SecurityPasswordResetUtils.allowUserResetPassword("test2343", NATIVE));
		assertEquals("The email 'test2343' does not exist for provider NATIVE", unknownEmail.getMessage());

		IllegalArgumentException notNative = assertThrows(IllegalArgumentException.class,
				() -> SecurityPasswordResetUtils.allowUserResetPassword("test2343", "GOOGLE"));
		assertEquals("Cannot reset password for type = 'GOOGLE'", notNative.getMessage());
	}

	@Test
	void userResetPassword_changesThePasswordOfThePersonTheTokenWasMadeFor() throws Exception {
		String token = SecurityPasswordResetUtils.allowUserResetPassword(EMAIL, NATIVE);

		Map<String, Object> user = SecurityPasswordResetUtils.userResetPassword(token, NEW_PASSWORD);

		assertEquals(ID, user.get("userId"));
		assertEquals(EMAIL, user.get("email"));
		assertTrue(SecurityNativeUserUtils.isCurrentPassword(ID, AuthProvider.NATIVE, NEW_PASSWORD));
	}

	@Test
	void deleteToken_aDeletedTokenSetsNoPassword() throws Exception {
		String token = SecurityPasswordResetUtils.allowUserResetPassword(EMAIL, NATIVE);

		SecurityPasswordResetUtils.deleteToken(token);

		Exception refusal = assertThrows(Exception.class,
				() -> SecurityPasswordResetUtils.userResetPassword(token, NEW_PASSWORD));
		assertEquals("Invalid attempt trying to update password", refusal.getMessage());
	}
}
