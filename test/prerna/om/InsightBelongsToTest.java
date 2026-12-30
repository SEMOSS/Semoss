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
package prerna.om;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;

class InsightBelongsToTest {

	private static User userWith(AuthProvider type, String id) {
		AccessToken token = new AccessToken();
		token.setProvider(type);
		token.setId(id);
		User user = new User();
		user.setAccessToken(token);
		return user;
	}

	private static Insight insightOf(User user) {
		Insight insight = mock(Insight.class, CALLS_REAL_METHODS);
		insight.setUser(user);
		return insight;
	}

	@AfterEach
	void clearTheThread() {
		ThreadStore.remove();
	}

	@Test
	void anInsightBelongsToTheSamePersonSignedInAgain() {
		Insight insight = insightOf(userWith(AuthProvider.NATIVE, "jdoe"));

		assertTrue(insight.belongsTo(userWith(AuthProvider.NATIVE, "jdoe")));
	}

	@Test
	void anInsightDoesNotBelongToAnotherPerson() {
		Insight insight = insightOf(userWith(AuthProvider.NATIVE, "jdoe"));

		assertFalse(insight.belongsTo(userWith(AuthProvider.NATIVE, "asmith")));
		assertFalse(insight.belongsTo(userWith(AuthProvider.MICROSOFT, "jdoe")));
		assertFalse(insight.belongsTo(null));
	}

	@Test
	void anInsightWithNoUserOfItsOwnBelongsToNoOneEvenWhenTheThreadHasOne() {
		User caller = userWith(AuthProvider.NATIVE, "jdoe");
		ThreadStore.setUser(caller);
		Insight insight = insightOf(null);

		assertSame(caller, insight.getUser());
		assertFalse(insight.belongsTo(caller));
	}
}
