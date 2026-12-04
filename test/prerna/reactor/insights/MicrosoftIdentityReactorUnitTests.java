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
package prerna.reactor.insights;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.util.SocialPropertiesUtil;

class MicrosoftIdentityReactorUnitTests {

	private MockedStatic<SocialPropertiesUtil> social;

	@BeforeEach
	void profiles() {
		Map<String, String> settings = new HashMap<>();
		settings.put("ms_agent_profiles", "ops");
		settings.put("ms_agent_ops_display_name", "Operations agent");
		settings.put("ms_agent_ops_tenant", "contoso.onmicrosoft.com");
		settings.put("ms_agent_ops_blueprint_client_id", "bp");
		settings.put("ms_agent_ops_blueprint_secret", "s");
		settings.put("ms_agent_ops_agent_identity_id", "agent");
		settings.put("ms_agent_ops_target_user", "ops@contoso.com");
		settings.put("ms_agent_ops_allowed_users", "ada@contoso.com");
		SocialPropertiesUtil properties = mock(SocialPropertiesUtil.class);
		when(properties.getProperty(anyString())).thenAnswer(call -> settings.get(call.getArgument(0)));
		this.social = mockStatic(SocialPropertiesUtil.class);
		this.social.when(SocialPropertiesUtil::getInstance).thenReturn(properties);
	}

	@AfterEach
	void close() {
		this.social.close();
	}

	private static Insight insight(String email) {
		User user = mock(User.class);
		AccessToken primary = new AccessToken();
		primary.setProvider(AuthProvider.NATIVE);
		primary.setId(email);
		primary.setEmail(email);
		when(user.isLoggedIn()).thenReturn(true);
		when(user.getPrimaryLoginToken()).thenReturn(primary);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getContextProjectId()).thenReturn("p1");
		return insight;
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> run(Insight insight, String identity) {
		MicrosoftIdentityReactor reactor = new MicrosoftIdentityReactor();
		reactor.setInsight(insight);
		reactor.In();
		if (identity != null) {
			reactor.getNounStore().makeNoun("identity").addLiteral(identity);
		}
		return (Map<String, Object>) reactor.execute().getValue();
	}

	@Test
	void choosesAnAllowedProfile() {
		Insight insight = insight("ada@contoso.com");
		run(insight, "ops");
		verify(insight).setMicrosoftIdentity("ops");
	}

	@Test
	void refusesAProfileTheUserMayNotUse() {
		Insight insight = insight("bob@contoso.com");
		assertThrows(IllegalArgumentException.class, () -> run(insight, "ops"));
		assertThrows(IllegalArgumentException.class, () -> run(insight, "sales"));
		verify(insight, never()).setMicrosoftIdentity(anyString());
	}

	@Test
	void theUsersOwnLoginAndTheDefaultCanAlwaysBeChosen() {
		Insight insight = insight("bob@contoso.com");
		run(insight, "user");
		verify(insight).setMicrosoftIdentity("user");
		run(insight, "");
		verify(insight).setMicrosoftIdentity(null);
	}

	@Test
	@SuppressWarnings("unchecked")
	void listsTheChoices() {
		Insight insight = insight("ada@contoso.com");
		Map<String, Object> result = run(insight, null);
		verify(insight, never()).setMicrosoftIdentity(anyString());
		assertEquals("user", result.get("inUse"));
		List<Map<String, Object>> choices = (List<Map<String, Object>>) result.get("choices");
		assertEquals(List.of("user", "ops"), choices.stream().map(c -> c.get("name")).toList());
		assertEquals("ops@contoso.com", choices.get(1).get("actsAs"));
		assertEquals("autonomous", choices.get(1).get("flow"));
		assertEquals(1, ((List<?>) run(insight("bob@contoso.com"), null).get("choices")).size());
	}
}
