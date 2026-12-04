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
package prerna.io.connector.ms.agent;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;

/** Settings, users and a fake Entra shared by the agent identity tests. */
final class AgentFixtures {

	static final String BLUEPRINT = "11111111-1111-1111-1111-111111111111";
	static final String AGENT = "22222222-2222-2222-2222-222222222222";
	static final String TENANT = "contoso.onmicrosoft.com";
	static final String ENDPOINT = "https://login.microsoftonline.com/" + TENANT + "/oauth2/v2.0/token";

	private AgentFixtures() {

	}

	/** A complete autonomous profile named ops, for ada, plus overrides. */
	static Map<String, String> settings(String... overrides) {
		Map<String, String> settings = new HashMap<>();
		settings.put("ms_agent_profiles", "ops");
		settings.put("ms_agent_ops_tenant", TENANT);
		settings.put("ms_agent_ops_blueprint_client_id", BLUEPRINT);
		settings.put("ms_agent_ops_blueprint_secret", "s3cret");
		settings.put("ms_agent_ops_agent_identity_id", AGENT);
		settings.put("ms_agent_ops_target_user", "ops@contoso.com");
		settings.put("ms_agent_ops_allowed_users", "ada@contoso.com");
		for (int i = 0; i + 1 < overrides.length; i += 2) {
			if (overrides[i + 1] == null) {
				settings.remove(overrides[i]);
			} else {
				settings.put(overrides[i], overrides[i + 1]);
			}
		}
		return settings;
	}

	static MicrosoftAgentProfile profile(String... overrides) {
		return MicrosoftAgentProfile.read("ops", settings(overrides)::get);
	}

	/** A signed in user whose primary login has this email, and maybe a Microsoft login. */
	static User user(String email, AccessToken msToken) {
		User user = mock(User.class);
		AccessToken primary = new AccessToken();
		primary.setProvider(AuthProvider.NATIVE);
		primary.setId(email);
		primary.setEmail(email);
		when(user.isLoggedIn()).thenReturn(true);
		when(user.getPrimaryLoginToken()).thenReturn(primary);
		when(user.getAccessToken(AuthProvider.MICROSOFT)).thenReturn(msToken);
		return user;
	}

	static AccessToken msLogin(String refreshToken) {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.MICROSOFT);
		token.setId("ms-ada");
		token.setEmail("ada@contoso.com");
		token.setAccess_token("ada-graph-token");
		token.setRefresh_token(refreshToken);
		return token;
	}

	/** Answers each token request with T1, T2, ... and records it. */
	static final class FakeEntra implements MicrosoftAgentTokenProvider.TokenEndpoint {
		final List<String> urls = new ArrayList<>();
		final List<Map<String, String>> forms = new ArrayList<>();
		int refuseAt = -1;

		@Override
		public AccessToken post(String url, Map<String, String> form) {
			this.urls.add(url);
			this.forms.add(new LinkedHashMap<>(form));
			if (this.forms.size() == this.refuseAt) {
				return null;
			}
			AccessToken token = new AccessToken();
			token.setAccess_token("T" + this.forms.size());
			token.setExpires_in(3600);
			return token;
		}
	}

	static MicrosoftAgentTokenProvider provider(FakeEntra entra, Map<String, String> social,
			Map<String, String> env, MicrosoftAgentTokenProvider.MetadataEndpoint metadata) {
		return new MicrosoftAgentTokenProvider(entra, metadata, social::get, env::get);
	}

	static MicrosoftAgentTokenProvider provider(FakeEntra entra) {
		return provider(entra, new HashMap<>(), new HashMap<>(), (url, headers) -> {
			throw new AssertionError("no managed identity call expected");
		});
	}
}
