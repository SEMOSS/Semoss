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
package prerna.util.git.reactors;

import java.util.Map;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.reactor.AbstractReactor;

public abstract class GitBaseReactor extends AbstractReactor {

	/**
	 * Gets the access token of the user's login with a git provider. A user without
	 * one is asked to log in, which ends the command.
	 *
	 * @param provider the git provider, such as {@link AuthProvider#GITHUB}
	 * @return the access token
	 */
	protected String getToken(AuthProvider provider) {
		AccessToken login = this.insight.getUser().getAccessToken(provider);
		if (login == null) {
			throwLoginError(
					Map.of("type", "git", "message", "Please login to your " + provider.getDisplayName() + " account"));
		}
		return login.getAccess_token();
	}
}
