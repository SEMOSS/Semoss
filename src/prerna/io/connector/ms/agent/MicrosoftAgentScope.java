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

import prerna.auth.User;
import prerna.om.Insight;

/**
 * Opens the Microsoft agent identity a Microsoft connector reactor runs as.
 */
public final class MicrosoftAgentScope {

	private MicrosoftAgentScope() {

	}

	/**
	 * Works out whether the insight acts as a Microsoft agent identity and, if so,
	 * checks it and makes it this thread's identity.
	 *
	 * @param insight               the insight the reactor runs in
	 * @param requireMicrosoftLogin checks the user's own Microsoft login, which
	 *                              the on-behalf-of flow needs
	 * @return the open identity, to close when the reactor is done; null when the
	 *         reactor runs with the user's own Microsoft login
	 * @throws IllegalArgumentException when the chosen or bound profile is not
	 *                                  allowed or not set up
	 */
	public static MicrosoftGraphIdentity open(Insight insight, Runnable requireMicrosoftLogin) {
		MicrosoftAgentProfile profile = MicrosoftAgentProfiles.fromSocialProperties().resolve(insight);
		if (profile == null) {
			return null;
		}
		if (profile.getFlow() == MicrosoftAgentProfile.Flow.OBO) {
			requireMicrosoftLogin.run();
		}
		User user = insight.getUser();
		return MicrosoftGraphIdentity.enter(profile, user, MicrosoftAgentTokenProvider.getInstance());
	}
}
