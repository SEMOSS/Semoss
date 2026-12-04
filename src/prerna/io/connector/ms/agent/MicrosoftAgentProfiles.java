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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import prerna.auth.User;
import prerna.om.Insight;
import prerna.util.SocialPropertiesUtil;
import prerna.util.ValueUtils;

/**
 * The Microsoft agent profiles an administrator has defined, and which one, if
 * any, a reactor run uses.
 *
 * <p>
 * The profiles are listed in {@code ms_agent_profiles} (comma separated). Which
 * Microsoft identity an insight acts as is decided, in order, by:
 * </p>
 * <ol>
 * <li>the identity chosen for the insight with {@code MicrosoftIdentity}: a
 * profile's name, or {@value #USER} for the user's own Microsoft login;</li>
 * <li>a profile bound to the insight's project ({@code bind_projects});</li>
 * <li>otherwise the user's own Microsoft login, as before profiles existed.</li>
 * </ol>
 * <p>
 * Whichever profile is picked, the user and the project have to be allowed by
 * it, each time; a profile the user may not use is an error, never a quiet
 * fall back to another identity.
 * </p>
 */
public final class MicrosoftAgentProfiles {

	/** The choice that means the user's own Microsoft login. */
	public static final String USER = "user";

	static final String PROFILES_KEY = "ms_agent_profiles";

	private final Function<String, String> settings;

	/**
	 * @param settings where settings are read from, by full key
	 */
	public MicrosoftAgentProfiles(Function<String, String> settings) {
		this.settings = settings;
	}

	/**
	 * @return the profiles defined in {@code social.properties}, read now so a
	 *         changed setting is used on the next run
	 */
	public static MicrosoftAgentProfiles fromSocialProperties() {
		SocialPropertiesUtil social = SocialPropertiesUtil.getInstance();
		return new MicrosoftAgentProfiles(social::getProperty);
	}

	/**
	 * @return the names in {@code ms_agent_profiles}
	 */
	public List<String> names() {
		return new ArrayList<>(MicrosoftAgentProfile.list(this.settings.apply(PROFILES_KEY)));
	}

	/**
	 * @param name a profile's name
	 * @return the profile
	 * @throws IllegalArgumentException when no such profile is listed
	 */
	public MicrosoftAgentProfile get(String name) {
		if (name == null || !names().contains(name.trim())) {
			throw new IllegalArgumentException("There is no Microsoft agent profile named '" + name + "'.");
		}
		return MicrosoftAgentProfile.read(name.trim(), this.settings);
	}

	/**
	 * @param user      the SEMOSS user
	 * @param projectId the project, or null
	 * @return the complete profiles the user may use from the project
	 */
	public List<MicrosoftAgentProfile> availableTo(User user, String projectId) {
		List<MicrosoftAgentProfile> out = new ArrayList<>();
		for (String name : names()) {
			MicrosoftAgentProfile profile = MicrosoftAgentProfile.read(name, this.settings);
			if (profile.missingSettings().isEmpty() && profile.allows(user, projectId)) {
				out.add(profile);
			}
		}
		return out;
	}

	/**
	 * The profile an insight's Microsoft reactors act as.
	 *
	 * @param insight the insight the reactor runs in
	 * @return the profile, or null for the user's own Microsoft login
	 * @throws IllegalArgumentException when the chosen or bound profile is
	 *                                  incomplete, or the user or project may not
	 *                                  use it
	 */
	public MicrosoftAgentProfile resolve(Insight insight) {
		if (insight == null) {
			return null;
		}
		String chosen = insight.getMicrosoftIdentity();
		String projectId = insight.getContextProjectId();
		MicrosoftAgentProfile profile;
		if (!ValueUtils.isBlank(chosen)) {
			if (USER.equals(chosen.trim())) {
				return null;
			}
			profile = get(chosen);
		} else {
			profile = boundTo(projectId);
			if (profile == null) {
				return null;
			}
		}
		check(profile, insight.getUser(), projectId);
		return profile;
	}

	/**
	 * @param profile   the profile
	 * @param user      the user
	 * @param projectId the project, or null
	 * @throws IllegalArgumentException when the profile is incomplete or not
	 *                                  allowed
	 */
	public static void check(MicrosoftAgentProfile profile, User user, String projectId) {
		List<String> missing = profile.missingSettings();
		if (!missing.isEmpty()) {
			throw new IllegalArgumentException("The Microsoft agent profile '" + profile.getName()
					+ "' is not set up. Missing in social.properties: " + String.join(", ", missing));
		}
		if (!profile.allowsUser(user)) {
			throw new IllegalArgumentException(
					"You are not allowed to use the Microsoft agent identity '" + profile.getName() + "'.");
		}
		if (!profile.allowsProject(projectId)) {
			throw new IllegalArgumentException("The Microsoft agent identity '" + profile.getName()
					+ "' may not be used from this project.");
		}
	}

	private MicrosoftAgentProfile boundTo(String projectId) {
		if (projectId == null) {
			return null;
		}
		MicrosoftAgentProfile found = null;
		for (String name : names()) {
			MicrosoftAgentProfile profile = MicrosoftAgentProfile.read(name, this.settings);
			if (profile.isBoundTo(projectId)) {
				if (found != null) {
					throw new IllegalArgumentException("The project is bound to two Microsoft agent profiles, '"
							+ found.getName() + "' and '" + name + "'. Bind it to one.");
				}
				found = profile;
			}
		}
		return found;
	}
}
