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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.io.connector.ms.agent.MicrosoftAgentProfile;
import prerna.io.connector.ms.agent.MicrosoftAgentProfiles;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Chooses the Microsoft identity this insight's Microsoft reactors act as, and
 * says which ones the user may choose. It changes a SEMOSS setting only and
 * calls no Microsoft service, so it needs no Microsoft login.
 *
 * <pre>
 * MicrosoftIdentity();                    which identity is in use, and the choices
 * MicrosoftIdentity(identity=["ops"]);    act as the Microsoft agent profile "ops"
 * MicrosoftIdentity(identity=["user"]);   act as the user's own Microsoft login
 * MicrosoftIdentity(identity=[""]);       back to the default
 * </pre>
 *
 * <p>
 * Only a profile the user and the insight's project are allowed to use can be
 * chosen, and the reactors check it again each time they run. The default is a
 * profile bound to the project, or else the user's own login.
 * </p>
 */
public class MicrosoftIdentityReactor extends AbstractReactor {

	static final String IDENTITY = "identity";

	public MicrosoftIdentityReactor() {
		this.keysToGet = new String[] { IDENTITY };
		this.keyRequired = new int[] { 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		if (this.insight == null) {
			throw new IllegalArgumentException("MicrosoftIdentity needs an insight.");
		}
		MicrosoftAgentProfiles profiles = MicrosoftAgentProfiles.fromSocialProperties();
		User user = this.insight.getUser();
		String projectId = this.insight.getContextProjectId();

		if (this.keyValue.containsKey(IDENTITY)) {
			String chosen = ValueUtils.trimToNull(this.keyValue.get(IDENTITY));
			if (chosen != null && !MicrosoftAgentProfiles.USER.equals(chosen)) {
				MicrosoftAgentProfiles.check(profiles.get(chosen), user, projectId);
			}
			this.insight.setMicrosoftIdentity(chosen);
		}
		return new NounMetadata(describe(profiles, user, projectId), PixelDataType.MAP,
				PixelOperationType.OPERATION);
	}

	private Map<String, Object> describe(MicrosoftAgentProfiles profiles, User user, String projectId) {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("chosen", this.insight.getMicrosoftIdentity());
		String inUse;
		try {
			MicrosoftAgentProfile profile = profiles.resolve(this.insight);
			inUse = profile == null ? MicrosoftAgentProfiles.USER : profile.getName();
		} catch (IllegalArgumentException e) {
			inUse = null;
			out.put("problem", e.getMessage());
		}
		out.put("inUse", inUse);
		List<Map<String, Object>> choices = new ArrayList<>();
		Map<String, Object> own = new LinkedHashMap<>();
		own.put("name", MicrosoftAgentProfiles.USER);
		own.put("displayName", "Your own Microsoft login");
		choices.add(own);
		for (MicrosoftAgentProfile profile : profiles.availableTo(user, projectId)) {
			Map<String, Object> choice = new LinkedHashMap<>();
			choice.put("name", profile.getName());
			choice.put("displayName", profile.getDisplayName());
			choice.put("flow", profile.getFlow().label());
			choice.put("actsAs", profile.getFlow() == MicrosoftAgentProfile.Flow.OBO ? "you, through the agent"
					: profile.getFlow() == MicrosoftAgentProfile.Flow.AGENT_USER ? profile.getAgentUser()
							: profile.getTargetUser());
			choices.add(choice);
		}
		out.put("choices", choices);
		return out;
	}
}
