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
package prerna.reactor.collaboration;

import java.util.Map;

import prerna.collaboration.BrainOpenEmail;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Collaboration's explicit Outlook open action; ordinary connector reads remain read-only. */
public class BrainOpenEmailReactor extends AbstractCollaborationReactor {

	public BrainOpenEmailReactor() {
		this.keysToGet = new String[] { "emailId" };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		var user = getUser();
		try {
			return mapResult(BrainOpenEmail.open(user, this.insight, getString("emailId")));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Could not ingest the opened email: " + e.getMessage(), e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Ingest an explicitly opened Outlook conversation through the owner's existing rules, "
						+ "then classify its permitted threads against current topics. Does not mark mail read.")
				.key("emailId", "The native Outlook id of the opened email")
				.output(Map.class, "The emailId, Brain threadId, and whether classification ran");
	}
}
