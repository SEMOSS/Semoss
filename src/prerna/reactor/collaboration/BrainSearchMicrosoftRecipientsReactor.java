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

import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.collaboration.BrainPeopleUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class BrainSearchMicrosoftRecipientsReactor extends AbstractCollaborationReactor {

	private static final String QUERY = "query";

	public BrainSearchMicrosoftRecipientsReactor() {
		this.keysToGet = new String[] { QUERY };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		String query = getString(QUERY);
		if (query == null || query.trim().length() < 2) {
			return mapResult(Map.of("items", List.of()));
		}
		query = query.trim();
		if (query.length() > 128) {
			throw new IllegalArgumentException("Enter no more than 128 characters to search for a recipient.");
		}
		try {
			return mapResult(Map.of("items", BrainPeopleUtils.searchMicrosoftRecipients(user, query)));
		} catch (Exception e) {
			throw new SemossPixelException("Could not search the Microsoft 365 directory.", e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Search the signed-in user's Microsoft 365 directory for email or Teams recipients.")
				.key(QUERY, "At least two characters of a name, email address, or sign-in")
				.output(Map.class, "Matching directory contacts, returned as items");
	}
}
