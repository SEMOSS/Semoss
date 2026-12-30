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
package prerna.reactor.engine;

import prerna.engine.logging.ProjectErrorStore;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Reads the error dashboard for a model engine editable by the signed-in user. */
public class ModelErrorsReactor extends AbstractReactor {
	public ModelErrorsReactor() {
		this.keysToGet = new String[] { "engine", "category", "range", "search", "outcome", "page", "userId", "userType", "eventId" };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		try {
			if (this.keyValue.containsKey("eventId")) {
				return new NounMetadata(ProjectErrorStore.readDetail(this.insight.getUser(), this.keyValue.get("engine"),
						true, this.keyValue.get("eventId")), PixelDataType.MAP);
			}
			return new NounMetadata(ProjectErrorStore.readEngine(this.insight.getUser(), this.keyValue.get("engine"),
					this.keyValue.get("category"), this.keyValue.get("range"), this.keyValue.get("search"),
					this.keyValue.get("outcome"), Integer.parseInt(this.keyValue.getOrDefault("page", "0")),
					this.keyValue.get("userId"), this.keyValue.get("userType")),
					PixelDataType.MAP);
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Unable to read model errors.", e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Reads error details or lists occurrences and counts for a model engine you can edit.")
				.key("engine", "Model engine id.")
				.key("category", "Error category or ALL.")
				.key("range", "UTC date range, ALL, TODAY, WEEK or FORTNIGHT.")
				.key("search", "Search operation and error type.")
				.key("outcome", "ALL or ATTEMPT_FAILED.")
				.key("page", "Zero-based page number.")
				.key("userId", "Optional exact user ID. Supply userType with it.")
				.key("userType", "Login provider label for the selected user ID.")
				.key("eventId", "Optional event ID to read stack trace and execution context instead of the list.")
				.output(java.util.Map.class, "Error details, or availability, events, totals and error-type counts.");
	}
}
