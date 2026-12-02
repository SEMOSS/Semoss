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

import prerna.engine.logging.ResourceBugStore;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Reads grouped bug evidence for an engine or project the caller owns. */
public class ResourceBugsReactor extends AbstractReactor {

	public ResourceBugsReactor() {
		this.keysToGet = new String[] { "scope", "id", "classification", "page" };
		this.keyRequired = new int[] { 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		try {
			return new NounMetadata(ResourceBugStore.read(this.insight.getUser(), this.keyValue.get("scope"),
					this.keyValue.get("id"), this.keyValue.getOrDefault("classification", "CONFIRMED"),
					this.keyValue.get("page")), PixelDataType.MAP);
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Unable to read resource bugs.", e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("List grouped bugs for an engine or project. Requires resource ownership or administrator access.")
				.key("scope", "The resource kind, ENGINE or PROJECT.")
				.key("id", "The unique ID of the engine or project.")
				.key("classification", "ALL, CONFIRMED, NEEDS_REVIEW or OPERATIONAL. Defaults to CONFIRMED.")
				.key("page", "Zero-based page number. Defaults to 0.")
				.output(java.util.Map.class, "Capture availability, grouped issues and whether another page is available.");
	}
}
