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
package prerna.collaboration;

import java.util.Arrays;
import java.util.List;

// The archetypes a persona can be tagged with. The ids are stored, so never rename one; the labels may change.
// Keep in step with TWIN_ARCHETYPES in the collaboration front end.
public enum PersonaArchetype {

	CHIEF_OF_STAFF("chief_of_staff", "Chief of Staff"),
	OPERATIONS_LEADER("operations_leader", "Operations Leader"),
	OFFERING_LEADER("offering_leader", "Offering Leader"),
	PRODUCT_LEADER("product_leader", "Product Leader"),
	INDUSTRY_LEADER("industry_leader", "Industry Leader"),
	SECTOR_LEADER("sector_leader", "Sector Leader"),
	TALENT_LEADER("talent_leader", "Talent Leader"),
	SALES_EXCELLENCE("sales_excellence", "Sales Excellence"),
	MARKETING_LEADER("marketing_leader", "Marketing Leader"),
	GROWTH_LEADER("growth_leader", "Growth Leader");

	private final String id;
	private final String label;

	PersonaArchetype(String id, String label) {
		this.id = id;
		this.label = label;
	}

	public String id() {
		return this.id;
	}

	public String label() {
		return this.label;
	}

	public static List<String> ids() {
		return Arrays.stream(values()).map(PersonaArchetype::id).toList();
	}

	/**
	 * @param id an archetype id
	 * @throws IllegalArgumentException when the id is not one of the archetypes
	 */
	public static PersonaArchetype fromId(String id) {
		for (PersonaArchetype archetype : values()) {
			if (archetype.id.equals(id)) {
				return archetype;
			}
		}
		throw new IllegalArgumentException("Archetype must be one of: " + String.join(", ", ids()));
	}
}
