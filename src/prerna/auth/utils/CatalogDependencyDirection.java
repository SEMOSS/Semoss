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
package prerna.auth.utils;

import java.util.Locale;

import prerna.util.ValueUtils;

/**
 * Which way to follow the links of the catalog dependency graph from a catalog
 * item, for the graph reads that start from one.
 */
public enum CatalogDependencyDirection {

	/** What it depends on, and what those depend on */
	DEPENDENCIES,
	/** What depends on it, and what depends on those */
	DEPENDENTS,
	/** Both */
	BOTH;

	/**
	 * Reads a direction as a request sends it.
	 *
	 * @param value the direction, in any case; null or blank for BOTH
	 * @return the direction
	 * @throws IllegalArgumentException when it is none of them
	 */
	public static CatalogDependencyDirection parse(String value) {
		if (ValueUtils.isBlank(value)) {
			return BOTH;
		}
		try {
			return valueOf(value.trim().toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException(
					"Unknown direction '" + value + "'. Use DEPENDENCIES, DEPENDENTS or BOTH");
		}
	}
}
