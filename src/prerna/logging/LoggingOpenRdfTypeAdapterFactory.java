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
package prerna.logging;

import java.util.Set;

/**
 * Masks Sesame types when audit logging. An engine from another jar can return
 * Sesame results through the proxied engine surface, so the types are known
 * here by name only.
 *
 * Values and statements are exempt because their implementations hold only the
 * data.
 */
public class LoggingOpenRdfTypeAdapterFactory extends AbstractLoggingRdfTypeAdapterFactory {

	private static final String OPENRDF_PACKAGE_PREFIX = "org.openrdf.";

	/** The types that hold only data, so they are logged with their content. */
	private static final Set<String> VALUE_TYPES = Set.of("org.openrdf.model.Value", "org.openrdf.model.Statement");

	/**
	 * Returns the start of the package names of Sesame.
	 */
	@Override
	protected String getPackagePrefix() {
		return OPENRDF_PACKAGE_PREFIX;
	}

	/**
	 * Tells whether a type is a Sesame value or statement, or inherits from one.
	 * The type is compared by name, because the Sesame classes are not available
	 * here.
	 */
	@Override
	protected boolean isValueType(Class<?> rawType) {
		// Object and an interface have no parent class, so the search ends here
		if (rawType == null) {
			return false;
		}
		if (VALUE_TYPES.contains(rawType.getName())) {
			return true;
		}
		// the value interface can come from a parent class or a parent interface
		for (Class<?> parent : rawType.getInterfaces()) {
			if (isValueType(parent)) {
				return true;
			}
		}
		return isValueType(rawType.getSuperclass());
	}
}
