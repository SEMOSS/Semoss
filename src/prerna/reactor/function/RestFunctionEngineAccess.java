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
package prerna.reactor.function;

import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.impl.function.RESTFunctionEngine;
import prerna.util.Utility;

/**
 * Loads a REST function engine's settings for a caller after checking that the
 * caller may view it and that it really is a REST engine.
 */
public final class RestFunctionEngineAccess {

	private static final Logger classLogger = LogManager.getLogger(RestFunctionEngineAccess.class);

	private RestFunctionEngineAccess() {
	}

	/**
	 * @param user     caller whose view permission is required
	 * @param engineId id of the engine to read
	 * @return the engine's raw settings, including the secret; callers must never return these to a client
	 * @throws IllegalArgumentException when the engine is missing, not viewable, or
	 *                                  not a REST function engine
	 */
	public static Properties properties(User user, String engineId) {
		if (engineId == null || engineId.isBlank() || !SecurityEngineUtils.userCanViewEngine(user, engineId)) {
			throw new IllegalArgumentException(
					"REST engine " + engineId + " does not exist or the user does not have access to it.");
		}
		requireRestSubtype(engineId);
		return loadedProperties(engineId, Utility.getFunctionEngine(engineId));
	}

	/**
	 * The registry returns null for an engine that was deleted or could not be
	 * started, so the caller gets a clear message instead of a null pointer.
	 */
	static Properties loadedProperties(String engineId, IFunctionEngine engine) {
		Properties props = engine == null ? null : engine.getSmssProp();
		if (props == null) {
			classLogger.warn("REST engine {} could not be loaded; it may have been deleted or failed to start", engineId);
			throw new IllegalArgumentException("REST engine " + engineId + " could not be loaded.");
		}
		return props;
	}

	/**
	 * @return validated settings, including the secret authentication headers
	 * @throws IllegalArgumentException when the engine is missing, not viewable, or
	 *                                  not a REST function engine
	 */
	public static RESTFunctionEngine.Settings load(User user, String engineId) {
		return RESTFunctionEngine.parse(properties(user, engineId));
	}

	/** Fails unless the engine is a FUNCTION engine of subtype REST. */
	public static void requireRestSubtype(String engineId) {
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		boolean isRest = typeAndSubtype != null && typeAndSubtype.length >= 2
				&& IEngine.CATALOG_TYPE.FUNCTION.name().equalsIgnoreCase(String.valueOf(typeAndSubtype[0]))
				&& FunctionTypeEnum.REST.getFunctionName().equalsIgnoreCase(String.valueOf(typeAndSubtype[1]));
		if (!isRest) {
			throw new IllegalArgumentException("Engine " + engineId + " is not a REST function engine.");
		}
	}
}
