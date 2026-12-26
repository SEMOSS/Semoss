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
package prerna.reactor.project;

import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.git.ProjectSpace;

public class LoadAppReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(LoadAppReactor.class);

	/**
	 * This tells the insight where it should search for custom reactors, custom
	 * python files, mcp tools, etc.
	 */

	public LoadAppReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		requireUser();

		organizeKeys();
		String context = keyValue.get(keysToGet[0]);
		if (context == null || (context = context.trim()).isEmpty()) {
			return getError("Must pass in a valid project id for the context value");
		}

		// need to replace the app with the
		boolean success = this.insight.setContext(context);
		// attempt once to directly map it with same name
		if (!success) {
			return getError("User does not have access to load the app " + context);
		}

		return loadedAppResult(context);
	}

	/**
	 * What the reactor answers once the app is the insight's context: the message,
	 * and the app's named dependencies, so the app's code finds an engine or
	 * project by the name its owner gave the dependency. A read of the dependencies
	 * that fails is logged and the app stays loaded; the answer then has the
	 * message alone.
	 *
	 * @param projectId the app that is now the insight's context
	 * @return a map of message and dependencies, each dependency name mapped to its
	 *         engine or project id
	 */
	protected NounMetadata loadedAppResult(String projectId) {
		Map<String, Object> result = new HashMap<>();
		result.put("message", loadedAppMessage(projectId));
		try {
			result.put("dependencies", SecurityCatalogDependencyUtils.getNamedDependencies(ProjectSpace.projectId(projectId)));
		} catch (RuntimeException e) {
			classLogger.warn("Loaded app {} but could not read its named dependencies", projectId, e);
		}
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	/**
	 * The message that the app is the insight's context
	 *
	 * @param projectId the app that is now the insight's context
	 * @return the message
	 */
	protected static String loadedAppMessage(String projectId) {
		return "Successfully set app context to '" + projectId + "'";
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Set the context for the insight in order to have access to app assets including custom reactors and python scripts. "
						+ "Returns message and dependencies: the app's named dependencies, each dependency name mapped to its engine or project id")
				.output(Map.class,
						"message, and dependencies: each of the app's dependency names mapped to its engine or project id");
	}

}
