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

import java.util.Properties;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import prerna.util.Constants;
import prerna.util.InternalUtility;

/**
 * Runs a class's tests on a server with Brain on, and puts the setting back
 * after each. {@link CollaborationUtils#brainEnabled()} is off unless a server
 * asks for it, so tests of what only Brain does (imported mail, topics, work
 * built from them) turn it on with this. It sets the server's own setting
 * rather than mocking the check, so code on other threads sees it too.
 */
public class BrainOnExtension implements BeforeEachCallback, AfterEachCallback {

	private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace
			.create(BrainOnExtension.class);

	private record Before(Properties settings, String brain) {
	}

	@Override
	public void beforeEach(ExtensionContext context) {
		if (InternalUtility.getCoreProp() == null) {
			InternalUtility.setCoreProp(new Properties());
		}
		Properties settings = InternalUtility.getCoreProp();
		context.getStore(NAMESPACE).put(Before.class,
				new Before(settings, settings.getProperty(Constants.COLLAB_BRAIN)));
		settings.setProperty(Constants.COLLAB_BRAIN, "true");
	}

	@Override
	public void afterEach(ExtensionContext context) {
		Before before = context.getStore(NAMESPACE).remove(Before.class, Before.class);
		if (before.brain() == null) {
			before.settings().remove(Constants.COLLAB_BRAIN);
		} else {
			before.settings().setProperty(Constants.COLLAB_BRAIN, before.brain());
		}
	}
}
