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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * What LoadApp and SetContext answer once the app is the insight's context.
 * LoadApp answers with a map of the message and the app's named dependencies;
 * SetContext answers with the message as text.
 */
class LoadAppReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String MESSAGE = "Successfully set app context to '" + PROJECT + "'";

	/**
	 * LoadApp answers with the message and each dependency name mapped to its id.
	 */
	@Test
	void loadAppAnswersTheMessageAndTheNamedDependencies() {
		SecurityCatalogDependencyUtils.setManualDependencies(this.owner, PROJECT, CatalogTypes.readTypeOf(PROJECT),
				List.of(Dependency.manual(ENGINE, CatalogTypes.readTypeOf(ENGINE), "salesDb", "Sales numbers")));

		NounMetadata result = load(new LoadAppReactor(), true);

		assertEquals(PixelDataType.MAP, result.getNounType());
		Map<String, Object> answer = ValueUtils.toStringKeyMap(result.getValue());
		assertEquals(MESSAGE, answer.get("message"));
		assertEquals(Map.of("salesDb", ENGINE), answer.get("dependencies"));
	}

	/**
	 * An app with no named dependency gets an empty map of them.
	 */
	@Test
	void loadAppAnswersNoDependenciesForAnAppThatNamesNone() {
		Map<String, Object> answer = ValueUtils.toStringKeyMap(load(new LoadAppReactor(), true).getValue());

		assertEquals(Map.of(), answer.get("dependencies"));
	}

	/**
	 * The app stays loaded when its dependencies cannot be read, and the answer
	 * then has no dependencies entry, which is not the same as having none.
	 */
	@Test
	void loadAppStillLoadsTheAppWhenItsDependenciesCannotBeRead() {
		try (MockedStatic<SecurityCatalogDependencyUtils> dependencies = mockStatic(
				SecurityCatalogDependencyUtils.class, CALLS_REAL_METHODS)) {
			dependencies.when(() -> SecurityCatalogDependencyUtils.getNamedDependencies(PROJECT))
					.thenThrow(new IllegalStateException("The security database could not be read"));

			NounMetadata result = load(new LoadAppReactor(), true);

			assertEquals(PixelDataType.MAP, result.getNounType());
			Map<String, Object> answer = ValueUtils.toStringKeyMap(result.getValue());
			assertEquals(MESSAGE, answer.get("message"));
			assertFalse(answer.containsKey("dependencies"));
		}
	}

	/**
	 * SetContext answers with the message as text, with no dependencies read.
	 */
	@Test
	void setContextAnswersTheMessageAsText() {
		NounMetadata result = load(new SetContextReactor(), true);

		assertEquals(PixelDataType.CONST_STRING, result.getNounType());
		assertEquals(MESSAGE, result.getValue());
	}

	/**
	 * An app the user cannot load is an error from both reactors.
	 */
	@Test
	void anAppTheUserCannotLoadIsAnError() {
		for (AbstractReactor reactor : List.of(new LoadAppReactor(), new SetContextReactor())) {
			NounMetadata result = load(reactor, false);

			assertEquals(PixelDataType.ERROR, result.getNounType());
			assertEquals("User does not have access to load the app " + PROJECT, result.getValue());
		}
	}

	private NounMetadata load(AbstractReactor reactor, boolean userCanLoadTheApp) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(this.owner);
		when(insight.setContext(PROJECT)).thenReturn(userCanLoadTheApp);
		reactor.setInsight(insight);
		NounStore nouns = new NounStore(reactor.getClass().getSimpleName());
		nouns.makeGenRowStruct("project").add(PROJECT, PixelDataType.CONST_STRING);
		reactor.setNounStore(nouns);
		ThreadStore.setUser(this.owner);
		return reactor.execute();
	}
}
