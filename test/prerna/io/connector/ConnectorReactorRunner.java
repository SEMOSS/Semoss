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
package prerna.io.connector;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import org.json.JSONObject;
import org.mockito.MockedStatic;

import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ScanResult;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.security.HttpHelperUtility;

/**
 * Finds the connector reactors for a test and runs them with every call to the
 * provider failing, so a test can tell a value the reactor refused from one it
 * went on to send.
 */
final class ConnectorReactorRunner {

	/** What a call that got as far as the provider fails with. */
	static final String PROVIDER_CALLED = "The provider was called";

	private ConnectorReactorRunner() {
	}

	/**
	 * Scans the connector classes. The caller closes the result.
	 *
	 * @return the classes found
	 */
	static ScanResult scan() {
		return new ClassGraph().enableClasspath().enableClassInfo().acceptPackages("prerna.io.connector").scan();
	}

	/**
	 * Finds the reactors a caller can run.
	 *
	 * @param parent the class every one of them extends
	 * @return the reactors, without the abstract ones
	 */
	static List<Class<?>> reactors(Class<? extends AbstractReactor> parent) {
		try (ScanResult scan = scan()) {
			return scan.getAllSubclasses(parent.getName()).filter(info -> !info.isAbstract()).stream()
					.<Class<?>>map(ConnectorReactorRunner::load).toList();
		}
	}

	/**
	 * Loads a class the scan found, without running its static initializer.
	 *
	 * @param info the class the scan found
	 * @return the loaded class
	 */
	static Class<?> load(ClassInfo info) {
		try {
			return Class.forName(info.getName(), false, ConnectorReactorRunner.class.getClassLoader());
		} catch (ClassNotFoundException e) {
			throw new IllegalArgumentException("Could not load class " + info.getName(), e);
		}
	}

	/**
	 * Makes a reactor the way a pixel does.
	 *
	 * @param type the reactor
	 * @return a new one
	 */
	static AbstractReactor create(Class<?> type) throws ReflectiveOperationException {
		return (AbstractReactor) type.getDeclaredConstructor().newInstance();
	}

	/**
	 * Reads the keys of the tool a reactor advertises.
	 *
	 * @param type the reactor
	 * @return the schema of each key, by name
	 */
	static JSONObject advertisedKeys(Class<?> type) throws ReflectiveOperationException {
		return create(type).asMcpTool().getJSONObject("inputSchema").getJSONObject("properties");
	}

	/**
	 * Runs a reactor for a user signed in to every provider. No call ends well,
	 * since the provider is never there, so what comes back says how far it got.
	 *
	 * @param type          the reactor to run
	 * @param inputs        the inputs of the call, where a collection is one value
	 *                      for each entry, as a list in a pixel is
	 * @param insightFolder the insight folder files are read from, or null when the
	 *                      call names none
	 * @return the message the reactor failed with, which has
	 *         {@link #PROVIDER_CALLED} in it when every input was accepted
	 */
	static String failure(Class<?> type, Map<String, Object> inputs, Path insightFolder)
			throws ReflectiveOperationException {
		AbstractReactor reactor = signedIn(type, inputs, insightFolder);
		try (MockedStatic<HttpHelperUtility> http = mockStatic(HttpHelperUtility.class, call -> {
			throw new IllegalStateException(PROVIDER_CALLED);
		})) {
			return String.valueOf(assertThrows(RuntimeException.class, reactor::execute).getMessage());
		}
	}

	/**
	 * Makes a reactor that is ready to run for a user signed in to every provider.
	 * The caller stubs the calls to the provider.
	 *
	 * @param type          the reactor
	 * @param inputs        the inputs of the call, as {@link #failure} takes them
	 * @param insightFolder the insight folder files are read from, or null when the
	 *                      call names none
	 * @return the reactor
	 */
	static AbstractReactor signedIn(Class<?> type, Map<String, Object> inputs, Path insightFolder)
			throws ReflectiveOperationException {
		AccessToken token = new AccessToken();
		token.setAccess_token("token");
		// the Jira site a call goes to is the id of its token
		token.setId("site");
		User user = mock(User.class);
		when(user.getAccessToken(any())).thenReturn(token);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightFolder()).thenReturn(insightFolder == null ? null : insightFolder.toString());

		NounStore store = new NounStore("all");
		inputs.forEach((name, input) -> add(store.makeGenRowStruct(name), input));

		AbstractReactor reactor = create(type);
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}

	/**
	 * Adds an input as the type a pixel would read it as.
	 *
	 * @param values the values of the key
	 * @param input  the input
	 */
	private static void add(GenRowStruct values, Object input) {
		if (input instanceof NounMetadata noun) {
			values.add(noun);
		} else if (input instanceof Collection<?> entries) {
			entries.forEach(entry -> add(values, entry));
		} else if (input instanceof Map<?, ?>) {
			values.add(input, PixelDataType.MAP);
		} else if (input instanceof Integer number) {
			values.addInteger(number);
		} else if (input instanceof Double number) {
			values.addDecimal(number);
		} else {
			values.addLiteral(String.valueOf(input));
		}
	}
}
