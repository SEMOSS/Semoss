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
package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.apache.commons.text.StringSubstitutor;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.ds.py.PyTranslator;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.Settings;

class AbstractPythonModelEngineTokenLimitsUnitTests {

	@Test
	void oldInitPlaceholdersUseSavedLimitsAndPythonNoneWhenClearedOnReload() throws Exception {
		Map<String, Object> row = new HashMap<>(Map.of("contextWindow", 1_000_000L, "maxOutputTokens", 64_000L));
		try (MockedStatic<SecurityModelMetadataUtils> metadata = mockStatic(SecurityModelMetadataUtils.class)) {
			metadata.when(() -> SecurityModelMetadataUtils.getModelMetadata("model-id")).thenReturn(row);
			Properties properties = new Properties();
			properties.setProperty(Constants.ENGINE, "model-id");
			properties.setProperty(Constants.ENGINE_ALIAS, "test-model");
			properties.setProperty(Settings.VAR_NAME, "test_model");
			properties.setProperty(Constants.CONTEXT_WINDOW, "128000");
			properties.setProperty(Constants.MAX_TOKENS, "4096");
			TestPythonModelEngine engine = new TestPythonModelEngine();
			engine.setBasic(true);
			engine.open(properties);

			assertEquals("build_model(context_window=1000000, max_tokens=64000)", engine.initScript());
			row.put("contextWindow", null);
			row.put("maxOutputTokens", null);
			engine.close();
			engine.open(engine.getOrigSmssProp());

			assertEquals("build_model(context_window=None, max_tokens=None)", engine.initScript());
			assertEquals(0, engine.getContextWindow());
			assertNull(engine.maxTokens);
			assertNull(engine.getSmssProp().getProperty(Constants.MAX_TOKENS));
		}
	}

	@Test
	void aBedrockAskCarriesTheEnginesContextWindowBesideItsMaximum() {
		TestBedrockEngine engine = new TestBedrockEngine(500_000, 500_000L);

		String command = ask(engine, engine.python(), Map.of("message_json", "[]"));

		assertTrue(command.contains("_semoss_context_window=500000"), command);
		assertTrue(command.contains("max_tokens=500000"), command);
	}

	@Test
	void aCallersOwnContextWindowIsDropped() {
		TestBedrockEngine engine = new TestBedrockEngine(500_000, null);
		Map<String, Object> parameters = Map.of("message_json", "[]", "_semoss_context_window", 1);

		String command = ask(engine, engine.python(), parameters);

		assertTrue(command.contains("_semoss_context_window=500000"), command);
		assertEquals(1, parameters.get("_semoss_context_window"));
	}

	@Test
	void noContextWindowIsSentWhenItIsNotKnown() {
		TestBedrockEngine engine = new TestBedrockEngine(0, null);

		assertFalse(
				ask(engine, engine.python(), Map.of("_semoss_context_window", 1)).contains("_semoss_context_window"));
	}

	@Test
	void otherEnginesDoNotSendTheirContextWindow() {
		TestPythonModelEngine engine = new TestPythonModelEngine();
		engine.contextWindow = 500_000;
		engine.varName = "test_model";
		engine.pyTranslator = mock(PyTranslator.class);

		assertFalse(ask(engine, engine.pyTranslator, Map.of("_semoss_context_window", 1))
				.contains("_semoss_context_window"));
	}

	/** The Python command an ask with these parameters runs. */
	private static String ask(AbstractPythonModelEngine engine, PyTranslator python, Map<String, Object> parameters) {
		Insight insight = mock(Insight.class);
		when(python.runDirectPyNoCancelTrace(eq(insight), anyString()))
				.thenReturn(Map.of("response", "ok", "prompt_tokens", 0, "response_tokens", 0));
		try (MockedStatic<ModelInferenceLogsUtils> logs = mockStatic(ModelInferenceLogsUtils.class)) {
			engine.askCall(null, insight, "room-test", parameters);
		}
		ArgumentCaptor<String> command = ArgumentCaptor.forClass(String.class);
		verify(python).runDirectPyNoCancelTrace(eq(insight), command.capture());
		return command.getValue();
	}

	private static class TestBedrockEngine extends BedrockEngine {
		TestBedrockEngine(int contextWindow, Long maxTokens) {
			this.contextWindow = contextWindow;
			this.maxTokens = maxTokens;
			this.varName = "test_model";
			this.pyTranslator = mock(PyTranslator.class);
		}

		PyTranslator python() {
			return this.pyTranslator;
		}

		@Override
		protected void checkSocketStatus() {
			// no Python process runs in these tests
		}
	}

	private static class TestPythonModelEngine extends AbstractPythonModelEngine {
		String initScript() {
			return new StringSubstitutor(vars)
					.replace("build_model(context_window=${CONTEXT_WINDOW}, max_tokens=${MAX_TOKENS})");
		}

		@Override
		protected void checkSocketStatus() {
			// no Python process runs in these tests
		}

		@Override
		public ModelTypeEnum getModelType() {
			return ModelTypeEnum.OPEN_AI;
		}
	}
}
