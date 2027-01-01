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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.ds.py.PyTranslator;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.usage.AdmittedModelCall;
import prerna.om.Insight;

/**
 * The parameters of a model call are written into the Python call by name, so a
 * name has to be a Python name. Any other is refused before Python is called.
 */
class AbstractPythonModelEngineParameterNameUnitTests {

	private final Insight insight = mock(Insight.class);

	@ParameterizedTest
	@ValueSource(strings = { "x=1) or print(", "a b", "a-b", "1a", "", "class" })
	void aChatParameterNeedsAPythonName(String name) {
		TestEngine engine = new TestEngine();
		try (MockedStatic<ModelInferenceLogsUtils> logs = mockStatic(ModelInferenceLogsUtils.class)) {
			assertThrows(IllegalArgumentException.class,
					() -> engine.askCall(null, this.insight, "room-test", Map.of(name, "y")));
		}
		verifyNoInteractions(engine.pyTranslator);
	}

	@ParameterizedTest
	@ValueSource(strings = { "x=1) or print(", "a b", "a-b", "1a", "", "class" })
	void anEmbeddingsParameterNeedsAPythonName(String name) {
		TestEngine engine = new TestEngine();
		assertThrows(IllegalArgumentException.class,
				() -> engine.embeddingsCall(List.of("a"), this.insight, Map.of(name, "y")));
		verifyNoInteractions(engine.pyTranslator);
	}

	@Test
	void aRefusedMultiModalParameterGivesBackTheUsageReservation() {
		TestEngine engine = new TestEngine();
		AdmittedModelCall admittedCall = mock(AdmittedModelCall.class);
		try (MockedStatic<ModelUsageRestrictionUtility> usage = mockStatic(ModelUsageRestrictionUtility.class)) {
			usage.when(() -> ModelUsageRestrictionUtility.admit(any(), any(), any())).thenReturn(admittedCall);
			usage.when(() -> ModelUsageRestrictionUtility.withUsageCeiling(any(), any(), any()))
					.thenAnswer(invocation -> invocation.getArgument(0));

			assertThrows(IllegalArgumentException.class, () -> engine.multiModalEmbeddings(List.of("a"), null, null,
					this.insight, Map.of("x=1) or print(", "y")));
		}
		verify(admittedCall).release();
		verifyNoInteractions(engine.pyTranslator);
	}

	@Test
	void aParameterWithAPythonNameIsWrittenAsAKeywordArgument() {
		TestEngine engine = new TestEngine();
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString()))
				.thenReturn(Map.of("response", List.of(List.of(0.1, 0.2)), "numberOfTokensInPrompt", 1));

		engine.embeddingsCall(List.of("a"), this.insight, Map.of("dimensions", 256));

		ArgumentCaptor<String> command = ArgumentCaptor.forClass(String.class);
		verify(engine.pyTranslator).runDirectPyNoCancelTrace(command.capture());
		assertEquals("test_model.embeddings(strings_to_embed = [\"a\"], dimensions=256)", command.getValue());
	}

	private static class TestEngine extends AbstractPythonModelEngine {
		TestEngine() {
			this.varName = "test_model";
			this.pyTranslator = mock(PyTranslator.class);
			setBasic(true);
		}

		@Override
		protected void checkSocketStatus() {
			// Unit tests capture the Python call instead of starting a process.
		}

		@Override
		public ModelTypeEnum getModelType() {
			return ModelTypeEnum.OPEN_AI;
		}
	}
}
