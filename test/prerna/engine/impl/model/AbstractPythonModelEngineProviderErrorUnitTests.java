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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import prerna.ds.py.PyTranslator;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.responses.MultiModalEmbeddingsModelEngineResponse;
import prerna.om.Insight;
import prerna.sablecc2.om.execptions.SemossModelEngineException;

/**
 * What a user sees when the provider fails an embeddings or batch call: the
 * status code, what it means and the reference the provider's error was logged
 * under. The provider's text stays out, since it can name the AWS accounts,
 * users and policies behind the call.
 */
class AbstractPythonModelEngineProviderErrorUnitTests {

	private static final String DENIED_ACCESS = "Error code: 403. The model provider denied access. Reference: ";
	// the example account id of the AWS documentation
	private static final String ACCOUNT = "111122223333";

	// no user, so no usage limit applies
	private final Insight insight = mock(Insight.class);

	@Test
	void aClientCallGivesBackOnlyAResult() {
		TestEngine engine = new TestEngine();
		Map<String, Object> result = Map.of("response", List.of(List.of(0.1, 0.2)));
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(result, denied());

		assertSame(result, engine.runClientCall("test_model.embeddings(strings_to_embed = ['a'])"));
		SemossModelEngineException e = assertThrows(SemossModelEngineException.class,
				() -> engine.runClientCall("test_model.embeddings(strings_to_embed = ['a'])"));
		assertTrue(e.getMessage().startsWith(DENIED_ACCESS), e.getMessage());
	}

	@Test
	void anEmbeddingsErrorReachesTheUserAsItsMeaningAndAReference() {
		TestEngine engine = new TestEngine();
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(denied());

		SemossModelEngineException e = assertThrows(SemossModelEngineException.class,
				() -> engine.embeddingsCall(List.of("a"), this.insight, Map.of()));

		assertTrue(e.getMessage().startsWith(DENIED_ACCESS), e.getMessage());
		assertFalse(e.getMessage().contains(ACCOUNT), e.getMessage());
		// the provider's text stays on the error response, which is logged
		AskErrorModelEngineResponse details = assertInstanceOf(AskErrorModelEngineResponse.class, e.getErrorResponse());
		assertTrue(details.getStringResponse().contains(ACCOUNT));
	}

	@Test
	void aMultiModalCallTheProviderFailsReachesTheUserAsItsMeaningAndAReference() {
		TestEngine engine = new TestEngine();
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(denied());

		SemossModelEngineException e = assertThrows(SemossModelEngineException.class,
				() -> engine.multiModalEmbeddings(List.of("a"), null, null, this.insight, null));

		assertTrue(e.getMessage().startsWith(DENIED_ACCESS), e.getMessage());
		assertFalse(e.getMessage().contains(ACCOUNT), e.getMessage());
	}

	@Test
	void anInputTheProviderFailedOnCarriesItsMeaningAndAReference() {
		TestEngine engine = new TestEngine();
		Map<String, Object> output = new LinkedHashMap<>();
		output.put("text", List.of(item(0, null, denied()), item(1, List.of(0.1, 0.2), null)));
		output.put("image", List.of(item(0, null, "Unsupported image type: image/bmp")));
		output.put("video", List.of());
		output.put("numberOfTokensInPrompt", 4);
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(output);

		MultiModalEmbeddingsModelEngineResponse response = engine.multiModalEmbeddings(List.of("a", "b"),
				List.of("image"), null, this.insight, null);

		String error = response.getText().get(0).getError();
		assertTrue(error.startsWith(DENIED_ACCESS), error);
		assertFalse(error.contains(ACCOUNT), error);
		assertEquals(List.of(0.1, 0.2), response.getText().get(1).getEmbedding());
		// an input the client could not read keeps the client's message
		assertEquals("Unsupported image type: image/bmp", response.getImage().get(0).getError());
	}

	@Test
	void aBatchCallTheProviderFailsReachesTheUserAsItsMeaningAndAReference() {
		Map<String, Consumer<TestEngine>> calls = new LinkedHashMap<>();
		calls.put("submit", engine -> engine.submitBatch(List.of(Map.of("custom_id", "r1", "command", "hi")), null));
		calls.put("status", engine -> engine.getBatchStatus("batch_1", null));
		calls.put("results", engine -> engine.getBatchResults("batch_1", null));
		calls.put("list", engine -> engine.listBatches(null));
		calls.put("cancel", engine -> engine.cancelBatch("batch_1", null));
		for (Map.Entry<String, Consumer<TestEngine>> call : calls.entrySet()) {
			TestEngine engine = new TestEngine();
			when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(denied());

			SemossModelEngineException e = assertThrows(SemossModelEngineException.class,
					() -> call.getValue().accept(engine), call.getKey());

			assertTrue(e.getMessage().startsWith(DENIED_ACCESS), call.getKey() + ": " + e.getMessage());
			assertFalse(e.getMessage().contains(ACCOUNT), call.getKey() + ": " + e.getMessage());
		}
	}

	/** The error response of a Python client that Bedrock refused */
	private static Map<String, Object> denied() {
		Map<String, Object> denied = new LinkedHashMap<>();
		denied.put("messageType", "ERROR");
		denied.put("message", "User: arn:aws:iam::" + ACCOUNT + ":user/ExampleUser is not authorized to perform: "
				+ "bedrock:InvokeModel with an explicit deny in a service control policy");
		denied.put("error_type", "Accessdeniedexception");
		denied.put("code", 403);
		denied.put("client", "BedrockEmbedder");
		denied.put("model", "amazon.titan-embed-text-v2:0");
		denied.put("traceback", "");
		return denied;
	}

	private static Map<String, Object> item(int position, List<Double> embedding, Object error) {
		Map<String, Object> item = new LinkedHashMap<>();
		item.put("position", position);
		item.put("embedding", embedding);
		item.put("error", error);
		return item;
	}

	private static class TestEngine extends AbstractPythonModelEngine {
		private TestEngine() {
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
