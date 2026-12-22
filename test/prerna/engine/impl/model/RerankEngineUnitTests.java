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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import prerna.ds.py.PyTranslator;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IRerankEngine;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.responses.RerankModelEngineResponse;
import prerna.engine.impl.model.responses.RerankModelEngineResponse.Result;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.engine.impl.pipeline.EngineProxyFactory;
import prerna.om.Insight;
import prerna.sablecc2.om.execptions.SemossModelEngineException;

/**
 * How a reranking engine works: what it checks before the call, the Python call
 * it makes, what it does with the reply and what it refuses.
 */
class RerankEngineUnitTests {

	private static final List<String> DOCUMENTS = List.of("The sky is blue.", "Ana said \"I wrote it\".");

	// no user, so no usage limit applies
	private final Insight insight = mock(Insight.class);

	@Test
	void theQueryAndDocumentsReachThePythonClient() {
		TestEngine engine = new TestEngine();
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(
				Map.of("response", List.of(Map.of("index", 1, "score", 0.9)), "numberOfTokensInPrompt", 14));
		Map<String, Object> parameters = new LinkedHashMap<>();
		parameters.put("truncate", "START");

		RerankModelEngineResponse response = engine.rerank("Who wrote it?", DOCUMENTS, 1, this.insight, parameters);

		assertEquals(List.of(new Result(1, 0.9)), response.getResponse());
		assertEquals(14, response.getNumberOfTokensInPrompt());
		ArgumentCaptor<String> command = ArgumentCaptor.forClass(String.class);
		verify(engine.pyTranslator).runDirectPyNoCancelTrace(command.capture());
		assertEquals(
				"test_model.rerank(query = \"Who wrote it?\", documents = "
						+ "[\"The sky is blue.\", \"Ana said \\\"I wrote it\\\".\"], top_n = 1, truncate=\"START\")",
				command.getValue());
		// the caller's parameters are left as they are
		assertEquals(Map.of("truncate", "START"), parameters);
	}

	@Test
	void everyDocumentIsRankedWhenNoLimitIsGiven() {
		TestEngine engine = new TestEngine();
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(Map.of("response", List.of()));

		engine.rerank("Who wrote it?", List.of("a"), null, this.insight, null);

		verify(engine.pyTranslator)
				.runDirectPyNoCancelTrace("test_model.rerank(query = \"Who wrote it?\", documents = [\"a\"])");
	}

	@Test
	void aParameterNameThatIsNotAPythonNameIsRefused() {
		TestEngine engine = new TestEngine();
		Map<String, Object> parameters = Map.of("x=1) or print(", "y");

		assertThrows(IllegalArgumentException.class,
				() -> engine.rerank("Who wrote it?", DOCUMENTS, 1, this.insight, parameters));
		verifyNoInteractions(engine.pyTranslator);
	}

	@Test
	void aCallThatDoesNotFitIsRefusedAsAUsageLimit() {
		TestEngine engine = new TestEngine();
		Map<String, Object> refused = new LinkedHashMap<>();
		refused.put("messageType", "ERROR");
		refused.put("response", "There is not enough left of your usage limit for this request");
		refused.put("code", 429);
		refused.put("reason", "USAGE_LIMIT_DOES_NOT_FIT");
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(refused);

		assertThrows(ModelUsageLimitException.class,
				() -> engine.rerank("Who wrote it?", DOCUMENTS, 1, this.insight, null));
	}

	@Test
	void aProviderErrorReachesTheUserAsItsMeaningAndAReference() {
		TestEngine engine = new TestEngine();
		Map<String, Object> denied = new LinkedHashMap<>();
		denied.put("messageType", "ERROR");
		denied.put("message",
				"User: arn:aws:iam::111122223333:user/ExampleUser is not authorized to perform: " + "bedrock:Rerank");
		denied.put("error_type", "Accessdeniedexception");
		denied.put("code", 403);
		denied.put("client", "BedrockReranker");
		denied.put("model", "cohere.rerank-v3-5:0");
		denied.put("traceback", "");
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenReturn(denied);

		SemossModelEngineException e = assertThrows(SemossModelEngineException.class,
				() -> engine.rerank("Who wrote it?", DOCUMENTS, 1, this.insight, null));

		assertTrue(e.getMessage().startsWith("Error code: 403. The model provider denied access. Reference: "),
				e.getMessage());
		assertFalse(e.getMessage().contains("111122223333"), e.getMessage());
	}

	@Test
	void theQueryDocumentsAndLimitAreChecked() {
		TestEngine engine = new TestEngine();

		assertThrows(IllegalArgumentException.class, () -> engine.rerank(" ", DOCUMENTS, 1, this.insight, null));
		assertThrows(IllegalArgumentException.class, () -> engine.rerank("Who?", null, 1, this.insight, null));
		assertThrows(IllegalArgumentException.class, () -> engine.rerank("Who?", List.of(), 1, this.insight, null));
		assertThrows(IllegalArgumentException.class, () -> engine.rerank("Who?", DOCUMENTS, 0, this.insight, null));
		verifyNoInteractions(engine.pyTranslator);
	}

	@Test
	void theEngineDoesNotChatOrEmbed() {
		TestEngine engine = new TestEngine();

		assertThrows(UnsupportedOperationException.class, () -> engine.ask("Hello", null, this.insight, null));
		assertThrows(UnsupportedOperationException.class, () -> engine.askRoom(null, null, null));
		assertThrows(UnsupportedOperationException.class,
				() -> engine.askCall((InputMessage) null, this.insight, "room-test", null));
		assertThrows(UnsupportedOperationException.class, () -> engine.embeddings(List.of("a"), this.insight, null));
		assertThrows(UnsupportedOperationException.class,
				() -> engine.multiModalEmbeddings(List.of("a"), null, null, this.insight, null));
		assertFalse(engine.supportsBatch());
		verifyNoInteractions(engine.pyTranslator);
	}

	@Test
	void onlyARerankingModelCanBeUsedAsOneBehindTheProxy() {
		RerankEngine reranker = mock(RerankEngine.class);
		BedrockEngine chatModel = mock(BedrockEngine.class);
		for (IModelEngine engine : List.of(reranker, chatModel)) {
			when(engine.getSmssProp()).thenReturn(new CaseInsensitiveProperties());
			when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.MODEL);
			when(engine.getEngineId()).thenReturn("engine");
			when(engine.getCatalogSubType(any())).thenReturn("BEDROCK");
		}

		assertInstanceOf(IRerankEngine.class, EngineProxyFactory.createGuardedModelEngine(reranker));
		assertFalse(EngineProxyFactory.createGuardedModelEngine(chatModel) instanceof IRerankEngine);
	}

	@Test
	void theModelTypeMakesTheEngine() {
		assertEquals(RerankEngine.class.getName(), ModelTypeEnum.getEnumFromName("RERANK").getModelClass());
		assertEquals(ModelTypeEnum.RERANK, new TestEngine().getModelType());
	}

	@Test
	void anErrorOfTheClientReachesTheCaller() {
		TestEngine engine = new TestEngine();
		IllegalStateException failure = new IllegalStateException("The process stopped");
		when(engine.pyTranslator.runDirectPyNoCancelTrace(anyString())).thenThrow(failure);

		assertSame(failure, assertThrows(IllegalStateException.class,
				() -> engine.rerank("Who wrote it?", DOCUMENTS, 1, this.insight, null)));
	}

	private static class TestEngine extends RerankEngine {
		TestEngine() {
			this.varName = "test_model";
			this.pyTranslator = mock(PyTranslator.class);
			setBasic(true);
		}

		@Override
		protected void checkSocketStatus() {
			// Unit tests capture the Python call instead of starting a process.
		}
	}
}
