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
package prerna.reactor.vector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IRerankEngine;
import prerna.engine.impl.model.responses.RerankModelEngineResponse;
import prerna.engine.impl.model.responses.RerankModelEngineResponse.Result;
import prerna.engine.impl.vector.AbstractVectorDatabaseEngine;
import prerna.om.Insight;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

class RerankReactorUnitTests {

	private static final String QUESTION = "Who wrote it?";
	private static final Map<String, Object> SKY = Map.of("Source", "sky.pdf", "Content", "The sky is blue.", "Score",
			0.2);
	private static final Map<String, Object> ANA = Map.of("Source", "ana.pdf", "Content", "Ana wrote it.", "Score",
			0.3);

	private RerankReactor reactor;
	private Insight insight;
	private IRerankEngine model;
	private MockedStatic<SecurityEngineUtils> security;
	private MockedStatic<Utility> utility;

	@BeforeEach
	void setup() {
		this.reactor = new RerankReactor();
		this.reactor.In();
		this.insight = mock(Insight.class);
		User user = mock(User.class);
		when(this.insight.getUser()).thenReturn(user);
		this.reactor.setInsight(this.insight);
		this.model = mock(IRerankEngine.class);
		this.security = mockStatic(SecurityEngineUtils.class);
		this.security.when(() -> SecurityEngineUtils.userCanViewEngine(user, "model-id")).thenReturn(true);
		this.security.when(() -> SecurityEngineUtils.userCanViewEngine(user, "function-id")).thenReturn(true);
		this.security.when(() -> SecurityEngineUtils.getEngineType("model-id")).thenReturn(IEngine.CATALOG_TYPE.MODEL);
		this.security.when(() -> SecurityEngineUtils.getEngineType("function-id"))
				.thenReturn(IEngine.CATALOG_TYPE.FUNCTION);
		this.utility = mockStatic(Utility.class);
		this.utility.when(() -> Utility.getModel("model-id")).thenReturn(this.model);
	}

	@AfterEach
	void closeMocks() {
		this.utility.close();
		this.security.close();
	}

	@Test
	void thePipedSearchResultsAreReturnedBestFirstWithTheirScores() {
		add(ReactorKeysEnum.ENGINE, "model-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY, ANA));
		rerankReturns(5, new Result(1, 0.9), new Result(0, 0.1));

		NounMetadata result = this.reactor.execute();

		assertEquals(PixelDataType.CUSTOM_DATA_STRUCTURE, result.getNounType());
		assertEquals(List.of(withRerankScore(ANA, 0.9), withRerankScore(SKY, 0.1)), result.getValue());
	}

	@Test
	void theSearchResultsCanBeGivenInTheirKey() {
		add(ReactorKeysEnum.ENGINE, "model-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		add(ReactorKeysEnum.LIMIT, "1");
		this.reactor.getNounStore().makeGenRowStruct("searchResults").add(SKY, PixelDataType.MAP);
		this.reactor.getNounStore().makeGenRowStruct("searchResults").add(ANA, PixelDataType.MAP);
		rerankReturns(1, new Result(1, 0.9));

		assertEquals(List.of(withRerankScore(ANA, 0.9)), this.reactor.execute().getValue());
	}

	@Test
	void theQuestionDefaultsToTheLastOneSearchedFor() {
		add(ReactorKeysEnum.ENGINE, "model-id");
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY, ANA));
		when(this.insight.getVar(AbstractVectorDatabaseEngine.LATEST_VECTOR_SEARCH_STATEMENT)).thenReturn(QUESTION);
		rerankReturns(5, new Result(1, 0.9));

		assertEquals(List.of(withRerankScore(ANA, 0.9)), this.reactor.execute().getValue());
	}

	@Test
	void aSearchThatFoundNothingIsNotSentToTheModel() {
		add(ReactorKeysEnum.ENGINE, "model-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of());

		assertEquals(List.of(), this.reactor.execute().getValue());
		verifyNoInteractions(this.model);
	}

	@Test
	void aFunctionEngineTakesTheSearchResults() {
		IFunctionEngine function = functionReturns("ranked");
		add(ReactorKeysEnum.ENGINE, "function-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY, ANA));

		assertEquals("ranked", this.reactor.execute().getValue());
		verify(function).execute(any());
		verifyNoInteractions(this.model);
	}

	@Test
	void theEngineCanBeNamedInTheFunctionKey() {
		functionReturns("ranked");
		add(ReactorKeysEnum.FUNCTION, "function-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY, ANA));

		assertEquals("ranked", this.reactor.execute().getValue());
	}

	@Test
	void aModelNamedInTheFunctionKeyReranksAsAModel() {
		add(ReactorKeysEnum.FUNCTION, "model-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY, ANA));
		rerankReturns(5, new Result(1, 0.9));

		assertEquals(List.of(withRerankScore(ANA, 0.9)), this.reactor.execute().getValue());
	}

	@Test
	void exactlyOneEngineIsRequired() {
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY));
		assertThrows(IllegalArgumentException.class, this.reactor::execute);

		add(ReactorKeysEnum.ENGINE, "model-id");
		add(ReactorKeysEnum.FUNCTION, "function-id");
		assertThrows(IllegalArgumentException.class, this.reactor::execute);
		verifyNoInteractions(this.model);
	}

	@Test
	void anEngineThatIsNeitherAModelNorAFunctionIsRefused() {
		this.security.when(() -> SecurityEngineUtils.userCanViewEngine(any(), eq("database-id"))).thenReturn(true);
		this.security.when(() -> SecurityEngineUtils.getEngineType("database-id"))
				.thenReturn(IEngine.CATALOG_TYPE.DATABASE);
		add(ReactorKeysEnum.ENGINE, "database-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY));

		assertTrue(assertThrows(IllegalArgumentException.class, this.reactor::execute).getMessage()
				.contains("is a DATABASE engine"));
		this.utility.verify(() -> Utility.getModel(any()), never());
		this.utility.verify(() -> Utility.getFunctionEngine(any()), never());
	}

	@Test
	void anEngineTheUserCannotSeeIsNotLookedUp() {
		add(ReactorKeysEnum.ENGINE, "someone-elses-model");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY));

		assertThrows(IllegalArgumentException.class, this.reactor::execute);
		this.security.verify(() -> SecurityEngineUtils.getEngineType(any()), never());
		this.utility.verify(() -> Utility.getModel(any()), never());
	}

	@Test
	void aModelThatDoesNotRerankIsRefused() {
		IModelEngine chatModel = mock(IModelEngine.class);
		this.utility.when(() -> Utility.getModel("model-id")).thenReturn(chatModel);
		add(ReactorKeysEnum.ENGINE, "model-id");
		add(ReactorKeysEnum.COMMAND, QUESTION);
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY));

		assertThrows(IllegalArgumentException.class, this.reactor::execute);
		verifyNoInteractions(chatModel);
	}

	@Test
	void theQuestionAndTheResultsAreRequired() {
		add(ReactorKeysEnum.ENGINE, "model-id");
		pipe(PixelDataType.CUSTOM_DATA_STRUCTURE, List.of(SKY));
		assertThrows(IllegalArgumentException.class, this.reactor::execute);

		this.reactor.getNounStore().removeNoun(PixelDataType.CUSTOM_DATA_STRUCTURE.getKey());
		add(ReactorKeysEnum.COMMAND, QUESTION);
		assertThrows(IllegalArgumentException.class, this.reactor::execute);
		verifyNoInteractions(this.model);
	}

	private void add(ReactorKeysEnum key, String value) {
		this.reactor.getNounStore().makeGenRowStruct(key.getKey()).addLiteral(value);
	}

	/** Gives the reactor the output of the one it is piped from. */
	private void pipe(PixelDataType type, List<Map<String, Object>> rows) {
		this.reactor.getNounStore().makeGenRowStruct(type.getKey()).add(new ArrayList<>(rows), type);
	}

	/**
	 * Makes the function engine return its output for the question and both
	 * results.
	 */
	private IFunctionEngine functionReturns(Object output) {
		IFunctionEngine function = mock(IFunctionEngine.class);
		this.utility.when(() -> Utility.getFunctionEngine("function-id")).thenReturn(function);
		when(function.execute(Map.of("question", QUESTION, "vector_search_results", List.of(SKY, ANA), "limit", 5)))
				.thenReturn(output);
		return function;
	}

	private void rerankReturns(int limit, Result... results) {
		when(this.model.rerank(eq(QUESTION), eq(List.of("The sky is blue.", "Ana wrote it.")), eq(limit),
				same(this.insight), any())).thenReturn(new RerankModelEngineResponse(List.of(results), 14, 0));
	}

	private static Map<String, Object> withRerankScore(Map<String, Object> row, double score) {
		Map<String, Object> ranked = new HashMap<>(row);
		ranked.put("Rerank_Score", score);
		return ranked;
	}
}
