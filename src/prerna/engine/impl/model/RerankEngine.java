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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import prerna.ds.py.PyUtils;
import prerna.engine.api.IRerankEngine;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.EmbeddingsModelEngineResponse;
import prerna.engine.impl.model.responses.MultiModalEmbeddingsModelEngineResponse;
import prerna.engine.impl.model.responses.RerankModelEngineResponse;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.engine.impl.model.usage.ModelUsageRequest;
import prerna.engine.impl.model.usage.ModelUsageTicket;
import prerna.om.Insight;
import prerna.util.ValueUtils;

/**
 * A Python-backed reranking model. It scores documents against a query, and
 * does not chat or embed.
 *
 * <p>
 * The engine serves every provider. The init script in its settings makes the
 * provider's client, one of the rerankers of {@code genai_client}:
 * </p>
 *
 * <pre>
 * MODEL_TYPE         RERANK
 * MODEL              amazon.rerank-v1:0
 * INIT_MODEL_ENGINE  import genai_client;${VAR_NAME} = genai_client.BedrockReranker(modelId = '${MODEL}', ...)
 * </pre>
 */
public class RerankEngine extends AbstractPythonModelEngine implements IRerankEngine {

	@Override
	public RerankModelEngineResponse rerank(String query, List<String> documents, Integer topN, Insight insight,
			Map<String, Object> parameters) {
		ValueUtils.requireNonBlank(query, "A query is required to rerank documents");
		if (documents == null || documents.isEmpty()) {
			throw new IllegalArgumentException("The documents to rerank are required");
		}
		if (topN != null && topN < 1) {
			throw new IllegalArgumentException("The number of documents to return must be at least 1");
		}
		List<String> input = new ArrayList<>();
		input.add(query);
		input.addAll(documents);
		// the model reads the query again with each document
		return runCallWithoutOutput("rerank", input,
				() -> ModelUsageRequest.estimateTokens(documents)
						+ documents.size() * ModelUsageRequest.estimateTokens(query),
				insight, parameters, callParameters -> callClient(query, documents, topN, callParameters));
	}

	/**
	 * Calls {@code rerank} of the engine's Python client:
	 *
	 * <pre>
	 * model.rerank(query = "Who wrote it?", documents = ["The report was written by Ana."], top_n = 5)
	 * </pre>
	 *
	 * @param query      what the documents are matched against
	 * @param documents  the text of each document
	 * @param topN       the most documents to return, or null for all of them
	 * @param parameters the parameters for the client, or null
	 * @return the best documents first
	 */
	private RerankModelEngineResponse callClient(String query, List<String> documents, Integer topN,
			Map<String, Object> parameters) {
		checkSocketStatus();

		StringBuilder callMaker = new StringBuilder();
		callMaker.append(this.varName).append(".rerank(query = ").append(PyUtils.determineStringType(query))
				.append(", documents = ").append(PyUtils.determineStringType(documents));
		if (topN != null) {
			callMaker.append(", top_n = ").append(topN);
		}
		appendKwargs(callMaker, parameters, true);
		callMaker.append(")");

		Object output = this.pyTranslator.runDirectPyNoCancelTrace(callMaker.toString());
		// the client refused the call because the query and documents do not fit in
		// what is left of the usage limit
		if (ModelUsageTicket.callDoesNotFit(output)) {
			throw ModelUsageLimitException.doesNotFit(ModelUsageTicket.doesNotFitMessage(output));
		}
		return RerankModelEngineResponse.fromObject(output);
	}

	@Override
	public ModelTypeEnum getModelType() {
		return ModelTypeEnum.RERANK;
	}

	@Override
	public AskModelEngineResponse ask(String question, String context, Insight insight,
			Map<String, Object> parameters) {
		throw unsupportedOperation();
	}

	@Override
	public AskModelEngineResponse askRoom(InputMessage inputMessage, Room room, Map<String, Object> parameters) {
		throw unsupportedOperation();
	}

	@Override
	public AskModelEngineResponse askCall(InputMessage inputMessage, Insight insight, String roomId,
			Map<String, Object> parameters) {
		throw unsupportedOperation();
	}

	@Override
	public EmbeddingsModelEngineResponse embeddings(List<String> stringsToEmbed, Insight insight,
			Map<String, Object> parameters) {
		throw unsupportedOperation();
	}

	@Override
	public MultiModalEmbeddingsModelEngineResponse multiModalEmbeddings(List<String> text, List<String> image,
			List<String> video, Insight insight, Map<String, Object> parameters) {
		throw unsupportedOperation();
	}

	private static UnsupportedOperationException unsupportedOperation() {
		return new UnsupportedOperationException(
				"Reranking models order documents by a query. Use the Rerank or RerankDocuments reactor");
	}
}
