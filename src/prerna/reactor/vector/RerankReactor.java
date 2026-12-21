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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.api.IRerankEngine;
import prerna.engine.impl.model.responses.RerankModelEngineResponse;
import prerna.engine.impl.vector.AbstractVectorDatabaseEngine;
import prerna.engine.impl.vector.VectorDatabaseCSVTable;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Orders the results of a vector database search by how well each one answers
 * the question. The search finds many results quickly, and the reranking model
 * reads each one with the question to pick the best of them:
 *
 * <pre>
 * VectorDatabaseQuery(engine = ["..."], command = ["Who wrote it?"], limit = [50])
 *     | Rerank(engine = ["..."], command = ["Who wrote it?"], limit = [5]);
 * </pre>
 *
 * <p>
 * The results can also be given in the {@value #SEARCH_RESULTS} key. The engine
 * is a reranking model, or a function engine that reranks, which returns its
 * own output; its type in the catalog says which.
 * </p>
 */
public class RerankReactor extends AbstractReactor {

	/** The engine to rerank with, which can also be given in the function key */
	private static final String ENGINE_KEYS = ReactorKeysEnum.ENGINE.getKey() + "," + ReactorKeysEnum.FUNCTION.getKey();
	private static final String SEARCH_RESULTS = "searchResults";
	/** What each result gets its score in, beside the score of the search */
	private static final String RERANK_SCORE = "Rerank_Score";
	private static final int DEFAULT_LIMIT = 5;

	public RerankReactor() {
		this.keysToGet = new String[] { ENGINE_KEYS, ReactorKeysEnum.COMMAND.getKey(), SEARCH_RESULTS,
				ReactorKeysEnum.LIMIT.getKey(), ReactorKeysEnum.PARAM_VALUES_MAP.getKey() };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();
		String engineId = getEngineId();
		if (!SecurityEngineUtils.userCanViewEngine(user, engineId)) {
			throw new IllegalArgumentException(
					"Engine " + engineId + " does not exist or user does not have access to it");
		}
		String question = getQuestion();
		List<Map<String, Object>> searchResults = getSearchResults();
		int limit = getInt(ReactorKeysEnum.LIMIT.getKey(), DEFAULT_LIMIT);

		IEngine.CATALOG_TYPE engineType = SecurityEngineUtils.getEngineType(engineId);
		return switch (engineType) {
		case MODEL -> rerankWithModel(engineId, question, searchResults, limit);
		case FUNCTION -> rerankWithFunction(engineId, question, searchResults, limit);
		default -> throw new IllegalArgumentException("Rerank needs a reranking model or a function engine, and "
				+ engineId + " is a " + engineType + " engine");
		};
	}

	/**
	 * The engine to rerank with, from the engine key or the function key.
	 *
	 * @return the engine ID
	 */
	private String getEngineId() {
		List<String> engineIds = getListStringForAliasedKey(ENGINE_KEYS).stream().map(ValueUtils::trimToNull)
				.filter(Objects::nonNull).toList();
		if (engineIds.size() != 1) {
			throw new IllegalArgumentException("Provide one reranking model or function engine");
		}
		return engineIds.get(0);
	}

	/**
	 * Reranks with a model engine.
	 *
	 * @param modelId       the model engine
	 * @param question      what was searched for
	 * @param searchResults the results of the search
	 * @param limit         the most results to return
	 * @return the best results first, each with its score
	 */
	private NounMetadata rerankWithModel(String modelId, String question, List<Map<String, Object>> searchResults,
			int limit) {
		if (!(Utility.getModel(modelId) instanceof IRerankEngine reranker)) {
			throw new IllegalArgumentException("The Rerank reactor requires a RERANK model engine");
		}
		List<Map<String, Object>> ranked = new ArrayList<>();
		// a search that found nothing has nothing to rank
		if (!searchResults.isEmpty()) {
			List<String> documents = searchResults.stream().map(RerankReactor::contentOf).toList();
			Map<String, Object> parameters = ValueUtils
					.toStringKeyMap(getMap(ReactorKeysEnum.PARAM_VALUES_MAP.getKey()));
			RerankModelEngineResponse response = reranker.rerank(question, documents, limit, this.insight, parameters);
			for (RerankModelEngineResponse.Result result : response.getResponse()) {
				Map<String, Object> row = new LinkedHashMap<>(searchResults.get(result.index()));
				row.put(RERANK_SCORE, result.score());
				ranked.add(row);
			}
		}
		return new NounMetadata(ranked, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);
	}

	/**
	 * Reranks with a function engine, which takes the {@code question}, the
	 * {@code vector_search_results} and the {@code limit}.
	 *
	 * @param functionId    the function engine
	 * @param question      what was searched for
	 * @param searchResults the results of the search
	 * @param limit         the most results to return
	 * @return what the function returns
	 */
	private NounMetadata rerankWithFunction(String functionId, String question, List<Map<String, Object>> searchResults,
			int limit) {
		Map<String, Object> parameters = new HashMap<>();
		parameters.put("question", question);
		parameters.put("vector_search_results", searchResults);
		parameters.put("limit", limit);
		IFunctionEngine function = Utility.getFunctionEngine(functionId);
		return new NounMetadata(function.execute(parameters), PixelDataType.VECTOR);
	}

	/**
	 * The question to rank by: the command, or else the last question the insight
	 * asked a FAISS vector database, which keeps it in a variable.
	 *
	 * @return the question
	 */
	private String getQuestion() {
		String question = ValueUtils.trimToNull(getString(ReactorKeysEnum.COMMAND.getKey()));
		if (question == null) {
			question = ValueUtils
					.trimToNull(this.insight.getVar(AbstractVectorDatabaseEngine.LATEST_VECTOR_SEARCH_STATEMENT));
		}
		return ValueUtils.requireNonBlank(question, "The question to rank the search results by is required");
	}

	/**
	 * The results to rank: the ones in the key, or else the output of the reactor
	 * this one is piped from.
	 *
	 * @return the results, in the order of the search
	 */
	private List<Map<String, Object>> getSearchResults() {
		for (String key : List.of(SEARCH_RESULTS, PixelDataType.CUSTOM_DATA_STRUCTURE.getKey(),
				PixelDataType.VECTORDB.getKey())) {
			GenRowStruct values = this.store.getGenRowStruct(key);
			if (values == null || values.isEmpty()) {
				continue;
			}
			// a search returns all its results as one list, and results written in the
			// pixel come as one value each
			List<Object> results = new ArrayList<>();
			for (Object value : values.getAllValues()) {
				if (value instanceof Collection<?> rows) {
					results.addAll(rows);
				} else {
					results.add(value);
				}
			}
			return ValueUtils.toStringKeyMaps(results);
		}
		throw new IllegalArgumentException("Reranker is unable to find vector search results");
	}

	/**
	 * The text of a search result. A result without any is blank, so the model
	 * leaves it out.
	 *
	 * @param searchResult a row of the search
	 * @return the text
	 */
	private static String contentOf(Map<String, Object> searchResult) {
		for (Map.Entry<String, Object> entry : searchResult.entrySet()) {
			if (VectorDatabaseCSVTable.CONTENT.equalsIgnoreCase(entry.getKey())) {
				return ValueUtils.toStringOrEmpty(entry.getValue());
			}
		}
		return "";
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Orders the results of a vector database search by how well each one answers the question, \
				with a reranking model, and returns the best ones first. \
				Search with a higher limit than needed, then rerank to keep the best few.\
				""")
				.key(ReactorKeysEnum.ENGINE,
						"The engine ID to rerank with: a reranking model, or a function engine that reranks")
				.key(ReactorKeysEnum.COMMAND,
						"The question to order the results by. Defaults to the last one asked of a FAISS vector database in the insight")
				.key(SEARCH_RESULTS,
						"The results of the vector database search. Defaults to the output this reactor is piped from")
				.key(ReactorKeysEnum.LIMIT, "The maximum number of results to return. Defaults to 5 if not specified");
	}
}
