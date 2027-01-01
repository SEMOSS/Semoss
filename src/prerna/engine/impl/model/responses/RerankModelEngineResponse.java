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
package prerna.engine.impl.model.responses;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The documents that match a query best, best first.
 *
 * <p>
 * The Python clients reply with the documents by their position in the list
 * that was sent:
 * </p>
 *
 * <pre>
 * {
 *   "response": [{"index": 2, "score": 0.94}, {"index": 0, "score": 0.31}],
 *   "numberOfTokensInPrompt": 120,
 *   "numberOfTokensInResponse": 0
 * }
 * </pre>
 */
public class RerankModelEngineResponse extends AbstractModelEngineResponse<List<RerankModelEngineResponse.Result>> {

	public static final String INDEX = "index";
	public static final String SCORE = "score";

	private static final long serialVersionUID = 1L;

	/**
	 * How well one document matches the query.
	 *
	 * @param index the document's position in the list that was sent, from 0
	 * @param score how well it matches, where higher is better; each model scores
	 *              on its own scale, so scores compare within one call only
	 */
	public record Result(int index, double score) implements Serializable {
	}

	/**
	 * Makes the response of a call that reranked.
	 *
	 * @param results                  the documents, best first
	 * @param numberOfTokensInPrompt   the tokens the model read
	 * @param numberOfTokensInResponse the tokens the model wrote, which is 0
	 */
	public RerankModelEngineResponse(List<Result> results, Integer numberOfTokensInPrompt,
			Integer numberOfTokensInResponse) {
		super(results, numberOfTokensInPrompt, numberOfTokensInResponse);
	}

	/**
	 * Gives the response as a map, with each result as a map of its index and
	 * score.
	 *
	 * @return the response, as it is sent to a caller
	 */
	@Override
	public Map<String, Object> toMap() {
		Map<String, Object> responseMap = super.toMap();
		List<Map<String, Object>> results = new ArrayList<>();
		for (Result result : this.response) {
			Map<String, Object> item = new LinkedHashMap<>();
			item.put(INDEX, result.index());
			item.put(SCORE, result.score());
			results.add(item);
		}
		responseMap.put(RESPONSE, results);
		return responseMap;
	}

	/**
	 * Reads the reply of a Python client.
	 *
	 * @param reply the reply, which is a map when the call ended well
	 * @return the response
	 * @throws IllegalArgumentException when the reply cannot be read
	 */
	public static RerankModelEngineResponse fromObject(Object reply) {
		if (!(reply instanceof Map<?, ?> map)) {
			throw new IllegalArgumentException("Expected map output. Instead received value: " + reply);
		}
		Object response = map.get(RESPONSE);
		if (!(response instanceof Collection<?> items)) {
			throw new IllegalArgumentException("Expected a list of reranked documents. Instead received: " + response);
		}
		List<Result> results = new ArrayList<>();
		for (Object item : items) {
			if (!(item instanceof Map<?, ?> result) || !(result.get(INDEX) instanceof Number index)
					|| !(result.get(SCORE) instanceof Number score)) {
				throw new IllegalArgumentException("Expected an index and a score. Instead received: " + item);
			}
			results.add(new Result(index.intValue(), score.doubleValue()));
		}
		return new RerankModelEngineResponse(results, getTokens(map.get(NUMBER_OF_TOKENS_IN_PROMPT)),
				getTokens(map.get(NUMBER_OF_TOKENS_IN_RESPONSE)));
	}
}
