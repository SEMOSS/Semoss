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
package prerna.reactor.model;

import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IRerankEngine;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Orders texts by how well each one answers a query, with a reranking model.
 * {@link prerna.reactor.vector.RerankReactor} does the same for the results of
 * a vector database search.
 */
public class RerankDocumentsReactor extends AbstractReactor {

	public RerankDocumentsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.COMMAND.getKey(),
				ReactorKeysEnum.VALUES.getKey(), ReactorKeysEnum.LIMIT.getKey(),
				ReactorKeysEnum.PARAM_VALUES_MAP.getKey() };
		this.keyRequired = new int[] { 1, 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();
		String engineId = ValueUtils.requireNonBlank(getString(ReactorKeysEnum.ENGINE.getKey()),
				"The reranking model is required");
		if (!SecurityEngineUtils.userCanViewEngine(user, engineId)) {
			throw new IllegalArgumentException(
					"Model " + engineId + " does not exist or user does not have access to this model");
		}

		String query = getString(ReactorKeysEnum.COMMAND.getKey());
		List<String> documents = getListStringFromKeyOrCurRow(ReactorKeysEnum.VALUES.getKey());
		Integer limit = getInt(ReactorKeysEnum.LIMIT.getKey());
		Map<String, Object> parameters = ValueUtils.toStringKeyMap(getMap(ReactorKeysEnum.PARAM_VALUES_MAP.getKey()));

		if (!(Utility.getModel(engineId) instanceof IRerankEngine reranker)) {
			throw new IllegalArgumentException("The RerankDocuments reactor requires a RERANK model engine");
		}
		Map<String, Object> output = reranker.rerank(query, documents, limit, this.insight, parameters).toMap();
		return new NounMetadata(output, PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Orders texts by how well each one answers a query, with a reranking model. \
				Returns the best ones first, each by its position in the list that was sent, with its score. \
				A higher score is a better match, and scores compare within one call only.\
				""").key(ReactorKeysEnum.ENGINE, "The reranking model engine ID to use.")
				.key(ReactorKeysEnum.COMMAND, "The query to order the texts by")
				.key(ReactorKeysEnum.VALUES, "The texts to order").key(ReactorKeysEnum.LIMIT,
						"The maximum number of texts to return. All of them are returned if not specified");
	}
}
