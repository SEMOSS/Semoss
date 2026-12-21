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
package prerna.engine.api;

import java.util.List;
import java.util.Map;

import prerna.auth.AccessPermissionEnum;
import prerna.engine.impl.model.responses.RerankModelEngineResponse;
import prerna.om.Insight;

/**
 * A model that orders documents by how well each one answers a query. Callers
 * use this interface because Utility.getModel returns a proxy, not the concrete
 * engine, and test for it to tell a reranking model from any other:
 *
 * <pre>
 * if (!(Utility.getModel(engineId) instanceof IRerankEngine reranker)) {
 * 	throw new IllegalArgumentException("...");
 * }
 * </pre>
 */
public interface IRerankEngine extends IModelEngine {

	/**
	 * Orders documents by how well each one answers a query. A search that compares
	 * embeddings finds documents quickly; reranking what it found reads the query
	 * and each document together, so the best ones come first.
	 *
	 * @param query      what the documents are matched against
	 * @param documents  the text of each document; a blank one is never returned
	 * @param topN       the most documents to return, or null for all of them
	 * @param insight    the insight the call is made from
	 * @param parameters the parameters for the model client, or null
	 * @return the best documents first, each by its position in {@code documents}
	 *         with its score
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	RerankModelEngineResponse rerank(String query, List<String> documents, Integer topN, Insight insight,
			Map<String, Object> parameters);
}
