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

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * What embeddings are for.
 *
 * <p>
 * Some embedding models embed a text to be searched and the question that
 * searches for it differently, and match best when told which one they are
 * given. A vector database says so with each embeddings call, in the
 * {@link #PARAMETER} parameter. The Python clients turn it into the setting of
 * the model's provider, and leave it out for a model that has none.
 * </p>
 */
public enum EmbeddingPurposeEnum {

	/** Text that is stored, to be searched later */
	DOCUMENT,
	/** Text that searches what is stored */
	QUERY;

	/** The embeddings parameter that carries the purpose */
	public static final String PARAMETER = "embedding_purpose";

	/**
	 * Makes the parameters of an embeddings call for this purpose, as a new map the
	 * caller can add to.
	 *
	 * @return the parameters, such as {@code {"embedding_purpose": "query"}}
	 */
	public Map<String, Object> toParameters() {
		Map<String, Object> parameters = new HashMap<>();
		parameters.put(PARAMETER, name().toLowerCase(Locale.ROOT));
		return parameters;
	}
}
