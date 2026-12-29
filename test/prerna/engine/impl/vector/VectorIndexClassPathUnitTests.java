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
package prerna.engine.impl.vector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.SemossUnitTest;
import prerna.engine.api.IVectorDatabaseEngine;

/**
 * Checks that the vector databases that read their index class with
 * {@link VectorDatabaseUtils#getIndexClass} take none that leads out of their
 * own folder. The engines are not opened, so a call that got past the check
 * would fail in another way.
 */
class VectorIndexClassPathUnitTests extends SemossUnitTest {

	static Stream<Class<? extends IVectorDatabaseEngine>> engines() {
		return Stream.of(AzureAISearchRestVectorDatabaseEngine.class, ChromaVectorDatabaseEngine.class,
				ElasticSearchRestVectorDatabaseEngine.class, FaissDatabaseEngine.class,
				MilvusVectorDatabaseEngine.class, OpenSearchRestVectorDatabaseEngine.class,
				PGVectorDatabaseEngine.class, PineConeVectorDatabaseEngine.class, WeaviateVectorDatabaseEngine.class);
	}

	@ParameterizedTest
	@MethodSource("engines")
	void aDocumentIsNeverRemovedFromAnotherFolder(Class<? extends IVectorDatabaseEngine> type) throws Exception {
		IVectorDatabaseEngine engine = type.getDeclaredConstructor().newInstance();
		Map<String, Object> parameters = new HashMap<>(Map.of("indexClass", "../../../other/assets/schema/default"));

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> engine.removeDocument(List.of("report.pdf"), parameters));

		assertEquals("Not a valid index class", refusal.getMessage());
	}
}
