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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * How the reply of a multi modal embeddings call is read, and what an input the
 * provider failed on carries.
 */
class MultiModalEmbeddingsModelEngineResponseUnitTests {

	private static final Map<String, Object> DENIED = Map.of("messageType", "ERROR", "message",
			"User: arn:aws:iam::111122223333:user/ExampleUser is not authorized", "code", 403);

	@Test
	void anInputTheProviderFailedOnTakesTheMessageForTheUser() {
		MultiModalEmbeddingsModelEngineResponse response = MultiModalEmbeddingsModelEngineResponse
				.fromMap(Map.of("text", List.of(item(0, DENIED)), "video", List.of(item(0, DENIED))));
		// until the engine gives it a message, the input shows no provider text
		assertNull(response.getText().get(0).getError());

		response.replaceProviderErrors(error -> "Error code: " + error.getCode());

		assertEquals("Error code: 403", response.getText().get(0).getError());
		assertEquals("Error code: 403", response.getVideo().get(0).getError());
		// and the reply sent on carries the same message
		assertEquals("Error code: 403", response.getText().get(0).toMap().get("error"));
	}

	@Test
	void anInputTheClientCouldNotReadKeepsTheClientsMessage() {
		MultiModalEmbeddingsModelEngineResponse response = MultiModalEmbeddingsModelEngineResponse
				.fromMap(Map.of("image", List.of(item(0, "Unsupported image type: image/bmp"))));

		response.replaceProviderErrors(error -> "Error code: " + error.getCode());

		assertEquals("Unsupported image type: image/bmp", response.getImage().get(0).getError());
	}

	@Test
	void anErrorResponseIsNotReadAsEmbeddings() {
		assertThrows(IllegalArgumentException.class, () -> MultiModalEmbeddingsModelEngineResponse.fromMap(DENIED));
	}

	@Test
	void theMetadataIsKeptByName() {
		MultiModalEmbeddingsModelEngineResponse response = MultiModalEmbeddingsModelEngineResponse
				.fromObject(Map.of("text", List.of(), "metadata", Map.of("dimensions", 1024)));

		assertEquals(Map.of("dimensions", 1024), response.getMetadata());
	}

	private static Map<String, Object> item(int position, Object error) {
		Map<String, Object> item = new LinkedHashMap<>();
		item.put("position", position);
		item.put("embedding", null);
		item.put("error", error);
		return item;
	}
}
