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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Which models the import page offers for each provider, from the hosts the
 * catalog prices a model on.
 */
class StaticModelMetadataCatalogUnitTests {

	@TempDir
	Path folder;

	@Test
	void googleModelsAreTheOnesVertexServes() throws Exception {
		Path catalog = catalog("""
				{
					"both": {"modalities": {"output": ["text"]},
						"pricing": {"google": {"both-id": {}}, "google-vertex": {"both-id": {}}}},
					"gemini-api-only": {"modalities": {"output": ["text"]}, "pricing": {"google": {"api-id": {}}}},
					"hosted": {"modalities": {"output": ["text"]}, "pricing": {"google-vertex": {"hosted@1": {}}}}
				}""");

		assertEquals(List.of("both-id", "hosted@1"), modelIds(catalog, "google"));
	}

	@Test
	void aModelIsOfferedOnlyWhereTheCatalogPricesIt() throws Exception {
		Path catalog = catalog("""
				{
					"one": {"modalities": {"output": ["text"]}, "pricing": {"amazon-bedrock": {"vendor.one-v1:0": {}}}},
					"unpriced": {"modalities": {"output": ["text"]}},
					"picture": {"modalities": {"output": ["image"]}, "pricing": {"openai": {"picture": {}}}}
				}""");

		assertEquals(List.of("vendor.one-v1:0"), modelIds(catalog, "bedrock"));
		assertEquals(List.of(), modelIds(catalog, "openai"));
		assertEquals(List.of(), modelIds(catalog, "google"));
	}

	@Test
	void aModelThatIsNotAChatModelIsNotOfferedAsOne() throws Exception {
		Path catalog = catalog("""
				{
					"chat": {"type": "chat", "modalities": {"output": ["text"]}, "pricing": {"nvidia": {"chat": {}}}},
					"untyped": {"modalities": {"output": ["text"]}, "pricing": {"nvidia": {"untyped": {}}}},
					"reranker": {"type": "reranking", "modalities": {"output": ["text"]}, "limit": {"output": 4096},
						"pricing": {"nvidia": {"reranker": {}}}},
					"embedder": {"type": "embedding", "modalities": {"output": ["text"]},
						"pricing": {"nvidia": {"embedder": {}}}},
					"speech": {"type": "transcription", "modalities": {"output": ["text"]},
						"pricing": {"nvidia": {"speech": {}}}},
					"safety": {"type": "moderation", "modalities": {"output": ["text"]},
						"pricing": {"nvidia": {"safety": {}}}}
				}""");

		assertEquals(Set.of("chat", "untyped"), Set.copyOf(modelIds(catalog, "nvidia")));
	}

	private Path catalog(String json) throws Exception {
		return Files.writeString(this.folder.resolve("model.json"), json);
	}

	private static List<Object> modelIds(Path catalog, String host) {
		return StaticModelMetadataCatalog.listImportableModels(catalog, Set.of(host)).get(host).stream()
				.map((Map<String, Object> model) -> model.get("modelId")).toList();
	}
}
