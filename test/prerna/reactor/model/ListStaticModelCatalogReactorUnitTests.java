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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The hosts the import page gets models for when it names none.
 */
class ListStaticModelCatalogReactorUnitTests {

	@TempDir
	Path folder;

	@Test
	void listsTheModelsXaiServesAndLeavesAzureOut() throws Exception {
		Path catalog = Files.writeString(this.folder.resolve("model.json"), """
				{
					"grok": {"modalities": {"output": ["text"]},
						"pricing": {"xai": {"grok-id": {}}, "azure": {"grok-id": {}}}}
				}""");
		ListStaticModelCatalogReactor reactor = new ListStaticModelCatalogReactor() {
			@Override
			Path getMetadataFile() {
				return catalog;
			}
		};
		reactor.In();

		Map<?, ?> modelsByHost = (Map<?, ?>) reactor.execute().getValue();

		assertEquals(List.of("grok-id"),
				((List<?>) modelsByHost.get("xai")).stream().map(model -> ((Map<?, ?>) model).get("modelId")).toList());
		assertFalse(modelsByHost.containsKey("azure"));
	}
}
