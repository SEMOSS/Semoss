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
