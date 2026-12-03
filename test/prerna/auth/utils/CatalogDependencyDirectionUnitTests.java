package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

/**
 * Reading the direction a catalog dependency graph request sends.
 */
class CatalogDependencyDirectionUnitTests {

	@Test
	void nothingSentReadsAsBoth() {
		assertEquals(CatalogDependencyDirection.BOTH, CatalogDependencyDirection.parse(null));
		assertEquals(CatalogDependencyDirection.BOTH, CatalogDependencyDirection.parse(" "));
	}

	@Test
	void aDirectionIsReadInAnyCaseAndTrimmed() {
		assertEquals(CatalogDependencyDirection.DEPENDENTS, CatalogDependencyDirection.parse(" dependents "));
		assertEquals(CatalogDependencyDirection.DEPENDENCIES, CatalogDependencyDirection.parse("Dependencies"));
	}

	@Test
	void anUnknownDirectionIsRefusedWithTheOnesThereAre() {
		assertEquals("Unknown direction 'UP'. Use DEPENDENCIES, DEPENDENTS or BOTH",
				assertThrows(IllegalArgumentException.class, () -> CatalogDependencyDirection.parse("UP"))
						.getMessage());
	}
}
