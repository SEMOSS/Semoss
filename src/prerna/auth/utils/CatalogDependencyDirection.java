package prerna.auth.utils;

import java.util.Locale;

import prerna.util.ValueUtils;

/**
 * Which way to follow the links of the catalog dependency graph from a catalog
 * item, for the graph reads that start from one.
 */
public enum CatalogDependencyDirection {

	/** What it depends on, and what those depend on */
	DEPENDENCIES,
	/** What depends on it, and what depends on those */
	DEPENDENTS,
	/** Both */
	BOTH;

	/**
	 * Reads a direction as a request sends it.
	 *
	 * @param value the direction, in any case; null or blank for BOTH
	 * @return the direction
	 * @throws IllegalArgumentException when it is none of them
	 */
	public static CatalogDependencyDirection parse(String value) {
		if (ValueUtils.isBlank(value)) {
			return BOTH;
		}
		try {
			return valueOf(value.trim().toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException(
					"Unknown direction '" + value + "'. Use DEPENDENCIES, DEPENDENTS or BOTH");
		}
	}
}
