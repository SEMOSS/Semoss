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
package prerna.auth.utils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.util.ValueUtils;

/**
 * The types a catalog item, an engine or a project, is kept with in
 * CATALOGDEPENDENCIES: its own engine type (FUNCTION, MODEL, DATABASE, VECTOR,
 * STORAGE, GUARDRAIL) or project type (CODE, BLOCKS, INSIGHTS, SKILL, NOTEBOOK,
 * AUTOMATION, WORKSPACE). The engine and project type names do not overlap, so
 * a type alone says whether the item is an engine or a project.
 *
 * <p>
 * A type a caller gives is checked once, by {@link #normalize}, which refuses
 * one that is not a catalog type. Every other method here answers for any text,
 * so a type read back from the security database, which can be one that is no
 * longer a catalog type, is asked about with no try and catch.
 * </p>
 */
public final class CatalogTypes {

	/** Whether a catalog item is an engine or a project */
	public enum Kind {
		ENGINE, PROJECT
	}

	/**
	 * Reads the types of engines and projects by their ids, as
	 * {@link CatalogTypes#readTypesOf} does from the security database.
	 */
	@FunctionalInterface
	public interface ITypeReader {

		/**
		 * Reads the engine type or project type of each id.
		 *
		 * @param ids engine ids and project ids
		 * @return the type of each id that has one, by id
		 */
		Map<String, String> readTypesOf(Collection<String> ids);
	}

	/** The engine types an item can have, without the deprecated VENV */
	private static final List<String> ENGINE_TYPES;
	/** The project types an item can have */
	private static final List<String> PROJECT_TYPES;

	static {
		List<String> engineTypes = new ArrayList<>();
		// PROJECT is the generic kind of a project among the engine catalog types; a
		// project is kept with its own project type instead
		for (IEngine.CATALOG_TYPE type : IEngine.CATALOG_TYPE.values()) {
			if (type != IEngine.CATALOG_TYPE.PROJECT && type != IEngine.CATALOG_TYPE.VENV) {
				engineTypes.add(type.name());
			}
		}
		ENGINE_TYPES = Collections.unmodifiableList(engineTypes);
		List<String> projectTypes = new ArrayList<>();
		for (IProject.PROJECT_TYPE type : IProject.PROJECT_TYPE.values()) {
			projectTypes.add(type.name());
		}
		PROJECT_TYPES = Collections.unmodifiableList(projectTypes);
	}

	private CatalogTypes() {

	}

	/**
	 * Lists the engine types a catalog item can have.
	 *
	 * @return every engine type a catalog item can have, without VENV
	 */
	public static List<String> engineTypes() {
		return ENGINE_TYPES;
	}

	/**
	 * Lists the project types a catalog item can have.
	 *
	 * @return every project type a catalog item can have
	 */
	public static List<String> projectTypes() {
		return PROJECT_TYPES;
	}

	/**
	 * Reads a type a caller gives as it is kept: upper case and trimmed, and
	 * INSIGHT, as the UI calls it, as INSIGHTS.
	 *
	 * @param type an engine type or a project type, in any case
	 * @return the type as it is kept
	 * @throws IllegalArgumentException when the type is none of them
	 */
	public static String normalize(String type) {
		if (ValueUtils.isBlank(type)) {
			throw new IllegalArgumentException("A catalog type is required");
		}
		String normalized = normalizeOrNull(type);
		if (normalized == null) {
			throw new IllegalArgumentException(
					"Unknown catalog type '" + type + "'. Use one of " + ENGINE_TYPES + " or " + PROJECT_TYPES);
		}
		return normalized;
	}

	/**
	 * Reads a type as it is kept: upper case and trimmed, and INSIGHT, as the UI
	 * calls it, as INSIGHTS.
	 *
	 * @param type any text, or null
	 * @return the type as it is kept; null when the text is not an engine type or a
	 *         project type
	 */
	public static String normalizeOrNull(String type) {
		if (ValueUtils.isBlank(type)) {
			return null;
		}
		String normalized = type.trim().toUpperCase(Locale.ROOT);
		if ("INSIGHT".equals(normalized)) {
			return IProject.PROJECT_TYPE.INSIGHTS.name();
		}
		return ENGINE_TYPES.contains(normalized) || PROJECT_TYPES.contains(normalized) ? normalized : null;
	}

	/**
	 * A type read from the security database in the form it is kept in, or as it
	 * was stored when it is no longer an engine type or a project type, so a reply
	 * still says what the row holds.
	 *
	 * @param storedType the type a row holds, or null
	 * @return the type as it is kept, or the stored text trimmed; null when the row
	 *         holds none
	 */
	public static String normalizeIfKnown(String storedType) {
		String normalized = normalizeOrNull(storedType);
		return normalized == null ? ValueUtils.trimToNull(storedType) : normalized;
	}

	/**
	 * Whether a type is a project type.
	 *
	 * @param type any text, or null
	 * @return true for a project type, in any case; false for an engine type and
	 *         for text that is neither
	 */
	public static boolean isProjectType(String type) {
		String normalized = normalizeOrNull(type);
		return normalized != null && PROJECT_TYPES.contains(normalized);
	}

	/**
	 * Whether a type is an engine type.
	 *
	 * @param type any text, or null
	 * @return true for an engine type, in any case; false for a project type and
	 *         for text that is neither
	 */
	public static boolean isEngineType(String type) {
		String normalized = normalizeOrNull(type);
		return normalized != null && ENGINE_TYPES.contains(normalized);
	}

	/**
	 * Whether the catalog item a row of the security database names is an engine or
	 * a project, from the type the row holds. Only a project type names a project,
	 * so a type that is no longer known is read as an engine's.
	 *
	 * @param storedType the type a row holds, or null
	 * @return {@link Kind#PROJECT} for a project type, {@link Kind#ENGINE}
	 *         otherwise
	 */
	public static Kind kindOfStoredType(String storedType) {
		return isProjectType(storedType) ? Kind.PROJECT : Kind.ENGINE;
	}

	/**
	 * A project's type as it is kept, from PROJECT.TYPE. A project with no type, or
	 * one that is not a project type, such as a legacy value, is an INSIGHTS
	 * project, as {@link IProject.PROJECT_TYPE#fromSmss} reads one with none.
	 *
	 * @param projectType the PROJECT.TYPE value
	 * @return the project type
	 */
	public static String projectTypeOrInsights(String projectType) {
		String normalized = normalizeOrNull(projectType);
		return normalized != null && PROJECT_TYPES.contains(normalized) ? normalized
				: IProject.PROJECT_TYPE.INSIGHTS.name();
	}

	/**
	 * Reads the type of an engine or project from the security database alone. It
	 * never loads the engine or project, or pulls it from cloud storage, so it is
	 * safe on a cluster where the item is not loaded on this server. For several
	 * ids, {@link #readTypesOf} reads them together.
	 *
	 * @param id an engine id or a project id
	 * @return its engine type or project type, or null when it has none, as
	 *         {@link #readTypesOf} says
	 * @throws IllegalStateException when the security database cannot be read
	 */
	public static String readTypeOf(String id) {
		return ValueUtils.isBlank(id) ? null : readTypesOf(List.of(id)).get(id);
	}

	/**
	 * Reads the types of engines and projects from the security database alone. The
	 * ids are read together: the engines in one query, then the projects among the
	 * ids that are not engines in another, and a list longer than one query filters
	 * on in several. It never loads an engine or project, or pulls one from cloud
	 * storage, so it is safe on a cluster where they are not loaded on this server.
	 *
	 * @param ids engine ids and project ids; a blank one and a repeat are passed
	 *            over
	 * @return the engine type or project type of each id that has one, by id. A
	 *         project with no type is an INSIGHTS project. An id the security
	 *         database has no engine or project for has none, and neither has an
	 *         engine whose type is not a catalog type, such as VENV.
	 * @throws IllegalStateException when the security database cannot be read
	 */
	public static Map<String, String> readTypesOf(Collection<String> ids) {
		Set<String> idsToRead = new LinkedHashSet<>();
		for (String id : ids) {
			if (!ValueUtils.isBlank(id)) {
				idsToRead.add(id);
			}
		}
		Map<String, String> typeById = new HashMap<>();
		if (idsToRead.isEmpty()) {
			return typeById;
		}
		Map<String, CatalogItem> engineById = CatalogDependencyReader.readEngines(new ArrayList<>(idsToRead));
		engineById.forEach((id, engine) -> {
			String type = normalizeOrNull(engine.type());
			if (type != null) {
				typeById.put(id, type);
			}
		});
		// An id found as an engine is not read as a project, even when its engine type
		// is not a catalog type
		idsToRead.removeAll(engineById.keySet());
		CatalogDependencyReader.readProjects(new ArrayList<>(idsToRead))
				.forEach((id, project) -> typeById.put(id, project.type()));
		return typeById;
	}
}
