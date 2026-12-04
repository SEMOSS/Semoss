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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * The engine types and project types a catalog item is kept with: the one check
 * of a type a caller gives, the answers for any text, such as a type a row
 * holds that is no longer a catalog type, and the read of the types of ids from
 * the security database.
 */
public class CatalogTypesUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final List<String> ENGINE_TYPES = List.of("FUNCTION", "MODEL", "DATABASE", "VECTOR", "STORAGE",
			"GUARDRAIL");
	private static final List<String> PROJECT_TYPES = List.of("CODE", "BLOCKS", "INSIGHTS", "SKILL", "NOTEBOOK",
			"AUTOMATION", "WORKSPACE");
	/** Text that is not a catalog type: none, the old PROJECT, and retired types */
	private static final List<String> NOT_CATALOG_TYPES = Arrays.asList(null, "", "  ", "PROJECT", "VENV", "RETIRED");

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	@BeforeEach
	void setup() throws Exception {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		User owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createEngine("function1", "Function", IEngine.CATALOG_TYPE.FUNCTION, owner);
		UnitTestSecurityAuthUtils.createEngine("model1", "Model", IEngine.CATALOG_TYPE.MODEL, owner);
		UnitTestSecurityAuthUtils.createEngine("venv1", "Venv", IEngine.CATALOG_TYPE.VENV, owner);
		UnitTestSecurityAuthUtils.createProjectOfType("skill1", "Skill", "SKILL", owner);
		UnitTestSecurityAuthUtils.createProject("insight1", "Insight", owner);
		UnitTestSecurityAuthUtils.createProject("legacy1", "Legacy", owner);
		UnitTestSecurityAuthUtils.createProject("untyped1", "Untyped", owner);
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET TYPE='insight' WHERE PROJECTID='insight1'",
				QueryExecutionUtility.NO_PARAMETERS);
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET TYPE=NULL WHERE PROJECTID='untyped1'",
				QueryExecutionUtility.NO_PARAMETERS);
	}

	@AfterEach
	void cleanup() throws SQLException {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void theTypesAreTheEngineTypesWithoutVenvAndTheProjectTypes() {
		assertEquals(ENGINE_TYPES.size(), CatalogTypes.engineTypes().size());
		assertTrue(CatalogTypes.engineTypes().containsAll(ENGINE_TYPES));
		assertEquals(PROJECT_TYPES.size(), CatalogTypes.projectTypes().size());
		assertTrue(CatalogTypes.projectTypes().containsAll(PROJECT_TYPES));
	}

	@Test
	void normalize_readsATypeInAnyCaseAndRefusesTextThatIsNotACatalogType() {
		assertEquals("MODEL", CatalogTypes.normalize(" model "));
		assertEquals("SKILL", CatalogTypes.normalize("Skill"));
		assertEquals("INSIGHTS", CatalogTypes.normalize("insight"));

		for (String notAType : NOT_CATALOG_TYPES) {
			assertThrows(IllegalArgumentException.class, () -> CatalogTypes.normalize(notAType), notAType);
		}
		assertEquals("A catalog type is required",
				assertThrows(IllegalArgumentException.class, () -> CatalogTypes.normalize(" ")).getMessage());
		assertTrue(assertThrows(IllegalArgumentException.class, () -> CatalogTypes.normalize("Venv")).getMessage()
				.startsWith("Unknown catalog type 'Venv'. Use one of "));
	}

	@Test
	void normalizeOrNull_answersNullWhereNormalizeRefuses() {
		assertEquals("MODEL", CatalogTypes.normalizeOrNull(" model "));
		assertEquals("INSIGHTS", CatalogTypes.normalizeOrNull("insight"));
		for (String notAType : NOT_CATALOG_TYPES) {
			assertNull(CatalogTypes.normalizeOrNull(notAType), notAType);
		}
	}

	@Test
	void normalizeIfKnown_keepsWhatARowHoldsWhenItIsNotACatalogType() {
		assertEquals("MODEL", CatalogTypes.normalizeIfKnown(" model "));
		assertEquals("INSIGHTS", CatalogTypes.normalizeIfKnown("insight"));
		assertEquals("Retired", CatalogTypes.normalizeIfKnown(" Retired "));
		assertEquals("VENV", CatalogTypes.normalizeIfKnown("VENV"));
		assertNull(CatalogTypes.normalizeIfKnown(null));
		assertNull(CatalogTypes.normalizeIfKnown("  "));
	}

	@Test
	void aTypeIsAnEngineTypeOrAProjectTypeOrNeither() {
		for (String type : ENGINE_TYPES) {
			assertTrue(CatalogTypes.isEngineType(type), type);
			assertTrue(CatalogTypes.isEngineType(type.toLowerCase()), type);
			assertFalse(CatalogTypes.isProjectType(type), type);
			assertEquals(CatalogTypes.Kind.ENGINE, CatalogTypes.kindOfStoredType(type), type);
		}
		for (String type : PROJECT_TYPES) {
			assertTrue(CatalogTypes.isProjectType(type), type);
			assertTrue(CatalogTypes.isProjectType(" " + type.toLowerCase() + " "), type);
			assertFalse(CatalogTypes.isEngineType(type), type);
			assertEquals(CatalogTypes.Kind.PROJECT, CatalogTypes.kindOfStoredType(type), type);
		}
		assertTrue(CatalogTypes.isProjectType("insight"));
		for (String notAType : NOT_CATALOG_TYPES) {
			assertFalse(CatalogTypes.isEngineType(notAType), notAType);
			assertFalse(CatalogTypes.isProjectType(notAType), notAType);
		}
	}

	@Test
	void kindOfStoredType_readsOnlyAProjectTypeAsAProject() {
		for (String notAType : NOT_CATALOG_TYPES) {
			assertEquals(CatalogTypes.Kind.ENGINE, CatalogTypes.kindOfStoredType(notAType), notAType);
		}
	}

	@Test
	void projectTypeOrInsights_readsAProjectWithNoProjectTypeAsInsights() {
		assertEquals("CODE", CatalogTypes.projectTypeOrInsights(" code "));
		assertEquals("INSIGHTS", CatalogTypes.projectTypeOrInsights("insight"));
		assertEquals("INSIGHTS", CatalogTypes.projectTypeOrInsights("MODEL"));
		assertEquals("INSIGHTS", CatalogTypes.projectTypeOrInsights("APP"));
		for (String notAType : NOT_CATALOG_TYPES) {
			assertEquals("INSIGHTS", CatalogTypes.projectTypeOrInsights(notAType), notAType);
		}
	}

	@Test
	void readTypesOf_readsEnginesAndProjectsAndLeavesOutAnIdWithNoCatalogType() {
		Map<String, String> typeById = CatalogTypes.readTypesOf(Arrays.asList("function1", "skill1", "missing", null,
				" ", "model1", "insight1", "legacy1", "untyped1", "venv1", "function1"));

		assertEquals(Map.of("function1", "FUNCTION", "model1", "MODEL", "skill1", "SKILL", "insight1", "INSIGHTS",
				"legacy1", "INSIGHTS", "untyped1", "INSIGHTS"), typeById);
		assertTrue(CatalogTypes.readTypesOf(List.of()).isEmpty());
	}

	@Test
	void readTypesOf_readsSeveralIdsInTwoQueries() throws Exception {
		try (MockedStatic<QueryExecutionUtility> queries = mockStatic(QueryExecutionUtility.class,
				CALLS_REAL_METHODS)) {
			Map<String, String> typeById = CatalogTypes
					.readTypesOf(List.of("function1", "model1", "skill1", "insight1", "missing"));

			assertEquals(4, typeById.size());
			queries.verify(
					() -> QueryExecutionUtility.queryList(any(IRDBMSEngine.class), any(SelectQueryStruct.class), any()),
					times(2));
		}
	}

	@Test
	void readTypesOf_readsOnlyTheEnginesWhenEveryIdIsAnEngine() throws Exception {
		try (MockedStatic<QueryExecutionUtility> queries = mockStatic(QueryExecutionUtility.class,
				CALLS_REAL_METHODS)) {
			assertEquals(Map.of("function1", "FUNCTION", "model1", "MODEL"),
					CatalogTypes.readTypesOf(List.of("function1", "model1")));

			queries.verify(
					() -> QueryExecutionUtility.queryList(any(IRDBMSEngine.class), any(SelectQueryStruct.class), any()),
					times(1));
		}
	}

	@Test
	void readTypesOf_readsMoreIdsThanOneQueryFiltersOn() {
		List<String> ids = new ArrayList<>();
		ids.add("function1");
		for (int i = 0; i < 2 * CatalogDependencyReader.MAX_IDS_PER_QUERY + 100; i++) {
			ids.add("missing" + i);
		}
		ids.add("skill1");

		assertEquals(Map.of("function1", "FUNCTION", "skill1", "SKILL"), CatalogTypes.readTypesOf(ids));
	}

	@Test
	void readTypeOf_readsOneId() {
		assertEquals("FUNCTION", CatalogTypes.readTypeOf("function1"));
		assertEquals("SKILL", CatalogTypes.readTypeOf("skill1"));
		assertEquals("INSIGHTS", CatalogTypes.readTypeOf("untyped1"));
		assertNull(CatalogTypes.readTypeOf("missing"));
		assertNull(CatalogTypes.readTypeOf("venv1"));
		assertNull(CatalogTypes.readTypeOf(" "));
		assertNull(CatalogTypes.readTypeOf(null));
	}

	@Test
	void readingTypesNeverLoadsAnEngineOrAProject() {
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			assertEquals("FUNCTION", CatalogTypes.readTypeOf("function1"));
			assertEquals(Map.of("skill1", "SKILL"), CatalogTypes.readTypesOf(List.of("skill1", "missing")));

			utility.verify(() -> Utility.getEngine(anyString()), never());
			utility.verify(() -> Utility.getProject(anyString()), never());
		}
	}
}
