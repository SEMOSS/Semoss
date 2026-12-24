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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOWLEngine;
import prerna.engine.impl.owl.AbstractOwlCreator.OwlIndex;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class SecurityOwlCreatorUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	private SecurityOwlCreator creator;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		assertNotNull(this.securityDb);

		creator = new SecurityOwlCreator(securityDb.getQueryUtil());
	}

	@AfterEach
	void cleanup() throws SQLException {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		// clear test database inside of temp directory
		// quicker than deleting and recreating
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	///
	/// needsRemake
	///

	@Test
	void testNeedsRemake_notForTheOwlWrittenAtStartUp() {
		assertFalse(creator.needsRemake(securityDb));
	}

	@Test
	void testNeedsRemake_anOwlWithNoTables() {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		when(engine.getPhysicalConcepts()).thenReturn(List.of());

		assertTrue(creator.needsRemake(engine));
	}

	@Test
	void testNeedsRemake_anOwlMissingATable() {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		when(engine.getPhysicalConcepts()).thenReturn(List.of(AbstractOWLEngine.BASE_NODE_URI + "/ENGINE"));

		assertTrue(creator.needsRemake(engine));
	}

	@Test
	void testNeedsRemake_anOwlThatStillDescribesTheAccessKeyIdColumn() {
		IDatabaseEngine engine = mock(IDatabaseEngine.class, AdditionalAnswers.delegatesTo(securityDb));
		String accessKeysUri = AbstractOWLEngine.BASE_NODE_URI + "/SMSS_USER_ACCESS_KEYS";
		List<String> properties = new ArrayList<>(securityDb.getPropertyUris4PhysicalUri(accessKeysUri));
		properties.add(AbstractOWLEngine.BASE_PROPERTY_URI + "/ID/SMSS_USER_ACCESS_KEYS");
		doReturn(properties).when(engine).getPropertyUris4PhysicalUri(accessKeysUri);

		assertFalse(creator.needsRemake(securityDb));
		assertTrue(creator.needsRemake(engine));
	}

	@Test
	void testNeedsRemake_anOwlThatJoinsAPreferenceToItsLoginOnTheIdAlone() {
		IDatabaseEngine engine = mock(IDatabaseEngine.class, AdditionalAnswers.delegatesTo(securityDb));
		List<String[]> relations = securityDb.getPhysicalRelationships().stream().filter(
				relation -> !"SMSS_USER.TYPE.USERENGINEPREFERENCE.TYPE".equals(Utility.getInstanceName(relation[2])))
				.toList();
		doReturn(relations).when(engine).getPhysicalRelationships();

		assertTrue(creator.needsRemake(engine));
	}

	///
	/// joins to a login
	///

	@Test
	void testLoginJoins_eachTableThatRecordsALoginJoinsItOnTheIdAndTheType() {
		Set<String> relations = securityDb.getPhysicalRelationships().stream()
				.map(relation -> Utility.getInstanceName(relation[2])).collect(Collectors.toSet());

		for (String table : List.of("ENGINEPERMISSION", "PROJECTPERMISSION", "USERINSIGHTPERMISSION",
				"USERENGINEPREFERENCE", "USERPROJECTPREFERENCE", "USERINSIGHTPREFERENCE", "USERMETA",
				"CUSTOMGROUPASSIGNMENT", "GROUPMANAGERS")) {
			assertTrue(relations.contains("SMSS_USER.ID." + table + ".USERID"), table);
			assertTrue(relations.contains("SMSS_USER.TYPE." + table + ".TYPE"), table);
		}
		assertTrue(relations.contains("SMSS_USER.ID.MS_GRAPH_SUBSCRIPTION.USER_ID"));
		assertTrue(relations.contains("SMSS_USER.TYPE.MS_GRAPH_SUBSCRIPTION.USER_PROVIDER"));
	}

	@Test
	void testLoginJoins_aJoinByTableNamesMatchesTheLoginType() throws Exception {
		securityDb.insertData("INSERT INTO SMSS_USER (ID, TYPE, NAME) VALUES ('jdoe', 'NATIVE', 'Native Jane'), "
				+ "('jdoe', 'MICROSOFT', 'Microsoft Jane')");
		securityDb.insertData(
				"INSERT INTO USERENGINEPREFERENCE (USERID, TYPE, ENGINEID) VALUES ('jdoe', 'NATIVE', 'engine1')");

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__NAME"));
		qs.addRelation("SMSS_USER", "USERENGINEPREFERENCE", "inner.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("USERENGINEPREFERENCE__ENGINEID", "==", "engine1"));

		assertEquals(List.of("Native Jane"), QueryExecutionUtility.flushToListString(securityDb, qs));
	}

	///
	/// indexes
	///

	@Test
	void testIndexes_eachIsOnADeclaredTableAndItsColumns() {
		Map<String, Set<String>> columnsByTable = new HashMap<>();
		for (Pair<String, List<Pair<String, String>>> table : creator.getDBSchema()) {
			columnsByTable.put(table.getValue0(),
					table.getValue1().stream().map(Pair::getValue0).collect(Collectors.toSet()));
		}

		for (OwlIndex index : creator.getIndexes()) {
			Set<String> columns = columnsByTable.get(index.tableName());
			assertNotNull(columns, index.indexName());
			assertTrue(columns.containsAll(index.columns()), index.indexName());
		}
	}

	@Test
	void testIndexes_namesAreUnique() {
		List<String> names = creator.getIndexes().stream().map(OwlIndex::indexName).toList();

		assertEquals(names.size(), Set.copyOf(names).size());
	}

	/**
	 * A permission check looks up a person's custom teams by their login, and a
	 * team's grants by the engine or project. The team's own pages, and the lists
	 * of what a person reaches through their teams, look up its members and its
	 * grants by the team.
	 */
	@Test
	void testIndexes_theTeamTablesAreIndexedOnThePersonTheTeamAndTheResource() {
		Map<String, Set<List<String>>> columnsByIndexedTable = creator.getIndexes().stream()
				.filter(index -> index.tableName().equals("CUSTOMGROUPASSIGNMENT")
						|| index.tableName().startsWith("GROUP") && index.tableName().endsWith("PERMISSION"))
				.collect(Collectors.groupingBy(OwlIndex::tableName,
						Collectors.mapping(OwlIndex::columns, Collectors.toSet())));

		List<String> team = List.of("ID", "TYPE");
		assertEquals(Map.of("CUSTOMGROUPASSIGNMENT", Set.of(List.of("USERID", "TYPE"), List.of("GROUPID")),
				"GROUPENGINEPERMISSION", Set.of(List.of("ENGINEID"), team), "GROUPPROJECTPERMISSION",
				Set.of(List.of("PROJECTID"), team), "GROUPINSIGHTPERMISSION", Set.of(List.of("PROJECTID"), team)),
				columnsByIndexedTable);
	}

	@Test
	void testIndexes_theInsightFrameIndexesAreOnInsightFrames() {
		List<String> indexTables = creator.getIndexes().stream()
				.filter(index -> index.indexName().startsWith("INSIGHTFRAMES_")).map(OwlIndex::tableName).toList();

		assertEquals(List.of("INSIGHTFRAMES", "INSIGHTFRAMES"), indexTables);
	}

	@Test
	void testIndexes_theGranteeAndCredentialIndexesAreTheUniqueOnes() {
		List<String> unique = creator.getIndexes().stream().filter(OwlIndex::unique).map(OwlIndex::indexName).toList();

		assertEquals(List.of("ENGINE2ENGINEPERMISSION_GRANTEE_UNIQUE", "IX_MSGC_USER_UNIQUE"), unique);
	}

	///
	/// remakeOwl
	///
	@Test
	void testRemakeOwl_successful() throws Exception {
		if (Files.exists(securityOwlFile)) {
			Files.delete(securityOwlFile);
		}

		creator.remakeOwl(securityDb);

//        assertTrue(Files.exists(securityOwlFile));
//        try (Stream<String> lines = Files.lines(securityOwlFile)) {
//            // this number will change with changes to security db schema
//            assertEquals(4404, lines.count());
//        }
	}

}
