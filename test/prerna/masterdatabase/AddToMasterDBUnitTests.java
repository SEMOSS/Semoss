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
package prerna.masterdatabase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.owl.ReadOnlyOWLEngine;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.util.JdbcTestDatabase;
import prerna.util.LocalMasterConceptIdHash;

/**
 * The CONCEPT rows an engine sync writes for its concepts. Logical names are
 * stored lower case, so a sync must compare them lower case: otherwise every
 * sync adds another copy of each logical name that has an upper case letter.
 */
class AddToMasterDBUnitTests {

	private static final String CONCEPT_URI = "http://semoss.org/ontologies/Concept/MOVIE";
	private static final String INSERT_CONCEPT = "INSERT INTO CONCEPT (LOCALCONCEPTID, CONCEPTUALNAME, LOGICALNAME, DOMAINNAME, GLOBALID) VALUES (?,?,?,?,?)";

	private JdbcTestDatabase db;
	private MockedStatic<MasterDatabaseUtility> masterUtility;
	private final Map<String, String> idHash = new HashMap<>();
	private int logicalNameLookups;

	@BeforeEach
	void setUp() throws Exception {
		db = new JdbcTestDatabase();
		db.execute("CREATE TABLE CONCEPT (LOCALCONCEPTID VARCHAR, CONCEPTUALNAME VARCHAR, LOGICALNAME VARCHAR, "
				+ "DOMAINNAME VARCHAR, GLOBALID VARCHAR)");
		// the local master lookup reads the CONCEPT table, as the product query does
		masterUtility = mockStatic(MasterDatabaseUtility.class);
		masterUtility.when(() -> MasterDatabaseUtility.getAllLogicalNamesFromConceptualRDBMS(anyString()))
				.thenAnswer(invocation -> {
					logicalNameLookups++;
					return logicalNames(invocation.getArgument(0));
				});
	}

	@AfterEach
	void tearDown() throws Exception {
		masterUtility.close();
		db.close();
	}

	@Test
	void resyncOfMixedCaseLogicalNamesAddsNoRows() throws Exception {
		AddToMasterDB adder = adder();
		syncConcept(adder, "Movie", "Movie_Title", "Film");
		assertEquals(List.of("film", "movie", "movie_title"), logicalNames("Movie"));

		// the same engine synced again, as on every start
		syncConcept(adder(), "Movie", "Movie_Title", "Film");
		syncConcept(adder(), "Movie", "Movie_Title", "Film");
		assertEquals(3, db.count("CONCEPT"));
	}

	@Test
	void newLogicalNameOnExistingConceptIsAddedOnceLowerCase() throws Exception {
		syncConcept(adder(), "Movie", "Film");

		// a second engine with the same concept and a new logical name, used by two
		// of its tables, synced together
		AddToMasterDB adder = adder();
		syncConcept(adder, "Movie", "Motion_Picture", "FILM");
		syncConcept(adder, "Movie", "Motion_Picture");

		assertEquals(List.of("film", "motion_picture", "movie"), logicalNames("Movie"));
		assertEquals(1, distinctIds("Movie"));
	}

	@Test
	void newConceptStoresConceptualNameOnceWhenALogicalNameRepeatsIt() throws Exception {
		syncConcept(adder(), "Movie", "MOVIE", "movie", "Film");
		assertEquals(List.of("film", "movie"), logicalNames("Movie"));
	}

	@Test
	void conceptualNameIsReadFromLocalMasterOncePerSync() throws Exception {
		syncConcept(adder(), "Movie", "Film");
		logicalNameLookups = 0;

		AddToMasterDB adder = adder();
		syncConcept(adder, "Movie", "Film");
		syncConcept(adder, "Movie", "Film");
		syncConcept(adder, "Movie", "Film");
		assertEquals(1, logicalNameLookups);
	}

	/**
	 * A sync of one engine, sharing the concept id hash the local master keeps
	 * between syncs.
	 */
	private AddToMasterDB adder() throws Exception {
		LocalMasterConceptIdHash hash = mock(LocalMasterConceptIdHash.class);
		when(hash.containsKey(anyString())).thenAnswer(i -> idHash.containsKey(i.getArgument(0)));
		when(hash.get(anyString())).thenAnswer(i -> idHash.get(i.getArgument(0)));
		doAnswer(i -> idHash.put(i.getArgument(0), i.getArgument(1))).when(hash).put(anyString(), anyString());

		AddToMasterDB adder = new AddToMasterDB();
		Field field = AddToMasterDB.class.getDeclaredField("conceptIdHash");
		field.setAccessible(true);
		field.set(adder, hash);
		return adder;
	}

	/**
	 * Masters one concept with no properties, as registerEngineLocal does for each
	 * concept in an engine's OWL, and runs the CONCEPT inserts.
	 */
	private void syncConcept(AddToMasterDB adder, String conceptualName, String... logicals) throws Exception {
		ReadOnlyOWLEngine owlReader = mock(ReadOnlyOWLEngine.class);
		when(owlReader.getConceptPixelUriFromPhysicalUri(CONCEPT_URI))
				.thenReturn("http://semoss.org/ontologies/Concept/MOVIE");
		when(owlReader.getConceptualName(CONCEPT_URI)).thenReturn(conceptualName);
		when(owlReader.getLogicalNames(CONCEPT_URI)).thenReturn(new LinkedHashSet<>(List.of(logicals)));
		when(owlReader.getPropertyUris4PhysicalUri(CONCEPT_URI)).thenReturn(List.of());

		Method masterConcept = AddToMasterDB.class.getDeclaredMethod("masterConcept", PreparedStatement.class,
				PreparedStatement.class, PreparedStatement.class, String.class, String.class, ReadOnlyOWLEngine.class,
				IDatabaseEngine.DATABASE_TYPE.class);
		masterConcept.setAccessible(true);
		try (PreparedStatement conceptPs = db.connection.prepareStatement(INSERT_CONCEPT)) {
			try {
				masterConcept.invoke(adder, conceptPs, mock(PreparedStatement.class), mock(PreparedStatement.class),
						"engine", CONCEPT_URI, owlReader, IDatabaseEngine.DATABASE_TYPE.RDBMS);
			} catch (InvocationTargetException e) {
				throw (Exception) e.getCause();
			}
			conceptPs.executeBatch();
		}
	}

	private List<String> logicalNames(String conceptualName) throws Exception {
		List<String> names = new ArrayList<>();
		try (Statement statement = db.connection.createStatement();
				ResultSet rs = statement.executeQuery("SELECT LOGICALNAME FROM CONCEPT WHERE CONCEPTUALNAME = '"
						+ conceptualName + "' ORDER BY LOGICALNAME")) {
			while (rs.next()) {
				names.add(rs.getString(1));
			}
		}
		return names;
	}

	private int distinctIds(String conceptualName) throws Exception {
		Set<String> ids = new LinkedHashSet<>();
		try (Statement statement = db.connection.createStatement();
				ResultSet rs = statement.executeQuery(
						"SELECT LOCALCONCEPTID FROM CONCEPT WHERE CONCEPTUALNAME = '" + conceptualName + "'")) {
			while (rs.next()) {
				ids.add(rs.getString(1));
			}
		}
		return ids.size();
	}
}
