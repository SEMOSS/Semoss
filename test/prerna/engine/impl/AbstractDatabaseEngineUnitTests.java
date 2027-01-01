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
package prerna.engine.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.SemossUnitTest;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.owl.OWLEngineFactory;
import prerna.engine.impl.owl.ReadOnlyOWLEngine;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.query.interpreters.SparqlInterpreter;
import prerna.rdf.engine.wrappers.RawRDBMSSelectWrapper;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.CSVToOwlMaker;
import prerna.util.Constants;
import prerna.util.DIHelperTestUtils;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Tests what {@link AbstractDatabaseEngine} does for every database: it opens
 * from an smss file, looks up properties, keeps the engine of the OWL file,
 * answers metadata questions from that OWL, and deletes its files.
 * <p>
 * Many tests replace the classes that the engine creates with mocks. A mocked
 * {@link OWLEngineFactory} that hands out a mocked {@link ReadOnlyOWLEngine}
 * stands in for the metadata of a database, so those tests read no OWL file.
 */
public class AbstractDatabaseEngineUnitTests extends SemossUnitTest {

	private AbstractDatabaseEngine engine;

	/**
	 * Creates the engine under test. Its data methods do nothing, because the tests
	 * only use what the abstract class itself does.
	 *
	 * @throws IOException declared by the method, although creating the engine
	 *                     throws nothing
	 */
	@BeforeEach
	public void setup() throws IOException {
		engine = new AbstractDatabaseEngine() {

			@Override
			public boolean holdsFileLocks() {
				return false;
			}

			@Override
			public Object execQuery(String query) throws Exception {
				return null;
			}

			@Override
			public void insertData(String query) throws Exception {

			}

			@Override
			public void removeData(String query) throws Exception {

			}

			@Override
			public void commit() {

			}

			@Override
			public DATABASE_TYPE getDatabaseType() {
				return DATABASE_TYPE.RDBMS;
			}

			@Override
			public Vector<Object> getEntityOfType(String type) {
				return null;
			}
		};

	}

	/// setDatabaseZoneId
	/**
	 * The engine has no time zone when the smss value is missing, empty or not the
	 * name of a zone.
	 *
	 * @param src the time zone in the smss, or null to leave it out
	 */
	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { "NEVERLAND" })
	void testSetDbZoneIdNullOrEmpty(String src) {
		CaseInsensitiveProperties p = new CaseInsensitiveProperties();
		if (src != null) {
			p.put(Constants.DATABASE_ZONEID, src);
		}
		engine.setSmssProp(p);
		engine.setDatabaseZoneId();
		assertNull(engine.getDatabaseZoneId());
	}

	/**
	 * A valid time zone in the smss becomes the time zone of the engine.
	 *
	 * @param src the time zone in the smss
	 */
	@ParameterizedTest
	@ValueSource(strings = { "UTC", "America/Chicago" })
	void testDbZoneID(String src) {
		CaseInsensitiveProperties p = new CaseInsensitiveProperties();
		p.put(Constants.DATABASE_ZONEID, src);
		engine.setSmssProp(p);
		engine.setDatabaseZoneId();
		assertEquals(ZoneId.of(src), engine.getDatabaseZoneId());
	}

	/// Generate OWL Flat file
	/**
	 * Making the OWL of a flat file calls {@link CSVToOwlMaker} once, with the data
	 * file, the OWL file and the type of the database.
	 */
	@Test
	void testGenerateOwlFromFlatFile() throws Exception {
		WriteOWLEngine writeOWLEngine = mock(WriteOWLEngine.class);
		// the static Utility mock proves that no Utility method is called, and the
		// mocked constructions replace the objects that the engine creates itself
		try (MockedStatic<Utility> mockUtility = Mockito.mockStatic(Utility.class);
				MockedConstruction<CSVToOwlMaker> maker = Mockito.mockConstruction(CSVToOwlMaker.class,
						(mock, context) -> {
						});
				MockedConstruction<OWLEngineFactory> factory = Mockito.mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getWriteOWL()).thenReturn(writeOWLEngine);
						})) {

			RDFFileRDF4JEngine sesame = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(sesame);
			when(sesame.getEngineId()).thenReturn("engineId");

			engine.setEngineId("engineId");
			engine.setEngineName("engineName");

			engine.generateOwlFromFlatFile("data.txt", "owl.file", "owlFileName");

			assertEquals(1, maker.constructed().size());
			CSVToOwlMaker maker1 = maker.constructed().get(0);
			verify(maker1, times(1)).makeFlatOwl(writeOWLEngine, "data.txt", "owl.file",
					IDatabaseEngine.DATABASE_TYPE.RDBMS, true);
			mockUtility.verifyNoInteractions();
		}
	}

	/**
	 * A data file with the name REMAKE is handled like any other data file and
	 * reaches {@link CSVToOwlMaker} as it is.
	 */
	@Test
	void testGenerateOwlFromFlatFileRemake() throws Exception {
		WriteOWLEngine writeOWLEngine = mock(WriteOWLEngine.class);
		try (MockedStatic<Utility> mockUtility = Mockito.mockStatic(Utility.class);
				MockedConstruction<CSVToOwlMaker> maker = Mockito.mockConstruction(CSVToOwlMaker.class,
						(mock, context) -> {
						});
				MockedConstruction<OWLEngineFactory> factory = Mockito.mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getWriteOWL()).thenReturn(writeOWLEngine);
						})) {

			RDFFileRDF4JEngine sesame = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(sesame);
			when(sesame.getEngineId()).thenReturn("engineId");

			engine.setEngineId("engineId");
			engine.setEngineName("engineName");

			engine.generateOwlFromFlatFile("REMAKE", "owl.file", "owlFileName");

			assertEquals(1, maker.constructed().size());
			CSVToOwlMaker maker1 = maker.constructed().get(0);
			verify(maker1, times(1)).makeFlatOwl(writeOWLEngine, "REMAKE", "owl.file",
					IDatabaseEngine.DATABASE_TYPE.RDBMS, true);
			mockUtility.verifyNoInteractions();
		}
	}

	/// Close
	/**
	 * Closing the engine closes the engine of its OWL file.
	 */
	@Test
	void closeDBsNotNull() throws IOException {
		try (MockedConstruction<OWLEngineFactory> factoryMock = mockConstruction(OWLEngineFactory.class)) {
			RDFFileRDF4JEngine rdf = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(rdf);

			engine.close();

			verify(rdf, times(1)).close();
		}
	}

	/**
	 * Closing an engine that has no OWL engine works without an error.
	 */
	@Test
	void closeDBsNull() throws IOException {
		engine.close();
		// nothing really to test other than that it works when things are null :)
		assertNull(engine.getBaseDataEngine());
	}

	/// getProperty
	/**
	 * A property is null when the engine has no properties loaded at all.
	 */
	@Test
	void generalAllNull() {
		engine.generalEngineProp = null;
		engine.ontoProp = null;
		engine.smssProp = null;
		assertNull(engine.getProperty("key"));
	}

	/**
	 * A property is null when the general, OWL and smss properties all lack its
	 * key.
	 */
	@Test
	void allMissingKey() {
		Properties general = new Properties();
		general.put("key", "general");
		Properties onto = new Properties();
		onto.put("key", "onto");
		CaseInsensitiveProperties smss = new CaseInsensitiveProperties();
		smss.put("key", "smss");
		engine.generalEngineProp = general;
		engine.ontoProp = onto;
		engine.smssProp = smss;
		assertNull(engine.getProperty("keyMissing"));
	}

	/**
	 * The general engine properties win over the OWL and the smss properties when
	 * all of them have the key.
	 */
	@Test
	void generalEnginePropContainsKeyAndTakesPriority() {
		Properties general = new Properties();
		general.put("key", "general");
		Properties onto = new Properties();
		onto.put("key", "onto");
		CaseInsensitiveProperties smss = new CaseInsensitiveProperties();
		smss.put("key", "smss");
		engine.generalEngineProp = general;
		engine.ontoProp = onto;
		engine.smssProp = smss;
		assertEquals("general", engine.getProperty("key"));
	}

	/**
	 * The OWL properties win over the smss properties when there are no general
	 * properties.
	 */
	@Test
	void ontoPropertyWhenGeneralUnavailable() {
		Properties onto = new Properties();
		onto.put("key", "onto");
		CaseInsensitiveProperties smss = new CaseInsensitiveProperties();
		smss.put("key", "smss");
		engine.generalEngineProp = null;
		engine.ontoProp = onto;
		engine.smssProp = smss;
		assertEquals("onto", engine.getProperty("key"));
	}

	/**
	 * A property comes from the smss when there are no general and no OWL
	 * properties.
	 */
	@Test
	void smssPropertyWhenGeneralUnavailable() {
		CaseInsensitiveProperties smss = new CaseInsensitiveProperties();
		smss.put("key", "smss");
		engine.generalEngineProp = null;
		engine.ontoProp = null;
		engine.smssProp = smss;
		assertEquals("smss", engine.getProperty("key"));
	}
	/// Simple methods

	/**
	 * The abstract class reports no connection, so each database has to report its
	 * own.
	 */
	@Test
	void testIsConnected() {
		assertFalse(engine.isConnected());
	}

	/**
	 * A database always keeps the input and output of its calls, even when the smss
	 * turns that off.
	 */
	@Test
	void testKeepInputOutputIgnoresTheSmssValue() {
		// the value AbstractEngine.open reads from KEEP_INPUT_OUTPUT=false
		engine.keepInputOutput = false;
		assertTrue(engine.keepInputOutput());
	}

	/**
	 * The engine returns the id that was set on it.
	 */
	@Test
	void testSetEngineId() {
		engine.setEngineId("Test");
		assertEquals("Test", engine.getEngineId());
	}

	/**
	 * The action that adds a statement is done by the method addStatement.
	 */
	@Test
	void testGetMethodNameAddStatement() {
		assertEquals("addStatement", engine.getMethodName(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT));
	}

	/**
	 * The action that removes a statement is done by the method removeStatement.
	 */
	@Test
	void testGetMethodNameRmStatement() {
		assertEquals("removeStatement", engine.getMethodName(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT));
	}

	/**
	 * A property that is added is stored with the smss properties.
	 */
	@Test
	void addProperty() {
		engine.smssProp = new CaseInsensitiveProperties();
		engine.addProperty("foo", "bar");
		assertTrue(engine.smssProp.containsKey("foo"));
		assertEquals("bar", engine.smssProp.get("foo"));
	}

	/**
	 * The engine returns the base filter values that were set on it.
	 */
	@Test
	void setBaseHash() {
		engine.setEngineId("testid");
		Hashtable h = new Hashtable();
		h.put("foo", "bar");
		engine.setBaseHash(h);
		Hashtable h2 = engine.getBaseHash();
		assertEquals(1, h2.size());
		assertEquals("bar", h2.get("foo"));
	}

	/// /////////////////////////////////////////////////////
	/// TEST open
	/// /////////////////////////////////////////////////////

	/**
	 * Covers opening the engine from an smss file that each test writes.
	 */
	@Nested
	class open {

		private Path tempPath;
		private Path testProps;
		private String testPropsPath;
		private File tempFile;
		private ISecrets secrets;

		private String owlFilePath;

		private MockedStatic<Utility> mockUtility = null;
		private MockedStatic<SecretsFactory> mockSecretsFactory = null;
		private MockedStatic<SmssUtilities> mockSmssUtilities = null;
		private MockedStatic<UploadUtilities> mockUploadUtilities = null;

		private List<MockedStatic> mockedStatics;

		/**
		 * Creates the paths and the static mocks that an open needs. The RDF_Map
		 * settings come from an empty file, the base folder is the temp folder, and the
		 * methods that read files keep their real code.
		 *
		 * @throws IOException if the settings file cannot be written
		 */
		@BeforeEach
		void setupForOpen() throws IOException {
			tempPath = tempDir;
			testProps = tempPath.resolve("test.props");
			testPropsPath = testProps.toAbsolutePath().toString();

			// an empty RDF_Map file, so no setting of the machine reaches the tests
			Path rdf = tempPath.resolve("RDF_map.prop");
			Properties prop = new Properties();
			try (OutputStream os = Files.newOutputStream(rdf)) {
				prop.store(os, null);
			}
			InternalUtility.loadCoreProp(rdf.toAbsolutePath().toString());

			// the path of the OWL file that a database without one gets when it opens
			File generatedOwlPath = tempPath.resolve("generated.owl").toFile();
			owlFilePath = generatedOwlPath.getAbsolutePath();

			secrets = mock(ISecrets.class);

			mockedStatics = new ArrayList<>();

			mockUtility = Mockito.mockStatic(Utility.class);
			// the methods below keep their real code, and every other Utility method does
			// nothing and returns null, zero or false
			mockUtility.when(() -> Utility.loadProperties(any(String.class))).thenCallRealMethod();
			mockUtility.when(() -> Utility.normalizePath(any())).thenCallRealMethod();
			mockUtility.when(Utility::getBaseFolder).thenReturn(tempDir.toAbsolutePath().toString());
			mockUtility.when(() -> Utility.getDIHelperProperty(any())).thenCallRealMethod();
			mockedStatics.add(mockUtility);

			mockSecretsFactory = Mockito.mockStatic(SecretsFactory.class);
			mockedStatics.add(mockSecretsFactory);

			mockSmssUtilities = Mockito.mockStatic(SmssUtilities.class);
			mockSmssUtilities.when(() -> SmssUtilities.getUniqueName(anyString(), anyString())).thenCallRealMethod();
			mockedStatics.add(mockSmssUtilities);

			mockUploadUtilities = Mockito.mockStatic(UploadUtilities.class);
			mockUploadUtilities.when(() -> UploadUtilities.generateOwlFile(IEngine.CATALOG_TYPE.DATABASE, "testEngine",
					"testEngineAlias")).thenReturn(generatedOwlPath);

			mockedStatics.add(mockUploadUtilities);
		}

		/**
		 * Ends the static mocks, which stay active on the thread until they are closed.
		 */
		@AfterEach
		public void teardown() {
			for (MockedStatic mockedStatic : mockedStatics) {
				if (mockedStatic != null) {
					mockedStatic.close();
				}
			}
		}

		/**
		 * A basic engine takes its id and name from the smss file, and an empty time
		 * zone gives no zone.
		 */
		@Test
		void testOpenSmssPropBasic() throws Exception {
			Properties p = new Properties();
			p.put(Constants.ENGINE, "testEngine");
			p.put(Constants.ENGINE_ALIAS, "testEngineAlias");
			p.put(Constants.DATABASE_ZONEID, "");
			try (OutputStream os = Files.newOutputStream(testProps)) {
				p.store(os, null);
			}

			engine.setBasic(true);

			engine.open(testPropsPath);

			assertEquals("testEngine", engine.getEngineId());
			assertEquals("testEngineAlias", engine.getEngineName());
			assertNull(engine.getDatabaseZoneId());
		}

		/**
		 * An smss file that turns off KEEP_INPUT_OUTPUT does not stop the engine from
		 * keeping the input and output of its calls.
		 */
		@Test
		void testOpenSmssPropKeepInputOutputFalse() throws Exception {
			Properties p = new Properties();
			p.put(Constants.ENGINE, "testEngine");
			p.put(Constants.ENGINE_ALIAS, "testEngineAlias");
			p.put(Constants.DATABASE_ZONEID, "");
			p.put(Constants.KEEP_INPUT_OUTPUT, "false");
			try (OutputStream os = Files.newOutputStream(testProps)) {
				p.store(os, null);
			}

			engine.setBasic(true);

			engine.open(testPropsPath);

			// a database does not follow KEEP_INPUT_OUTPUT, so the SQL of its calls is
			// always in the audit logs
			assertTrue(engine.keepInputOutput());
		}

		/**
		 * A basic engine takes its time zone from the smss file.
		 */
		@Test
		void testOpenSmssPropBasicZoneIdCorrect() throws Exception {
			Properties p = new Properties();
			p.put(Constants.ENGINE, "testEngine");
			p.put(Constants.ENGINE_ALIAS, "testEngineAlias");
			p.put(Constants.DATABASE_ZONEID, "UTC");
			try (OutputStream os = Files.newOutputStream(testProps)) {
				p.store(os, null);
			}

			engine.setBasic(true);

			engine.open(testPropsPath);

			assertEquals("testEngine", engine.getEngineId());
			assertEquals("testEngineAlias", engine.getEngineName());
			assertEquals(ZoneId.of("UTC"), engine.getDatabaseZoneId());
		}

		/// ////////
		/// Opens secrets
		/// ///////

		/**
		 * Without a secret store, an engine that is not basic opens with the values of
		 * its smss file, a new OWL file and a factory for its OWL engines.
		 */
		@Test
		void testOpenSmssPropSecretsNull() throws Exception {
			// the engine reads the base filter values of each new OWL engine, and this is
			// what the mock answers
			Map<String, String> baseHash = Map.of("foo", "bar");
			List<Object> args = new ArrayList<>();
			try (MockedConstruction<RDFFileRDF4JEngine> rdfFileRDF4JEngine = Mockito
					.mockConstruction(RDFFileRDF4JEngine.class, (mock, context) -> {
						when(mock.createBaseFilterHash()).thenReturn(baseHash);
					});
					MockedConstruction<OWLEngineFactory> owlEngineFactory = Mockito
							.mockConstruction(OWLEngineFactory.class, (mock, context) -> {
								// keeps the arguments of the constructor, which are the OWL engine and the
								// type, id and name of the database
								args.add(context.arguments().get(0));
								args.add(context.arguments().get(1));
								args.add(context.arguments().get(2));
								args.add(context.arguments().get(3));
							})) {

				Properties p = new Properties();
				p.put(Constants.ENGINE, "testEngine");
				p.put(Constants.ENGINE_ALIAS, "testEngineAlias");
				p.put(Constants.DATABASE_ZONEID, "UTC");
				try (OutputStream os = Files.newOutputStream(testProps)) {
					p.store(os, null);
				}

				mockSecretsFactory.when(SecretsFactory::getSecretConnector).thenReturn(null);

				mockSmssUtilities.when(() -> SmssUtilities.getEngineProperties(any(CaseInsensitiveProperties.class)))
						.thenReturn(null);

				engine.open(testPropsPath);

				assertEquals("testEngine", engine.getEngineId());
				assertEquals("testEngineAlias", engine.getEngineName());
				assertEquals(ZoneId.of("UTC"), engine.getDatabaseZoneId());

				assertEquals(owlFilePath, engine.getOwlFilePath());

				// the three values of the file and the path of the OWL file, which the open
				// adds
				assertEquals(4, engine.getSmssProp().size());

				assertNotNull(engine.getOWLEngineFactory());
				assertNotNull(args.get(0));
				assertEquals(IDatabaseEngine.DATABASE_TYPE.RDBMS, args.get(1));
				assertEquals("testEngine", args.get(2));
				assertEquals("testEngineAlias", args.get(3));

				assertNull(engine.generalEngineProp);
			}
		}
	}

	/// CreateBaseRelationEngine
	/**
	 * Covers how the engine creates the engine that reads its OWL file.
	 */
	@Nested
	class CreateBaseRelationEngine {

		/**
		 * Creating the OWL engine closes the current one, stores the path of the OWL
		 * file in the smss properties, and opens and commits the new one.
		 */
		@Test
		void create() throws Exception {
			Path base = tempDir.resolve("Semoss");
			Files.createDirectories(base);
			Properties rdf = new Properties();
			rdf.put(Constants.BASE_FOLDER, tempDir.toAbsolutePath().toString());
			InternalUtility.setCoreProp(rdf);

			Map<String, String> baseHash = Map.of("foo", "bar");
			try (MockedConstruction<OWLEngineFactory> mockedOwlEngineFactory = mockConstruction(OWLEngineFactory.class);
					MockedStatic<EngineUtility> mockEngineUtility = mockStatic(EngineUtility.class);
					MockedConstruction<RDFFileRDF4JEngine> mockConstructionSesame = mockConstruction(
							RDFFileRDF4JEngine.class, (mock, context) -> {
								when(mock.createBaseFilterHash()).thenReturn(baseHash);
							})) {
				RDFFileRDF4JEngine rdfFileRDF4JEngine = mock(RDFFileRDF4JEngine.class);
				engine.setBaseDataEngine(rdfFileRDF4JEngine);

				engine.setEngineId("testId");
				engine.setEngineName("testEngine");

				CaseInsensitiveProperties p = new CaseInsensitiveProperties();
				engine.smssProp = p;

				// the OWL file goes to the assets folder of the engine, and a fixed text stands
				// in for that folder
				mockEngineUtility.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.DATABASE,
						"testId", "testEngine")).thenReturn("testFileLocation");

				engine.createBaseRelationEngine();

				verify(rdfFileRDF4JEngine, times(1)).close();
				RDFFileRDF4JEngine created = mockConstructionSesame.constructed().get(0);

				assertTrue(engine.smssProp.getProperty(Constants.OWL).startsWith("testFileLocation"));
				assertTrue(engine.smssProp.getProperty(Constants.OWL).endsWith("testEngine_OWL.OWL"));
				verify(created, times(1)).setBasic(true);
				verify(created, times(1)).open(any(Properties.class));
				verify(created, times(1)).commit();
			}
		}
	}

	/**
	 * The from neighbors of a node are null when the engine has no OWL.
	 */
	@Test
	void getFromNeighborsNull() {
		assertNull(engine.getFromNeighbors("test", 1));
		assertNull(engine.getOWLEngineFactory());
	}

	/**
	 * The to neighbors of a node are null when the engine has no OWL.
	 */
	@Test
	void getToNeighborsNull() {
		assertNull(engine.getToNeighbors("test", 1));
		assertNull(engine.getOWLEngineFactory());
	}

	/**
	 * The neighbors of a node are null when the engine has no OWL.
	 */
	@Test
	void getNeighborsNull() {
		assertNull(engine.getNeighbors("test", 1));
		assertNull(engine.getOWLEngineFactory());
	}

	/**
	 * Setting the path of the OWL file closes the current OWL engine and opens a
	 * new one on that path.
	 */
	@Test
	void testSetOwlFilePath() throws IOException {
		Path base = tempDir.resolve("Semoss");
		Path p = base.resolve("test.owl");
		String owlpath = p.toAbsolutePath().toString();

		// this first call runs with the real classes, on a path where no file exists
		// yet
		engine.setOwlFilePath(owlpath);
		Files.createDirectories(base);
		Properties rdf = new Properties();
		rdf.put(Constants.BASE_FOLDER, tempDir.toAbsolutePath().toString());
		InternalUtility.setCoreProp(rdf);

		Map<String, String> baseHash = Map.of("foo", "bar");
		try (MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class);
				MockedStatic<EngineUtility> mockEngineUtility = mockStatic(EngineUtility.class);
				MockedConstruction<RDFFileRDF4JEngine> mockConstructionSesame = mockConstruction(
						RDFFileRDF4JEngine.class, (mock, context) -> {
							when(mock.createBaseFilterHash()).thenReturn(baseHash);
						})) {
			RDFFileRDF4JEngine rdfFileRDF4JEngine = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(rdfFileRDF4JEngine);

			engine.setEngineId("testId");
			engine.setEngineName("testEngine");

			mockEngineUtility.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.DATABASE,
					"testId", "testEngine")).thenReturn("testFileLocation");

			engine.setOwlFilePath(owlpath);

			// verify createBaseRelationEngine is called
			verify(rdfFileRDF4JEngine, times(1)).close();
			RDFFileRDF4JEngine created = mockConstructionSesame.constructed().get(0);

			verify(created, times(1)).setBasic(true);
			verify(created, times(1)).setFilePath(owlpath);
			verify(created, times(1)).commit();
		}

		assertEquals(owlpath, engine.getOwlFilePath());
		assertNotNull(engine.getOWLEngineFactory());
	}

	/**
	 * The engine returns the path of the smss file that was set on it.
	 */
	@Test
	void testSmssFilePath() {
		engine.setSmssFilePath("test");
		assertEquals("test", engine.getSmssFilePath());
	}

	/**
	 * The OWL text is null when the engine has no OWL.
	 */
	@Test
	void testGetOWLDefinitionNull() {
		assertNull(engine.getOWLDefinition());
		assertNull(engine.getOWLEngineFactory());
	}

	/**
	 * The OWL text is the one that the read OWL engine returns.
	 */
	@Test
	void testGetOWLDefinition() {
		ReadOnlyOWLEngine owl = mock(ReadOnlyOWLEngine.class);
		when(owl.getOWLDefinition()).thenReturn("OWL DEF");
		try (MockedStatic<Utility> ignored = Mockito.mockStatic(Utility.class);
				// these mocks keep the engine from creating real OWL objects
				MockedConstruction<CSVToOwlMaker> ignored2 = Mockito.mockConstruction(CSVToOwlMaker.class);
				MockedConstruction<OWLEngineFactory> ignored1 = Mockito.mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(owl);
						})) {

			RDFFileRDF4JEngine sesame = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(sesame);
			when(sesame.getEngineId()).thenReturn("engineId");

			engine.setEngineId("engineId");
			engine.setEngineName("engineName");

			String def = engine.getOWLDefinition();
			assertEquals("OWL DEF", def);
		}
	}

	/**
	 * The abstract class builds its queries as SPARQL.
	 */
	@Test
	void testGetQueryInterpreter() {
		SparqlInterpreter sparqlInterpreter = (SparqlInterpreter) engine.getQueryInterpreter();
		assertNotNull(sparqlInterpreter);
	}

	/**
	 * Committing the OWL commits the engine that holds the OWL file.
	 */
	@Test
	void testCommitOwl() {
		try (MockedStatic<Utility> ignored = Mockito.mockStatic(Utility.class);
				MockedConstruction<CSVToOwlMaker> ignored2 = Mockito.mockConstruction(CSVToOwlMaker.class);
				MockedConstruction<OWLEngineFactory> ignored1 = Mockito.mockConstruction(OWLEngineFactory.class)) {

			RDFFileRDF4JEngine sesame = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(sesame);
			when(sesame.getEngineId()).thenReturn("engineId");

			engine.setEngineId("engineId");
			engine.setEngineName("engineName");

			engine.commitOWL();

			verify(sesame, times(1)).commit();
		}
	}

	/**
	 * The concepts are null when the engine has no OWL.
	 */
	@Test
	void testGetConceptsNull() {
		assertNull(engine.getConcepts());
		assertNull(engine.getOWLEngineFactory());
	}

	/**
	 * The concepts are the ones that the read OWL engine returns, in the same
	 * order.
	 */
	@Test
	void getConcepts() {
		ReadOnlyOWLEngine owl = mock(ReadOnlyOWLEngine.class);
		Vector<String> vec = new Vector<>();
		vec.add("testone");
		vec.add("testtwo");
		when(owl.getConcepts()).thenReturn(vec);
		try (MockedStatic<Utility> ignored = Mockito.mockStatic(Utility.class);
				// these mocks keep the engine from creating real OWL objects
				MockedConstruction<CSVToOwlMaker> ignored2 = Mockito.mockConstruction(CSVToOwlMaker.class);
				MockedConstruction<OWLEngineFactory> ignored1 = Mockito.mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(owl);
						})) {

			RDFFileRDF4JEngine sesame = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(sesame);
			when(sesame.getEngineId()).thenReturn("engineId");

			engine.setEngineId("engineId");
			engine.setEngineName("engineName");

			Vector<String> concepts = engine.getConcepts();
			assertEquals(2, concepts.size());
			assertEquals("testone", concepts.get(0));
			assertEquals("testtwo", concepts.get(1));
		}
	}

	/**
	 * Lists each action type with the name of the method that does it.
	 *
	 * @return the pairs of an action type and a method name
	 */
	static Stream<Arguments> methodNamesProvider() {
		return Stream.of(Arguments.of(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, "addStatement"),
				Arguments.of(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT, "removeStatement"),
				Arguments.of(IDatabaseEngine.ACTION_TYPE.BULK_INSERT, "bulkInsertPreparedStatement"),
				Arguments.of(IDatabaseEngine.ACTION_TYPE.VERTEX_UPSERT, "upsertVertex"),
				Arguments.of(IDatabaseEngine.ACTION_TYPE.EDGE_UPSERT, "upsertEdge"));
	}

	/**
	 * Each action type is done by the method with the expected name.
	 *
	 * @param actionType the action type
	 * @param expected   the name of the method
	 */
	@ParameterizedTest
	@MethodSource("methodNamesProvider")
	void getMethodName(IDatabaseEngine.ACTION_TYPE actionType, String expected) {
		assertEquals(expected, engine.getMethodName(actionType));
	}

	/**
	 * There are five action types, so a new one fails this test as a reminder to
	 * give it a method name.
	 */
	@Test
	void makeSureGetMethodNameHasOptionForEachActionType() {
		assertEquals(5, IDatabaseEngine.ACTION_TYPE.values().length, "IF THIS TEST FAILS, PLEASE ADD"
				+ "AN OPTION TO THE SWITCH STATEMENT. IF IT DOESN'T NEED AN OPTION IN THE METHOD AbstractDatabaseEngine.getMethodName()"
				+ "SET 5 TO THE CORRECT VALUE.");
	}

	/**
	 * An action whose method the engine does not have returns null and throws
	 * nothing.
	 *
	 * @param actionType the action type
	 */
	@ParameterizedTest
	@EnumSource(IDatabaseEngine.ACTION_TYPE.class)
	void testDoAction(IDatabaseEngine.ACTION_TYPE actionType) {
		// AbstractDatabaseEngine has none of these methods. All should return null.
		Object[] args = new Object[] {};
		assertNull(engine.doAction(actionType, args));
	}

	/**
	 * Covers removing an engine with its files and its registration.
	 */
	@Nested
	class Delete {

		/**
		 * Deleting an engine closes its OWL engine, removes the OWL file, the smss file
		 * and the engine folder, and takes the engine out of the registry.
		 */
		@Test
		void testDelete() throws Exception {
			FileUtils.cleanDirectory(tempDir.toFile());
			String engineId = "testId";
			String engineName = "testEngine";
			engine.setEngineId(engineId);
			engine.setEngineName(engineName);

			String engineNameAndId = SmssUtilities.getUniqueName(engineName, engineId);

			Path base = tempDir.resolve("Semoss");
			Path engineDir = base.resolve("db");
			Path testEngine = engineDir.resolve("testEngine__testId");
			Files.createDirectories(testEngine);
			Path owlPath = testEngine.resolve("testEngine__testId.owl");
			Files.createFile(owlPath);
			String owlPathString = owlPath.toAbsolutePath().toString();

			Path engineSMSS = engineDir.resolve("testEngine__testId.smss");
			Files.createFile(engineSMSS);
			engine.setSmssFilePath(engineSMSS.toAbsolutePath().toString());

			engine.setOwlFilePath(owlPathString);

			Properties testProps = new Properties();
			testProps.setProperty(Constants.ENGINE, "testId");
			testProps.setProperty(Constants.ENGINE_ALIAS, "testEngine");

			// registers the engine the way start up does: in the list of ids, with the path
			// of its smss, and as loaded
			Properties rdf = new Properties();
			rdf.put(Constants.BASE_FOLDER, base.toAbsolutePath().toString());
			InternalUtility.setCoreProp(rdf);
			InternalUtility.setEngineIds("testId;");
			InternalUtility.setEngineSmssPath("testId", "value");
			DIHelperTestUtils.setLoadedEngine("testId", engine);

			Path engineFolder = engineDir.resolve(engineNameAndId);
			Path engineAssetFolder = engineFolder.resolve("assets");
			Path engineVersionFolder = engineFolder.resolve("version");

			Map<String, String> baseHash = Map.of("foo", "bar");
			try (MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class);
					MockedConstruction<RDFFileRDF4JEngine> mockConstructionSesame = mockConstruction(
							RDFFileRDF4JEngine.class, (mock, context) -> {
								when(mock.createBaseFilterHash()).thenReturn(baseHash);
							});
					MockedStatic<EngineUtility> mockedEngineUtility = mockStatic(EngineUtility.class)) {
				// the path of the OWL file is already set, so this mock only takes the place of
				// its engine
				RDFFileRDF4JEngine rdfFileRDF4JEngine = mock(RDFFileRDF4JEngine.class);
				engine.setBaseDataEngine(rdfFileRDF4JEngine);

				// the folder names below lead to the files created above
				mockedEngineUtility.when(
						() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.DATABASE, engineNameAndId))
						.thenReturn(testEngine.toAbsolutePath().toString());

				mockedEngineUtility.when(
						() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.DATABASE, engineNameAndId))
						.thenReturn(engineFolder.toString());
				mockedEngineUtility.when(() -> EngineUtility
						.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.DATABASE, engineNameAndId))
						.thenReturn(engineAssetFolder.toString());
				mockedEngineUtility.when(() -> EngineUtility
						.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.DATABASE, engineNameAndId))
						.thenReturn(engineVersionFolder.toString());

				mockedEngineUtility.when(() -> EngineUtility
						.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.DATABASE, engineId, engineName))
						.thenReturn(engineAssetFolder.toString());

				engine.open(testProps);
				engine.delete();

				// the files are gone, and the registry has no id, no loaded engine and no smss
				// path left
				verify(rdfFileRDF4JEngine, times(1)).close();
				assertTrue(Files.notExists(owlPath));
				assertTrue(Files.notExists(engineSMSS));
				assertTrue(Files.notExists(testEngine));
				assertEquals("", InternalUtility.getEngineIds());
				assertNull(InternalUtility.getLoadedEngine("testId"));
				assertNull(InternalUtility.getEngineSmssPath("testId"));
			}
		}
	}

	/**
	 * An insight query for the database runs on the database itself.
	 */
	@Test
	void executeInsightQuery() {
		try (MockedStatic<Utility> utilMockedStatic = Mockito.mockStatic(Utility.class)) {
			Vector<String> queryRet = new Vector<>();
			queryRet.add("test");
			utilMockedStatic.when(() -> Utility.getVectorOfReturn("query", engine, true)).thenReturn(queryRet);

			Vector<String> result = engine.executeInsightQuery("query", true);
			assertEquals(1, result.size());
			assertEquals("test", result.get(0));
		}
	}

	/**
	 * An insight query that is not for the database runs on the engine of the OWL
	 * file.
	 */
	@Test
	void executeInsightQueryNotDB() {
		Map<String, String> baseHash = Map.of("foo", "bar");
		try (MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class);
				MockedConstruction<RDFFileRDF4JEngine> mockConstructionSesame = mockConstruction(
						RDFFileRDF4JEngine.class, (mock, context) -> {
							when(mock.createBaseFilterHash()).thenReturn(baseHash);
						});
				MockedStatic<Utility> utilMockedStatic = Mockito.mockStatic(Utility.class)) {
			RDFFileRDF4JEngine rdfFileRDF4JEngine = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(rdfFileRDF4JEngine);

			Vector<String> queryRet = new Vector<>();
			queryRet.add("test");
			utilMockedStatic.when(() -> Utility.getVectorOfReturn("query", rdfFileRDF4JEngine, true))
					.thenReturn(queryRet);

			// test to make sure we're querying against base data engine
			Vector<String> result = engine.executeInsightQuery("query", false);
			assertEquals(1, result.size());
			assertEquals("test", result.get(0));
		}
	}

	/**
	 * The engine returns whether it is basic as it was set.
	 */
	@Test
	void isBasic() {
		engine.setBasic(false);
		assertFalse(engine.isBasic());
	}

	/**
	 * The base URI of the nodes is the value that the OWL stores for the engine,
	 * and the result is closed after the read.
	 */
	@Test
	void getNodeBaseUriFromWrapper() throws Exception {
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class)) {
			RDFFileRDF4JEngine rdfFileRDF4JEngine = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(rdfFileRDF4JEngine);

			WrapperManager wm = mock(WrapperManager.class);
			mockedWM.when(WrapperManager::getInstance).thenReturn(wm);

			IRawSelectWrapper wrapper = mock(RawRDBMSSelectWrapper.class);
			when(wrapper.hasNext()).thenReturn(true);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getRawValues()).thenReturn(new Object[] { "baseUri" });
			when(wrapper.next()).thenReturn(row);
			when(wm.getRawWrapper(rdfFileRDF4JEngine,
					"SELECT DISTINCT ?entity WHERE { { <SEMOSS:ENGINE_METADATA> <CONTAINS:BASE_URI> ?entity } } LIMIT 1"))
					.thenReturn(wrapper);

			String response = engine.getNodeBaseUri();

			assertEquals("baseUri", response);
			verify(wrapper, times(1)).close();
		}
	}

	/**
	 * The base URI of the nodes is the SEMOSS default when the OWL stores none, and
	 * the result is closed after the read.
	 */
	@Test
	void getNodeBaseUriFromWrapperNull() throws Exception {
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class)) {
			RDFFileRDF4JEngine rdfFileRDF4JEngine = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(rdfFileRDF4JEngine);

			WrapperManager wm = mock(WrapperManager.class);
			mockedWM.when(WrapperManager::getInstance).thenReturn(wm);

			IRawSelectWrapper wrapper = mock(RawRDBMSSelectWrapper.class);
			when(wrapper.hasNext()).thenReturn(false);
			when(wm.getRawWrapper(rdfFileRDF4JEngine,
					"SELECT DISTINCT ?entity WHERE { { <SEMOSS:ENGINE_METADATA> <CONTAINS:BASE_URI> ?entity } } LIMIT 1"))
					.thenReturn(wrapper);

			String response = engine.getNodeBaseUri();

			assertEquals("http://semoss.org/ontologies/Concept/", response);
			verify(wrapper, times(1)).close();
		}
	}

	/**
	 * The data type of a URI is null when the engine has no OWL.
	 */
	@Test
	void getDataTypesNull() {
		assertNull(engine.getDataTypes("any"));
		assertNull(engine.getOWLEngineFactory());
	}

	/**
	 * The data type of one URI is the one that the read OWL engine returns.
	 */
	@Test
	void getDataTypes() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getDataTypes("any")).thenReturn("val");

			String type = engine.getDataTypes("any");

			assertEquals("val", type);
		}
	}

	/**
	 * The data types of many URIs are the map that the read OWL engine returns.
	 */
	@Test
	void getDataTypesMap() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			Map<String, String> test = new HashMap<>();
			test.put("test", "test");
			when(reoe.getDataTypes("any", "any2")).thenReturn(test);

			Map<String, String> ret = engine.getDataTypes("any", "any2");

			assertEquals("test", ret.get("test"));
		}
	}

	/**
	 * The additional data type of one URI is the one that the read OWL engine
	 * returns.
	 */
	@Test
	void getAdtlDataTypes() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getAdtlDataTypes("any")).thenReturn("val");

			String type = engine.getAdtlDataTypes("any");

			assertEquals("val", type);
		}
	}

	/**
	 * The additional data types of many URIs are the map that the read OWL engine
	 * returns.
	 */
	@Test
	void getAdtlDataTypesMap() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			Map<String, String> test = new HashMap<>();
			test.put("test", "test");
			when(reoe.getAdtlDataTypes("any", "any2")).thenReturn(test);

			Map<String, String> ret = engine.getAdtlDataTypes("any", "any2");

			assertEquals("test", ret.get("test"));
		}
	}

	/**
	 * The metamodel is the one that the read OWL engine returns.
	 */
	@Test
	void getMetaModel() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			Map<String, Object[]> test = new HashMap<>();
			test.put("test", new Object[] { "val" });
			when(reoe.getMetamodel()).thenReturn(test);

			Map<String, Object[]> ret = engine.getMetamodel();

			assertEquals("val", ret.get("test")[0].toString());
		}
	}

	/**
	 * The file with the positions of the tables is positions.json in the folder of
	 * the OWL file.
	 */
	@Test
	void getOwlPositionFile() throws IOException {
		Path p = tempDir.resolve("test.owl");
		Path positions = tempDir.resolve("positions.json");
		engine.setOwlFilePath(p.toAbsolutePath().toString());
		Files.createFile(positions);
		File f = engine.getOwlPositionFile();
		assertTrue(f.exists());
	}

	/**
	 * The pixel names of the concepts are the ones that the read OWL engine
	 * returns.
	 */
	@Test
	void getPixelConcepts() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			List<String> concepts = new ArrayList<>();
			concepts.add("concept");
			when(reoe.getPixelConcepts()).thenReturn(concepts);

			List<String> ret = engine.getPixelConcepts();

			assertEquals("concept", ret.get(0));
		}
	}

	/**
	 * The pixel selectors of a concept are the ones that the read OWL engine
	 * returns.
	 */
	@Test
	void getPixelSelectors() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			List<String> selectors = new ArrayList<>();
			selectors.add("select");
			when(reoe.getPixelSelectors("test")).thenReturn(selectors);

			List<String> ret = engine.getPixelSelectors("test");

			assertEquals("select", ret.get(0));
			assertEquals(1, ret.size());
		}
	}

	/**
	 * The pixel selectors of the properties of a concept are the ones that the read
	 * OWL engine returns.
	 */
	@Test
	void getPropertyPixelSelectors() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			List<String> selectors = new ArrayList<>();
			selectors.add("select");
			when(reoe.getPropertyPixelSelectors("test")).thenReturn(selectors);

			List<String> ret = engine.getPropertyPixelSelectors("test");

			assertEquals("select", ret.get(0));
			assertEquals(1, ret.size());
		}
	}

	/**
	 * The physical URIs of the concepts are the ones that the read OWL engine
	 * returns.
	 */
	@Test
	void getPhysicalConcepts() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			List<String> selectors = new ArrayList<>();
			selectors.add("select");
			when(reoe.getPhysicalConcepts()).thenReturn(selectors);

			List<String> ret = engine.getPhysicalConcepts();

			assertEquals("select", ret.get(0));
			assertEquals(1, ret.size());
		}
	}

	/**
	 * The physical relationships are the ones that the read OWL engine returns.
	 */
	@Test
	void getPhysicalRelationships() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			List<String[]> selectors = new ArrayList<>();
			selectors.add(new String[] { "select" });
			when(reoe.getPhysicalRelationships()).thenReturn(selectors);

			List<String[]> ret = engine.getPhysicalRelationships();

			assertEquals("select", ret.get(0)[0]);
			assertEquals(1, ret.size());
		}
	}

	/**
	 * The property URIs of a physical URI are the ones that the read OWL engine
	 * returns.
	 */
	@Test
	void getPropertyUris4PhysicalUri() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			List<String> selectors = new ArrayList<>();
			selectors.add("select");
			when(reoe.getPropertyUris4PhysicalUri("test")).thenReturn(selectors);

			List<String> ret = engine.getPropertyUris4PhysicalUri("test");

			assertEquals("select", ret.get(0));
			assertEquals(1, ret.size());
		}
	}

	/**
	 * The physical URI of a pixel selector is the one that the read OWL engine
	 * returns.
	 */
	@Test
	void getPhysicalUriFromPixelSelector() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getPhysicalUriFromPixelSelector("test")).thenReturn("test");

			String ret = engine.getPhysicalUriFromPixelSelector("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The pixel URI of a physical URI is the one that the read OWL engine returns.
	 */
	@Test
	void getPixelUriFromPhysicalUri() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getPixelUriFromPhysicalUri("test")).thenReturn("test");

			String ret = engine.getPixelUriFromPhysicalUri("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The pixel URI of a concept is the one that the read OWL engine returns for
	 * its physical URI.
	 */
	@Test
	void getConceptPixelUriFromPhysicalUri() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getConceptPixelUriFromPhysicalUri("test")).thenReturn("test");

			String ret = engine.getConceptPixelUriFromPhysicalUri("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The pixel URI of a property is the one that the read OWL engine returns for
	 * the physical URIs of its concept and itself.
	 */
	@Test
	void getPropertyPixelUriFromPhysicalUri() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getPropertyPixelUriFromPhysicalUri("concept", "physical")).thenReturn("test");

			String ret = engine.getPropertyPixelUriFromPhysicalUri("concept", "physical");

			assertEquals("test", ret);
		}
	}

	/**
	 * The pixel selector of a physical URI is the one that the read OWL engine
	 * returns.
	 */
	@Test
	void getPixelSelectorFromPhysicalUri() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getPixelSelectorFromPhysicalUri("test")).thenReturn("test");

			String ret = engine.getPixelSelectorFromPhysicalUri("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The conceptual name of a physical URI is the one that the read OWL engine
	 * returns.
	 */
	@Test
	void getConceptualName() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getConceptualName("test")).thenReturn("test");

			String ret = engine.getConceptualName("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The logical names of a physical URI are the ones that the read OWL engine
	 * returns.
	 */
	@Test
	void getLogicalNames() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			Set<String> val = new HashSet<>();
			val.add("test");
			when(reoe.getLogicalNames("test")).thenReturn(val);

			Set<String> ret = engine.getLogicalNames("test");

			assertEquals("test", ret.stream().findFirst().orElse("wrong"));
		}
	}

	/**
	 * The description of a physical URI is the one that the read OWL engine
	 * returns.
	 */
	@Test
	void getDescription() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getDescription("test")).thenReturn("test");

			String ret = engine.getDescription("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The primary key column of a table is the one that the read OWL engine
	 * returns.
	 */
	@Test
	void getLegacyPrimKey4Table() {
		ReadOnlyOWLEngine reoe = mock(ReadOnlyOWLEngine.class);
		try (MockedStatic<WrapperManager> mockedWM = Mockito.mockStatic(WrapperManager.class);
				MockedConstruction<OWLEngineFactory> ignored = mockConstruction(OWLEngineFactory.class,
						(mock, context) -> {
							when(mock.getReadOWL()).thenReturn(reoe);
						})) {
			RDFFileRDF4JEngine mocked = mock(RDFFileRDF4JEngine.class);
			engine.setBaseDataEngine(mocked);

			when(reoe.getLegacyPrimKey4Table("test")).thenReturn("test");

			String ret = engine.getLegacyPrimKey4Table("test");

			assertEquals("test", ret);
		}
	}

	/**
	 * The user defined functions are the UDF value of the smss, split at each
	 * semicolon.
	 */
	@Test
	void getUDF() {
		Properties p = new Properties();
		p.put("UDF", "one;two");
		engine.setSmssProp(p);
		String[] val = engine.getUDF();
		assertEquals("one", val[0]);
		assertEquals("two", val[1]);
	}

	/**
	 * The sub type of a database in the catalog is the name of its database type.
	 */
	@Test
	void getCatalogSubType() {
		Properties p = new Properties();
		assertEquals("RDBMS", engine.getCatalogSubType(p));
	}
}
