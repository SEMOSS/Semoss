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
package prerna.engine.impl.vector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertLinesMatch;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.Vector;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.SemossUnitTest;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.ds.py.PyTranslator;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.VectorDatabaseTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.om.ClientProcessWrapper;
import prerna.om.Insight;
import prerna.security.HttpHelperUtility;
import prerna.tcp.client.SocketClient;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.MockedDIHelper;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

public class AbstractVectorDatabaseUnitTests extends SemossUnitTest {
	private User user;
	private Insight insight;
	private AbstractVectorDatabaseEngine engine;
	private IModelEngine modelEmbedder;

	private class VectorDatabaseEngine extends AbstractVectorDatabaseEngine {

		@Override
		public VectorDatabaseTypeEnum getVectorDatabaseType() {
			// TODO Auto-generated method stub
			return null;
		}

		@Override
		public List<FileEmbeddingStatus> addEmbeddings(VectorDatabaseCSVTable vectorCsvTable, Insight insight,
				Map<String, Object> parameters) throws Exception {
			// TODO Auto-generated method stub
			return null;
		}

		@Override
		public void removeDocument(List<String> fileNames, Map<String, Object> parameters) throws Exception {
			// TODO Auto-generated method stub

		}

		@Override
		public List<Map<String, Object>> listDocuments(Map<String, Object> parameters) {
			// TODO Auto-generated method stub
			return null;
		}

		@Override
		public List<Map<String, Object>> listAllRecords(Map<String, Object> parameters) {
			// TODO Auto-generated method stub
			return null;
		}

		@Override
		protected String getDefaultDistanceMethod() {
			// TODO Auto-generated method stub
			return null;
		}

		@Override
		protected List<Map<String, Object>> nearestNeighborCall(Insight insight, String searchStatement, Number limit,
				Map<String, Object> parameters) {
			// TODO Auto-generated method stub
			return null;
		}
	}

	private MockedConstruction<ClientProcessWrapper> wrapperConstruction;

	@BeforeEach
	void setUp() throws IOException {
		FileUtils.cleanDirectory(tempDir.toFile());

		user = mock(User.class);
		// using inner class to access abstract methods
		wrapperConstruction = mockWorkerWrapper();
		engine = new VectorDatabaseEngine();
		insight = mock(Insight.class);
		modelEmbedder = mock(IModelEngine.class);
	}

	@AfterEach
	void closeWrapperConstruction() {
		wrapperConstruction.close();
	}

	/**
	 * Makes the engine's process wrapper a mock whose python process starts once,
	 * on the first call that needs it, and stays connected. The engine creates its
	 * wrapper when it is constructed, so this runs before the engine is created.
	 *
	 * @return the construction mock, closed after each test
	 */
	private static MockedConstruction<ClientProcessWrapper> mockWorkerWrapper() {
		SocketClient workerClient = mock(SocketClient.class);
		when(workerClient.isConnected()).thenReturn(true);
		return Mockito.mockConstruction(ClientProcessWrapper.class, (mock, context) -> {
			AtomicBoolean started = new AtomicBoolean();
			when(mock.getSocketClient()).thenReturn(workerClient);
			when(mock.getOrStartSocketClient(any())).thenAnswer(invocation -> {
				if (started.compareAndSet(false, true)) {
					invocation.getArgument(0, Runnable.class).run();
				}
				return workerClient;
			});
		});
	}

	@Test
	void testOpenWithFile() throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String contentLength = "10";
		String contentOverlap = "10";
		String keepInputOutput = "false";
		String chunk = "tokens";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineAlias);
		testProps.setProperty(Constants.CONTENT_LENGTH, contentLength);
		testProps.setProperty(Constants.CONTENT_OVERLAP, contentOverlap);
		testProps.setProperty(Constants.KEEP_INPUT_OUTPUT, keepInputOutput);
		testProps.setProperty(Constants.DEFAULT_CHUNK_UNIT, chunk);

		String engineNameAndId = SmssUtilities.getUniqueName(testEngineAlias, testEngine);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER).resolve(engineNameAndId);
		Path engineAssetFolder = engineFolder.resolve("assets");
		Path engineVersionFolder = engineFolder.resolve("version");

		// create props File
		String mainDir = tempDir.toString();
		Path mainDirPath = Paths.get(mainDir);
		String propsFileName = "test.properties";
		Path propsFilePath = mainDirPath.resolve(propsFileName);
		Files.createFile(propsFilePath);
		List<String> lines = new Vector<>();
		for (Entry<Object, Object> entry : testProps.entrySet()) {
			lines.add(entry.getKey().toString() + "  " + entry.getValue().toString());
		}
		Files.write(propsFilePath, lines);
		assertLinesMatch(lines, Files.readAllLines(propsFilePath));

		try (MockedDIHelper dh = MockedDIHelper.start();) {
			dh.withProperty(Constants.BASE_FOLDER, engineFolder.toString());
			try (MockedStatic<EngineUtility> eu = Mockito.mockStatic(EngineUtility.class);
					MockedStatic<HttpHelperUtility> hhu = Mockito.mockStatic(HttpHelperUtility.class);) {
				eu.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineAssetFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.VECTOR,
						engineNameAndId)).thenReturn(engineVersionFolder.toString());

				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, testEngine,
						testEngineAlias)).thenReturn(engineAssetFolder.toString());

				engine.open(propsFilePath.toString());
				assertTrue(Files.exists(engineAssetFolder));
				Properties engineProps = engine.getSmssProp();
				for (Entry<Object, Object> testProp : testProps.entrySet()) {
					assertTrue(engineProps.containsKey(testProp.getKey()));
					assertTrue(engineProps.containsValue(testProp.getValue()));
				}
			}
		}
	}

	@Test
	void testOpenWithProperties() throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String contentLength = "10";
		String contentOverlap = "10";
		String keepInputOutput = "false";
		String chunk = "tokens";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineAlias);
		testProps.setProperty(Constants.CONTENT_LENGTH, contentLength);
		testProps.setProperty(Constants.CONTENT_OVERLAP, contentOverlap);
		testProps.setProperty(Constants.KEEP_INPUT_OUTPUT, keepInputOutput);
		testProps.setProperty(Constants.DEFAULT_CHUNK_UNIT, chunk);

		String engineNameAndId = SmssUtilities.getUniqueName(testEngineAlias, testEngine);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER).resolve(engineNameAndId);
		Path engineAssetFolder = engineFolder.resolve("assets");
		Path engineVersionFolder = engineFolder.resolve("version");

		try (MockedDIHelper dh = MockedDIHelper.start();) {
			dh.withProperty(Constants.BASE_FOLDER, engineFolder.toString());
			try (MockedStatic<EngineUtility> eu = Mockito.mockStatic(EngineUtility.class);
					MockedStatic<HttpHelperUtility> hhu = Mockito.mockStatic(HttpHelperUtility.class);) {
				eu.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineAssetFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.VECTOR,
						engineNameAndId)).thenReturn(engineVersionFolder.toString());

				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, testEngine,
						testEngineAlias)).thenReturn(engineAssetFolder.toString());

				engine.open(testProps);
				assertTrue(Files.exists(engineAssetFolder));
				Properties engineProps = engine.getSmssProp();
				for (Entry<Object, Object> testProp : testProps.entrySet()) {
					assertTrue(engineProps.containsKey(testProp.getKey()));
					assertTrue(engineProps.containsValue(testProp.getValue()));
				}
			}
		}
	}

	@Test
	void testOpenInvalidChunkUnit() throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String contentLength = "10";
		String contentOverlap = "10";
		String keepInputOutput = "false";
		String chunk = "invalid";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineAlias);
		testProps.setProperty(Constants.CONTENT_LENGTH, contentLength);
		testProps.setProperty(Constants.CONTENT_OVERLAP, contentOverlap);
		testProps.setProperty(Constants.KEEP_INPUT_OUTPUT, keepInputOutput);
		testProps.setProperty(Constants.DEFAULT_CHUNK_UNIT, chunk);

		String engineNameAndId = SmssUtilities.getUniqueName(testEngineAlias, testEngine);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER).resolve(engineNameAndId);
		Path engineAssetFolder = engineFolder.resolve("assets");
		Path engineVersionFolder = engineFolder.resolve("version");

		try (MockedDIHelper dh = MockedDIHelper.start();) {
			dh.withProperty(Constants.BASE_FOLDER, engineFolder.toString());
			try (MockedStatic<EngineUtility> eu = Mockito.mockStatic(EngineUtility.class);
					MockedStatic<HttpHelperUtility> hhu = Mockito.mockStatic(HttpHelperUtility.class);) {
				eu.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineAssetFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.VECTOR,
						engineNameAndId)).thenReturn(engineVersionFolder.toString());

				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, testEngine,
						testEngineAlias)).thenReturn(engineAssetFolder.toString());

				IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> engine.open(testProps));
				assertEquals("DEFAULT_CHUNK_UNIT should be either 'tokens' or 'characters'", e.getMessage());
			}
		}
	}

	@Test
	void testAddDocument() throws Exception {
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		verifyModelProps(engine, testEmbedderId, embedderModel, embedderModelType);

		String indexClass = "index_class";

		Map<String, Object> parameters = new HashMap<>();
		parameters.put("indexClass", indexClass);
		parameters.put(Constants.INSIGHT, insight);

		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER)
				.resolve(SmssUtilities.getUniqueName(testEngineAlias, testEngine));
		Path schemaDir = engineFolder.resolve("assets").resolve("schema");
		Path indexDirPath = schemaDir.resolve(indexClass);
		Files.createDirectories(indexDirPath);
		Path docDirPath = indexDirPath.resolve(AbstractVectorDatabaseEngine.DOCUMENTS_FOLDER_NAME);
		Files.createDirectories(docDirPath);
		// create schem/index_class/indexed_files
		Path indexFileDirPath = indexDirPath.resolve(AbstractVectorDatabaseEngine.INDEXED_FOLDER_NAME);
		Files.createDirectories(indexFileDirPath);

		// we need to create a few files in the "insight" folder
		Path insightDirPath = tempDir.resolve("insight");
		Files.createDirectories(insightDirPath);
		// create 2 files for our insight folder
		String fileName1 = "newFile1.txt";
		String fileName2 = "newFile2.txt";
		Path file1 = insightDirPath.resolve(fileName1);
		Path file2 = insightDirPath.resolve(fileName2);
		Files.createFile(file1);
		Files.createFile(file2);
		List<String> fileNames = new Vector<>();
		fileNames.add(file1.toString());
		fileNames.add(file2.toString());

		try (MockedConstruction<PyTranslator> mockPYT = Mockito.mockConstruction(PyTranslator.class, // used in
																										// addDocument()->checkSocketStatus()->startServer()
				(mock, context) -> {
					doNothing().when(mock).runEmptyPy(any());
					when(mock.runScript(any())).thenReturn("true");
				}); MockedStatic<VectorDatabaseCSVTable> vdcsvt = Mockito.mockStatic(VectorDatabaseCSVTable.class);) {

			// used for addEmbeddings() portion
			VectorDatabaseCSVTable vectorCsvTableMock = mock();
			vdcsvt.when(() -> VectorDatabaseCSVTable.initCSVTable(any())).thenReturn(vectorCsvTableMock);
			try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);
					MockedStatic<AbstractSqlQueryUtil> asqu = Mockito.mockStatic(AbstractSqlQueryUtil.class);) {
				u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(modelEmbedder);
				u.when(() -> Utility.normalizePath(file1.toString())).thenReturn(file1.toString());
				u.when(() -> Utility.normalizePath(file2.toString())).thenReturn(file2.toString());

				// used in getConnection()
				Connection mockConn = mock(Connection.class);
				asqu.when(() -> AbstractSqlQueryUtil.makeConnection(any(AbstractSqlQueryUtil.class), any(String.class),
						any(CaseInsensitiveProperties.class))).thenReturn(mockConn);
				PreparedStatement psMock = mock();
				when(mockConn.prepareStatement(any())).thenReturn(psMock);
				when(psMock.executeBatch()).thenReturn(new int[0]);

				assertTrue(Files.exists(file1));
				assertTrue(Files.exists(file2));
				engine.addDocument(fileNames, parameters);
				assertTrue(Files.exists(file1)); // remains in insight folder
				assertTrue(Files.exists(file2)); // remains in insight folder
				assertTrue(Files.exists(docDirPath.resolve(fileName1))); // moved to doc folder
				assertTrue(Files.exists(docDirPath.resolve(fileName2))); // moved to doc folder
			}
		}
	}

	@Test
	void anUploadUsesTheChunkingStrategySetOnTheVectorDatabase() throws Exception {
		assertChunkingStrategy("\"ALL\"", Map.of(), Map.of());
		assertChunkingStrategy("\"PAGE_BY_PAGE\"", Map.of(Constants.CHUNKING_STRATEGY, " page_by_page "), Map.of());
		assertChunkingStrategy("\"MARKDOWN\"", Map.of(Constants.CHUNKING_STRATEGY, "MARKDOWN"), Map.of());
		assertChunkingStrategy("\"ALL\"", Map.of(Constants.CHUNKING_STRATEGY, "BY_CHAPTER"), Map.of());
	}

	@Test
	void anUploadCanAskForAnotherChunkingStrategy() throws Exception {
		Map<String, String> pageByPage = Map.of(Constants.CHUNKING_STRATEGY, "PAGE_BY_PAGE");

		assertChunkingStrategy("\"ALL\"", pageByPage, Map.of("chunkingStrategy", "ALL"));
		assertChunkingStrategy("[1, 2]", pageByPage, Map.of("chunkingStrategy", List.of(1, 2)));
	}

	/**
	 * Checks the chunking strategy a vector database gives Python for a document.
	 *
	 * @param expected         the strategy, as Python reads it
	 * @param settings         the settings of the vector database
	 * @param uploadParameters the parameters of the upload
	 */
	private void assertChunkingStrategy(String expected, Map<String, String> settings,
			Map<String, Object> uploadParameters) throws Exception {
		String embedderId = "123-456-789";
		Map<String, String> allSettings = new HashMap<>(settings);
		allSettings.put(Constants.EMBEDDER_ENGINE_ID, embedderId);
		AbstractVectorDatabaseEngine vectorDatabase = new VectorDatabaseEngine();
		openEngine(tempDir, vectorDatabase, allSettings);
		verifyModelProps(vectorDatabase, embedderId, "embedder_model", "OPEN_AI");

		Map<String, Object> parameters = new HashMap<>(uploadParameters);
		parameters.put("indexClass", "index_class");
		parameters.put(Constants.INSIGHT, insight);
		Path file = Files.createDirectories(tempDir.resolve("insight")).resolve("notes.txt");
		Files.writeString(file, "some text");

		try (MockedConstruction<PyTranslator> translators = Mockito.mockConstruction(PyTranslator.class);
				MockedStatic<VectorDatabaseCSVTable> tables = Mockito.mockStatic(VectorDatabaseCSVTable.class);
				MockedStatic<Utility> utility = Mockito.mockStatic(Utility.class)) {
			VectorDatabaseCSVTable table = mock(VectorDatabaseCSVTable.class);
			tables.when(() -> VectorDatabaseCSVTable.initCSVTable(any())).thenReturn(table);
			utility.when(() -> Utility.getModel(embedderId)).thenReturn(modelEmbedder);
			utility.when(() -> Utility.normalizePath(file.toString())).thenReturn(file.toString());

			vectorDatabase.addDocument(List.of(file.toString()), parameters);

			verify(translators.constructed().get(0))
					.runScriptNoCancelTrace(contains("chunking_strategy = " + expected + ","));
		}
	}

	@Test
	void testAddDocumentNoInsight() throws Exception {
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		verifyModelProps(engine, testEmbedderId, embedderModel, embedderModelType);

		String indexClass = "index_class";

		Map<String, Object> parameters = new HashMap<>();
		parameters.put("indexClass", indexClass);

		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER)
				.resolve(SmssUtilities.getUniqueName(testEngineAlias, testEngine));
		Path schemaDir = engineFolder.resolve("schema");
		Path indexDirPath = schemaDir.resolve(indexClass);
		Files.createDirectories(indexDirPath);
		Path docDirPath = indexDirPath.resolve(AbstractVectorDatabaseEngine.DOCUMENTS_FOLDER_NAME);
		Files.createDirectories(docDirPath);
		// create schem/index_class/indexed_files
		Path indexFileDirPath = indexDirPath.resolve(AbstractVectorDatabaseEngine.INDEXED_FOLDER_NAME);
		Files.createDirectories(indexFileDirPath);

		// we need to create a few files in the "insight" folder
		Path insightDirPath = tempDir.resolve("insight");
		Files.createDirectories(insightDirPath);
		// create 2 files for our insight folder
		String fileName1 = "newFile1.txt";
		String fileName2 = "newFile2.txt";
		Path file1 = insightDirPath.resolve(fileName1);
		Path file2 = insightDirPath.resolve(fileName2);
		Files.createFile(file1);
		Files.createFile(file2);
		List<String> fileNames = new Vector<>();
		fileNames.add(file1.toString());
		fileNames.add(file2.toString());

		try (MockedConstruction<PyTranslator> mockPYT = Mockito.mockConstruction(PyTranslator.class, // used in
																										// addDocument()->checkSocketStatus()->startServer()
				(mock, context) -> {
					doNothing().when(mock).runEmptyPy(any());
					when(mock.runScript(any())).thenReturn("true");
				}); MockedStatic<VectorDatabaseCSVTable> vdcsvt = Mockito.mockStatic(VectorDatabaseCSVTable.class);) {

			// used for addEmbeddings() portion
			VectorDatabaseCSVTable vectorCsvTableMock = mock();
			vdcsvt.when(() -> VectorDatabaseCSVTable.initCSVTable(any())).thenReturn(vectorCsvTableMock);
			try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);
					MockedStatic<AbstractSqlQueryUtil> asqu = Mockito.mockStatic(AbstractSqlQueryUtil.class);) {
				u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(modelEmbedder);
				u.when(() -> Utility.normalizePath(file1.toString())).thenReturn(file1.toString());
				u.when(() -> Utility.normalizePath(file2.toString())).thenReturn(file2.toString());

				// used in getConnection()
				Connection mockConn = mock(Connection.class);
				asqu.when(() -> AbstractSqlQueryUtil.makeConnection(any(AbstractSqlQueryUtil.class), any(String.class),
						any(CaseInsensitiveProperties.class))).thenReturn(mockConn);
				PreparedStatement psMock = mock();
				when(mockConn.prepareStatement(any())).thenReturn(psMock);
				when(psMock.executeBatch()).thenReturn(new int[0]);

				IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
						() -> engine.addDocument(fileNames, parameters));
				assertEquals("Insight must be provided to run Model Engine Encoder", e.getMessage());
			}
		}
	}

	@Test
	void testCleanUpDocument() throws Exception {
		// we need to create a file in the "insight" folder
		Path insightDirPath = tempDir.resolve("insight");
		Files.createDirectories(insightDirPath);
		// create file for our insight folder
		String fileName1 = "newFile1.txt";
		Path file1 = insightDirPath.resolve(fileName1);
		Files.createFile(file1);
		assertTrue(Files.exists(file1));
		engine.cleanUpAddDocument(file1.toFile());
		assertFalse(Files.exists(file1));
	}

	@Test
	void testGetIndexFilePath() throws Exception {
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String indexClass = "index_class";

		openEngine(tempDir, engine, null);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER)
				.resolve(SmssUtilities.getUniqueName(testEngineAlias, testEngine));
		Path schemaDir = engineFolder.resolve("assets").resolve("schema");
		String indexDir = schemaDir.resolve(indexClass).resolve("indexed_files").toString();

		engine.addIndexClass(indexClass);
		assertEquals(Utility.normalizePath(indexDir), engine.getIndexFilesPath(indexClass));
	}

	@Test
	void testGetIndexFilePathInvalidFile() throws Exception {
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String indexClass = "index_class";

		openEngine(tempDir, engine, null);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER)
				.resolve(SmssUtilities.getUniqueName(testEngineAlias, testEngine));
		Path schemaDir = engineFolder.resolve("schema");
		String indexDir = schemaDir.resolve(indexClass).resolve("indexed_files").toString();

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> engine.getIndexFilesPath(indexClass));
		assertEquals("Unable to retieve document csv from a directory that does not exist", e.getMessage());
	}

	@Test
	void testGetDocumentsFilesPath() throws Exception {
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String indexClass = "index_class";

		openEngine(tempDir, engine, null);

		// run this part first to create an index class in the schema directory
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER)
				.resolve(SmssUtilities.getUniqueName(testEngineAlias, testEngine));
		Path schemaDir = engineFolder.resolve("assets").resolve("schema");
		String docDir = schemaDir.resolve(indexClass).resolve(AbstractVectorDatabaseEngine.DOCUMENTS_FOLDER_NAME)
				.toString();

		engine.addIndexClass(indexClass);
		assertEquals(Utility.normalizePath(docDir), engine.getDocumentsFilesPath(indexClass));
	}

	@Test
	void testGetDocumentsFilesPathInvalidDir() throws Exception {
		String nonExistantClass = "doesNotExist";
		openEngine(tempDir, engine, null); // adds default index to engine
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> engine.getDocumentsFilesPath(nonExistantClass));
		assertEquals("Unable to retieve document csv from a directory that does not exist", e.getMessage());
	}

	@Test
	void testVerifyModelProps() throws Exception {
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);) {
			u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(modelEmbedder);
			// model embedder properties
			Properties embedderProps = new Properties();
			embedderProps.setProperty(Constants.MODEL, embedderModel);
			embedderProps.setProperty(IModelEngine.MODEL_TYPE, embedderModelType);
			EmbedderStubs.answerFrom(modelEmbedder, embedderProps);
			engine.verifyModelProps();
			// verify new props
			Properties engineProps = engine.getSmssProp();
			assertTrue(engineProps.containsKey(Constants.MAX_TOKENS));
			assertEquals("None", engineProps.get(Constants.MAX_TOKENS));
			assertTrue(engineProps.containsKey(Constants.KEYWORD_ENGINE_ID));
			assertEquals("", engineProps.get(Constants.KEYWORD_ENGINE_ID));
		}
	}

	@Test
	void testVerifyModelPropsNoEmbedderEngineId() throws Exception {
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
//		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);) {
			u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(modelEmbedder);
			// model embedder properties
			Properties embedderProps = new Properties();
			embedderProps.setProperty(Constants.MODEL, embedderModel);
			embedderProps.setProperty(IModelEngine.MODEL_TYPE, embedderModelType);
			EmbedderStubs.answerFrom(modelEmbedder, embedderProps);
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> engine.verifyModelProps());
			assertEquals(
					"Must define the embedder engine id for this vector database using " + Constants.EMBEDDER_ENGINE_ID,
					e.getMessage());
		}
	}

	@Test
	void testVerifyModelPropsNoEmbedderEngine() throws Exception {
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);) {
			u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(null);
			// model embedder properties
			Properties embedderProps = new Properties();
			embedderProps.setProperty(Constants.MODEL, embedderModel);
			embedderProps.setProperty(IModelEngine.MODEL_TYPE, embedderModelType);
			EmbedderStubs.answerFrom(modelEmbedder, embedderProps);
			NullPointerException e = assertThrows(NullPointerException.class, () -> engine.verifyModelProps());
			assertEquals("Could not find the defined embedder engine id for this vector database with value = "
					+ testEmbedderId, e.getMessage());
		}
	}

	@Test
	void testVerifyModelPropsNoEmbedderProperties() throws Exception {
		String testEmbedderId = "123-456-789";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);) {
			u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(modelEmbedder);
			EmbedderStubs.answerFrom(modelEmbedder, new Properties());
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> engine.verifyModelProps());
			assertEquals("Embedder engine exists but does not contain key " + Constants.MODEL, e.getMessage());
		}
	}

	@Test
	void testUserCanAccessEmbeddingModels() throws Exception {
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		verifyModelProps(engine, testEmbedderId, embedderModel, embedderModelType);

		try (MockedStatic<SecurityEngineUtils> seu = Mockito.mockStatic(SecurityEngineUtils.class);) {
			// used in userCanAccessEmbeddingModels
			seu.when(() -> SecurityEngineUtils.userCanViewEngine(user, testEmbedderId)).thenReturn(true);

			assertTrue(engine.userCanAccessEmbeddingModels(user));
			// verify added embedder engine props
			Properties updateEngineProps = engine.getSmssProp();
			assertNotNull(updateEngineProps);
			assertTrue(updateEngineProps.containsKey(Constants.MODEL));
			assertEquals(embedderModel, updateEngineProps.get(Constants.MODEL));
			assertTrue(updateEngineProps.containsKey(IModelEngine.MODEL_TYPE));
			assertEquals(embedderModelType, updateEngineProps.get(IModelEngine.MODEL_TYPE));
			assertTrue(updateEngineProps.containsKey(Constants.MAX_TOKENS));
			assertEquals("None", updateEngineProps.get(Constants.MAX_TOKENS));
			assertTrue(updateEngineProps.containsKey(Constants.MAX_TOKENS));
			assertEquals("", updateEngineProps.get(Constants.KEYWORD_ENGINE_ID));
		}
	}

	@Test
	void testUserCanAccessEmbeddingModelsInvalid() throws Exception {
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		verifyModelProps(engine, testEmbedderId, embedderModel, embedderModelType);

		try (MockedStatic<SecurityEngineUtils> seu = Mockito.mockStatic(SecurityEngineUtils.class);) {
			// used in userCanAccessEmbeddingModels
			seu.when(() -> SecurityEngineUtils.userCanViewEngine(user, testEmbedderId)).thenReturn(false);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> engine.userCanAccessEmbeddingModels(user));
			assertEquals(
					"Embeddings model " + testEmbedderId + " does not exist or user does not have access to this model",
					e.getMessage());
		}
	}

	@Test
	void testFillVars() throws Exception {
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		verifyModelProps(engine, testEmbedderId, embedderModel, embedderModelType);

		String toBeFilled = "The embedder model is name ${" + Constants.MODEL + "} and is of type ${"
				+ IModelEngine.MODEL_TYPE + "} with ID: ${" + Constants.EMBEDDER_ENGINE_ID + "}";
		String filledStr = engine.fillVars(toBeFilled);

		String expected = "The embedder model is name " + embedderModel + " and is of type " + embedderModelType
				+ " with ID: " + testEmbedderId;
		assertEquals(expected, filledStr);
	}

	@Test
	void testGetServerStartCommands() {
		String[] cmmnds = engine.getServerStartCommands();
		List<String> expectedCmmnds = new Vector<>();
		expectedCmmnds.add("from genai_client import get_tokenizer");
		expectedCmmnds.add(
				"cfg_tokenizer = get_tokenizer(tokenizer_name = '${MODEL}', max_tokens = ${MAX_TOKENS}, tokenizer_type = '${MODEL_TYPE}')");
		expectedCmmnds.add("import vector_database");
		assertLinesMatch(expectedCmmnds, Arrays.asList(cmmnds));
	}

	@Test
	void testGetInsight() {
		assertEquals(insight, engine.getInsight(insight));
	}

	@Test
	void testKeepInputOutput() throws Exception {
		openEngine(tempDir, engine, null); // set initial properties
		assertFalse(engine.keepInputOutput());
	}

	@Test
	void testGetSetEngineId() throws Exception {
		String testEngine = "asdf-1234";
		openEngine(tempDir, engine, null); // set initial engine id
		assertEquals(testEngine, engine.getEngineId());
		String newEngineId = "qwer-5678";
		engine.setEngineId(newEngineId);
		assertEquals(newEngineId, engine.getEngineId());
	}

	@Test
	void testGetSetEngineName() throws Exception {
		String testEngineAlias = "TEST_ALIAS";
		openEngine(tempDir, engine, null); // set initial engine id
		assertEquals(testEngineAlias, engine.getEngineName());
		String newEngineName = "NEW_ALIAS";
		engine.setEngineName(newEngineName);
		assertEquals(newEngineName, engine.getEngineName());
	}

	@Test
	void testGetSetSmssFilePath() throws Exception {
		openEngine(tempDir, engine, null); // set initial engine id
		assertNull(engine.getSmssFilePath());
		String newSmssFilePath = tempDir.toString();
		engine.setSmssFilePath(newSmssFilePath);
		assertEquals(newSmssFilePath, engine.getSmssFilePath());
	}

	@Test
	void testGetCatalogType() {
		assertEquals(IEngine.CATALOG_TYPE.VECTOR, engine.getCatalogType());
	}

	@Test
	void testDelete() throws Exception {
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String testEmbedderId = "123-456-789";
		String embedderModel = "embedder_model";
		String embedderModelType = "OPEN_AI";
		Map<String, String> extraProps = new HashMap<>();
		extraProps.put(Constants.EMBEDDER_ENGINE_ID, testEmbedderId);
		openEngine(tempDir, engine, extraProps); // set initial properties
		verifyModelProps(engine, testEmbedderId, embedderModel, embedderModelType);

		String indexClass = "index_class";

		Map<String, Object> parameters = new HashMap<>();
		parameters.put("indexClass", indexClass);
		parameters.put(Constants.INSIGHT, insight);

		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER)
				.resolve(SmssUtilities.getUniqueName(testEngineAlias, testEngine));
		Path schemaPath = engineFolder.resolve("schema");
		Path indexDirPath = schemaPath.resolve(indexClass);
		Files.createDirectories(indexDirPath);
		// create schema/index_class/documents
		Path docDirPath = indexDirPath.resolve(AbstractVectorDatabaseEngine.DOCUMENTS_FOLDER_NAME);
		Files.createDirectories(docDirPath);
		// create schem/index_class/indexed_files
		Path indexFileDirPath = indexDirPath.resolve(AbstractVectorDatabaseEngine.INDEXED_FOLDER_NAME);
		Files.createDirectories(indexFileDirPath);

		try (MockedDIHelper dh = MockedDIHelper.start();) {
			dh.withProperty(Constants.BASE_FOLDER, engineFolder.toString());
			try (MockedStatic<EngineUtility> eu = Mockito.mockStatic(EngineUtility.class);
					MockedStatic<HttpHelperUtility> hhu = Mockito.mockStatic(HttpHelperUtility.class);
					MockedStatic<UploadUtilities> uu = Mockito.mockStatic(UploadUtilities.class);) {
				eu.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.VECTOR, testEngine,
						testEngineAlias)).thenReturn(engineFolder.toString());
				assertTrue(Files.exists(schemaPath)); // created by open()
				assertTrue(Files.exists(indexDirPath));
				assertTrue(Files.exists(docDirPath));
				assertTrue(Files.exists(indexFileDirPath));
				engine.setSmssFilePath("no/file"); // to avoid null pointer exception
				engine.delete();
				assertFalse(Files.exists(schemaPath)); // created by open()
				assertFalse(Files.exists(indexDirPath));
				assertFalse(Files.exists(docDirPath));
				assertFalse(Files.exists(indexFileDirPath));
			}
		}
	}

	@Test
	void testHoldsFileLocks() {
		assertFalse(engine.holdsFileLocks());
	}

	void openEngine(Path tempDir, AbstractVectorDatabaseEngine engine, Map<String, String> extraProps)
			throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineAlias = "TEST_ALIAS";
		String contentLength = "10";
		String contentOverlap = "10";
		String keepInputOutput = "false";
		String chunk = "tokens";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineAlias);
		testProps.setProperty(Constants.CONTENT_LENGTH, contentLength);
		testProps.setProperty(Constants.CONTENT_OVERLAP, contentOverlap);
		testProps.setProperty(Constants.KEEP_INPUT_OUTPUT, keepInputOutput);
		testProps.setProperty(Constants.DEFAULT_CHUNK_UNIT, chunk);
		if (extraProps != null) {
			for (Entry<String, String> entry : extraProps.entrySet()) {
				testProps.setProperty(entry.getKey(), entry.getValue());
			}
		}

		String engineNameAndId = SmssUtilities.getUniqueName(testEngineAlias, testEngine);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER).resolve(engineNameAndId);
		Path engineAssetFolder = engineFolder.resolve("assets");
		Path engineVersionFolder = engineFolder.resolve("version");

		try (MockedDIHelper dh = MockedDIHelper.start();) {
			dh.withProperty(Constants.BASE_FOLDER, engineFolder.toString());
			try (MockedStatic<EngineUtility> eu = Mockito.mockStatic(EngineUtility.class);
					MockedStatic<HttpHelperUtility> hhu = Mockito.mockStatic(HttpHelperUtility.class);) {
				eu.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineAssetFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.VECTOR,
						engineNameAndId)).thenReturn(engineVersionFolder.toString());

				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, testEngine,
						testEngineAlias)).thenReturn(engineAssetFolder.toString());

				engine.open(testProps);
				assertTrue(Files.exists(engineAssetFolder));
				Properties engineProps = engine.getSmssProp();
				for (Entry<Object, Object> testProp : testProps.entrySet()) {
					assertTrue(engineProps.containsKey(testProp.getKey()));
					assertTrue(engineProps.containsValue(testProp.getValue()));
				}
			}
		}
	}

	void verifyModelProps(AbstractVectorDatabaseEngine engine, String testEmbedderId, String embedderModel,
			String embedderModelType) {
		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);) {
			u.when(() -> Utility.getModel(testEmbedderId)).thenReturn(modelEmbedder);
			// model embedder properties
			Properties embedderProps = new Properties();
			embedderProps.setProperty(Constants.MODEL, embedderModel);
			embedderProps.setProperty(IModelEngine.MODEL_TYPE, embedderModelType);
			EmbedderStubs.answerFrom(modelEmbedder, embedderProps);
			engine.verifyModelProps();
		}
	}
}
