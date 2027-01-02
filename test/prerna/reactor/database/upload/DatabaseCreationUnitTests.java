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
package prerna.reactor.database.upload;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.io.graphml.GraphMLIo;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.SmssFileSettingsGuard;
import prerna.masterdatabase.DeleteFromMasterDB;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.reactor.database.upload.gremlin.external.CreateExternalGraphDatabaseReactor;
import prerna.reactor.database.upload.gremlin.file.TinkerCsvUploadReactor;
import prerna.reactor.database.upload.rdbms.csv.RdbmsCsvUploadReactor;
import prerna.reactor.database.upload.rdbms.csv.RdbmsUploadTableDataReactor;
import prerna.reactor.database.upload.rdbms.excel.RdbmsLoaderSheetUploadReactor;
import prerna.reactor.database.upload.rdbms.external.ExternalJdbcSchemaReactor;
import prerna.reactor.database.upload.rdbms.external.RdbmsExternalUploadReactor;
import prerna.reactor.database.upload.rdbms.internal.CreateEmptyRdbmsDatabaseReactor;
import prerna.reactor.database.upload.rdbms.internal.CreateNewRdbmsInternalDatabaseReactor;
import prerna.reactor.database.upload.rdf.RdfCsvUploadReactor;
import prerna.reactor.database.upload.rdf.RdfLoaderSheetUploadReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.DIHelperTestUtils;
import prerna.util.InternalUtility;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.H2FileCheck;

/**
 * Creates a database with each reactor that makes one, in a base folder of the
 * test, and looks at what is there when it worked, and when its push to cloud
 * storage failed, which is the last step. The databases and their files are
 * real. The security database, the local master and cloud storage are mocked.
 */
class DatabaseCreationUnitTests {

	private static final Logger classLogger = LogManager.getLogger(DatabaseCreationUnitTests.class);
	private static final String SEMOSS_URI = "http://semoss.org/ontologies";

	@TempDir
	private Path directory;

	private final List<AutoCloseable> mocks = new ArrayList<>();
	private final User user = mock(User.class);
	private MockedStatic<SecurityEngineUtils> engines;
	private MockedStatic<ClusterUtil> cluster;
	private MockedConstruction<DeleteFromMasterDB> localMaster;
	private Path databases;
	private Path insightFolder;

	static Stream<AbstractReactor> createReactors() {
		return Stream.of(
				reactor(new CreateEmptyRdbmsDatabaseReactor(), Map.of(UploadInputUtility.CATALOG_NAME, "Sales")),
				reactor(new CreateNewRdbmsInternalDatabaseReactor(),
						Map.of(UploadInputUtility.CATALOG_NAME, "Sales", ReactorKeysEnum.CONNECTION_DETAILS.getKey(),
								h2(AbstractSqlQueryUtil.DATABASE, "sales"), UploadInputUtility.METAMODEL_ADDITIONS,
								Map.of("ORDERS", Map.of("PRICE", "DOUBLE")))),
				externalReactor(),
				reactor(new RdbmsUploadTableDataReactor(),
						Map.of(UploadInputUtility.DATABASE, "Sales", UploadInputUtility.FILE_PATH, "orders.csv")),
				csvReactor(new RdbmsCsvUploadReactor()), csvReactor(new TinkerCsvUploadReactor()),
				csvReactor(new RdfCsvUploadReactor()), loaderSheetReactor(new RdbmsLoaderSheetUploadReactor()),
				loaderSheetReactor(new RdfLoaderSheetUploadReactor()), graphReactor());
	}

	@BeforeEach
	void aServerAndFilesInTheInsight() throws Exception {
		this.databases = Files.createDirectories(this.directory.resolve("server/db"));
		this.insightFolder = Files.createDirectory(this.directory.resolve("insight"));
		Files.writeString(this.insightFolder.resolve("orders.csv"), "PRODUCT,PRICE\nchair,2.5\ntable,10.5\n");
		try (Connection connection = DriverManager.getConnection("jdbc:h2:" + this.insightFolder.resolve("uploaded"),
				"sa", ""); Statement statement = connection.createStatement()) {
			statement.execute("CREATE TABLE ORDERS (ID INT, PRICE DOUBLE PRECISION)");
		}
		try (Workbook workbook = new XSSFWorkbook();
				OutputStream file = Files.newOutputStream(this.insightFolder.resolve("orders.xlsx"))) {
			addSheet(workbook, "Loader", List.of("Sheet", "Type"), List.of("Products", "Usual"));
			addSheet(workbook, "Products", List.of("Node", "PRODUCT", "PRICE"), List.of("", "chair", 2.5),
					List.of("", "table", 10.5));
			workbook.write(file);
		}
		try (TinkerGraph graph = TinkerGraph.open()) {
			graph.addVertex(T.label, "person", "name", "Ada");
			graph.io(GraphMLIo.build()).writeGraph(this.insightFolder.resolve("people.xml").toString());
		}

		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, this.directory.resolve("server").toString());
		settings.setProperty(Constants.SEMOSS_URI, SEMOSS_URI);
		this.mocks.add(DIHelperTestUtils.useOwnHelper(settings));

		when(this.user.getLogins()).thenReturn(List.of());
		keep(mockStatic(AbstractSecurityUtils.class)).when(() -> AbstractSecurityUtils.containsEngineId(anyString()))
				.thenReturn(true);
		this.engines = keep(mockStatic(SecurityEngineUtils.class));
		this.engines.when(() -> SecurityEngineUtils.getUserEngineList(any(), anyString(), any()))
				.thenReturn(List.of(Map.of("engine_name", "Sales")));
		this.cluster = keep(mockStatic(ClusterUtil.class));
		keep(mockStatic(SmssFileSettingsGuard.class));
		keep(mockStatic(H2FileCheck.class));
		this.localMaster = mockConstruction(DeleteFromMasterDB.class);
		this.mocks.add(this.localMaster);
		keep(mockStatic(InternalUtility.class, CALLS_REAL_METHODS))
				.when(() -> InternalUtility.synchronizeEngineMetadata(anyString())).thenAnswer(call -> null);
		keep(mockStatic(UploadInputUtility.class, CALLS_REAL_METHODS))
				.when(() -> UploadInputUtility.getFilePath(any(Insight.class), anyString(), any(), anyBoolean()))
				.thenAnswer(call -> this.insightFolder.resolve(call.getArgument(1, String.class)).toString());
	}

	@AfterEach
	void closeMocks() throws Exception {
		for (AutoCloseable mock : this.mocks.reversed()) {
			mock.close();
		}
	}

	@ParameterizedTest
	@MethodSource("createReactors")
	void aNewDatabaseIsOpenOwnedByTheUserAndInCloudStorage(AbstractReactor reactor) throws Exception {
		NounMetadata result = execute(reactor);

		assertEquals(Map.of("engine_name", "Sales"), result.getValue());
		String id = pushedId();
		this.engines.verify(() -> SecurityEngineUtils.addEngine(id, false, this.user));
		this.engines.verify(() -> SecurityEngineUtils.addEngineOwner(this.user, id));
		this.engines.verify(() -> SecurityEngineUtils.deleteEngine(any(), anyString()), never());
		assertEquals(List.of("Sales__" + id, "Sales__" + id + ".smss"), databaseFiles());
		assertEquals(this.databases.resolve("Sales__" + id + ".smss").toString(),
				InternalUtility.getEngineSmssPath(id));
		IEngine database = InternalUtility.getLoadedEngine(id);
		assertNotNull(database);
		database.close();
	}

	@ParameterizedTest
	@MethodSource("createReactors")
	void nothingIsLeftOfADatabaseThatCannotBePushed(AbstractReactor reactor) throws IOException {
		failPushes();

		SemossPixelException failure = assertThrows(SemossPixelException.class, () -> execute(reactor));

		assertEquals("Cloud storage is not available", failure.getMessage());
		String id = pushedId();
		assertEquals(List.of(), databaseFiles());
		assertNull(InternalUtility.getLoadedEngine(id));
		assertNull(InternalUtility.getEngineSmssPath(id));
		this.cluster.verify(() -> ClusterUtil.deleteEngine(id, IEngine.CATALOG_TYPE.DATABASE));
		this.engines.verify(() -> SecurityEngineUtils.deleteEngine(this.user, id));
		assertEquals(1, this.localMaster.constructed().size());
		verify(this.localMaster.constructed().get(0)).deleteEngineRDBMS(id);
	}

	@Test
	void anUploadedDatabaseFileLeavesTheInsightOnceTheDatabaseIsMade() throws Exception {
		Path uploaded = this.insightFolder.resolve("uploaded.mv.db");

		failPushes();
		assertThrows(SemossPixelException.class, () -> execute(externalReactor()));
		assertTrue(Files.exists(uploaded));

		this.cluster.when(() -> ClusterUtil.pushEngine(anyString())).thenAnswer(call -> null);
		execute(externalReactor());
		assertFalse(Files.exists(uploaded));
	}

	@Test
	void aGraphDatabaseHasTheTablesOfItsMetamodel() throws Exception {
		execute(graphReactor());

		IDatabaseEngine database = (IDatabaseEngine) InternalUtility.getLoadedEngine(pushedId());
		assertEquals(List.of("person"), database.getPixelConcepts());
		database.close();
	}

	@Test
	void nothingIsLeftOfADatabaseWhoseFileCannotBeLoaded() throws IOException {
		keep(mockStatic(UploadUtilities.class, CALLS_REAL_METHODS))
				.when(() -> UploadUtilities.getHeadersAndTypes(any(), any(), any())).thenAnswer(call -> {
					throw new IOException("The file cannot be read");
				});

		SemossPixelException failure = assertThrows(SemossPixelException.class,
				() -> execute(csvReactor(new RdbmsCsvUploadReactor())));

		assertEquals("The file cannot be read", failure.getMessage());
		assertEquals(List.of(), databaseFiles());
		this.cluster.verify(() -> ClusterUtil.pushEngine(anyString()), never());
	}

	@Test
	void aFailedUploadIntoADatabaseLeavesItsMetadataFreeForOthers() throws Exception {
		execute(reactor(new RdbmsUploadTableDataReactor(),
				Map.of(UploadInputUtility.DATABASE, "Sales", UploadInputUtility.FILE_PATH, "orders.csv")));
		String id = pushedId();
		Files.writeString(this.insightFolder.resolve("customers.csv"), "CUSTOMER\nAda\n");
		this.engines.when(() -> SecurityEngineUtils.userCanEditEngine(this.user, id)).thenReturn(true);
		keep(mockStatic(MasterDatabaseUtility.class));
		keep(mockStatic(UploadUtilities.class, CALLS_REAL_METHODS))
				.when(() -> UploadUtilities.insertFlatOwlMetadata(any(), anyString(), any(), any(), any()))
				.thenThrow(new IllegalStateException("The descriptions cannot be saved"));

		SemossPixelException failure = assertThrows(SemossPixelException.class,
				() -> execute(reactor(new RdbmsUploadTableDataReactor(), Map.of(UploadInputUtility.DATABASE, id,
						UploadInputUtility.FILE_PATH, "customers.csv", UploadInputUtility.ADD_TO_EXISTING, true))));

		assertEquals("The descriptions cannot be saved", failure.getMessage());
		IDatabaseEngine database = (IDatabaseEngine) InternalUtility.getLoadedEngine(id);
		assertAnotherThreadCanWriteMetadata(database);
		database.close();
	}

	@Test
	void aColumnWithoutATypeIsRefusedAndLeavesTheMetadataFreeForOthers() throws Exception {
		execute(reactor(new CreateEmptyRdbmsDatabaseReactor(), Map.of(UploadInputUtility.CATALOG_NAME, "Sales")));
		IRDBMSEngine database = (IRDBMSEngine) InternalUtility.getLoadedEngine(pushedId());
		Map<String, String> columns = new HashMap<>();
		columns.put("PRICE", null);

		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> AbstractSqlQueryUtil.performDatabaseAdditions(database, Map.of("ORDERS", columns), classLogger));

		assertEquals("Column PRICE of table ORDERS needs a type", failure.getMessage());
		assertAnotherThreadCanWriteMetadata(database);
		database.close();
	}

	@Test
	void aConnectionFromAPoolIsGivenBackOnceTheTablesAreChecked() throws Exception {
		Connection connection = mock(Connection.class);
		IRDBMSEngine database = mock(IRDBMSEngine.class);
		when(database.getQueryUtil()).thenReturn(mock(AbstractSqlQueryUtil.class));
		when(database.isConnectionPooling()).thenReturn(true);
		when(database.getConnection()).thenReturn(connection);
		Map<String, String> columns = new HashMap<>();
		columns.put("PRICE", null);

		assertThrows(IllegalArgumentException.class,
				() -> AbstractSqlQueryUtil.performDatabaseAdditions(database, Map.of("ORDERS", columns), classLogger));
		verify(connection, times(1)).close();

		assertThrows(IllegalArgumentException.class, () -> AbstractSqlQueryUtil.performDatabaseDeletions(database,
				Map.of("ORDERS", List.of()), classLogger));
		verify(connection, times(2)).close();
	}

	@Test
	void aLoaderSheetIsNotAddedToAnExistingDatabase() {
		assertThrows(UnsupportedOperationException.class,
				() -> new RdbmsLoaderSheetUploadReactor().addToExistingDatabase("orders.xlsx"));
	}

	private static AbstractReactor csvReactor(AbstractReactor reactor) {
		return reactor(reactor, Map.of(UploadInputUtility.DATABASE, "Sales", UploadInputUtility.FILE_PATH, "orders.csv",
				UploadInputUtility.CUSTOM_BASE_URI, SEMOSS_URI, UploadInputUtility.DATA_TYPE_MAP,
				Map.of("PRODUCT", "STRING", "PRICE", "DOUBLE"), UploadInputUtility.METAMODEL, new HashMap<>(Map
						.of(Constants.NODE_PROP, Map.of("PRODUCT", List.of("PRICE")), Constants.RELATION, List.of()))));
	}

	private static AbstractReactor loaderSheetReactor(AbstractReactor reactor) {
		return reactor(reactor, Map.of(UploadInputUtility.DATABASE, "Sales", UploadInputUtility.FILE_PATH,
				"orders.xlsx", UploadInputUtility.CUSTOM_BASE_URI, SEMOSS_URI));
	}

	private static AbstractReactor externalReactor() {
		return reactor(new RdbmsExternalUploadReactor(),
				Map.of(UploadInputUtility.DATABASE, "Sales", ReactorKeysEnum.CONNECTION_DETAILS.getKey(),
						h2(AbstractSqlQueryUtil.HOSTNAME, "uploaded.mv.db"), UploadInputUtility.METAMODEL,
						Map.of(ExternalJdbcSchemaReactor.TABLES_KEY, Map.of("ORDERS.ID", List.of("ID", "PRICE")),
								ExternalJdbcSchemaReactor.RELATIONS_KEY, List.of())));
	}

	private static AbstractReactor graphReactor() {
		return reactor(new CreateExternalGraphDatabaseReactor(),
				Map.of(ReactorKeysEnum.DATABASE.getKey(), "Sales", ReactorKeysEnum.FILE_PATH.getKey(), "people.xml",
						ReactorKeysEnum.GRAPH_NAME_ID.getKey(), "name", ReactorKeysEnum.USE_LABEL.getKey(), true,
						ReactorKeysEnum.GRAPH_METAMODEL.getKey(),
						Map.of("nodes", Map.of("person", Map.of("name", "STRING")))));
	}

	/** Gives a reactor its inputs, each under its key. */
	private static AbstractReactor reactor(AbstractReactor reactor, Map<String, Object> inputs) {
		inputs.forEach((key, value) -> {
			PixelDataType type = value instanceof Map ? PixelDataType.MAP
					: value instanceof Boolean ? PixelDataType.BOOLEAN : PixelDataType.CONST_STRING;
			reactor.getNounStore().makeGenRowStruct(key).add(new NounMetadata(value, type));
		});
		return reactor;
	}

	/** The connection details of an H2 file, which the reactors change. */
	private static Map<String, Object> h2(String key, String value) {
		return new HashMap<>(
				Map.of(AbstractSqlQueryUtil.DRIVER_NAME, "H2_DB", key, value, AbstractSqlQueryUtil.FORCE_FILE, true,
						AbstractSqlQueryUtil.USERNAME, "sa", AbstractSqlQueryUtil.PASSWORD, ""));
	}

	/** Adds a sheet with the given rows, of texts and numbers. */
	private static void addSheet(Workbook workbook, String name, List<?>... rows) {
		Sheet sheet = workbook.createSheet(name);
		for (List<?> values : rows) {
			Row row = sheet.createRow(sheet.getPhysicalNumberOfRows());
			for (Object value : values) {
				int column = Math.max(row.getLastCellNum(), 0);
				if (value instanceof Number number) {
					row.createCell(column).setCellValue(number.doubleValue());
				} else {
					row.createCell(column).setCellValue(value.toString());
				}
			}
		}
	}

	/** The check runs in its own thread, which stops waiting after the timeout. */
	private static void assertAnotherThreadCanWriteMetadata(IDatabaseEngine database) {
		assertTimeoutPreemptively(Duration.ofSeconds(5), () -> database.getOWLEngineFactory().getWriteOWL().close());
	}

	private NounMetadata execute(AbstractReactor reactor) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(this.user);
		reactor.setInsight(insight);
		return reactor.execute();
	}

	private void failPushes() {
		this.cluster.when(() -> ClusterUtil.pushEngine(anyString()))
				.thenThrow(new SemossPixelException("Cloud storage is not available"));
	}

	/** The id of the last database that was pushed to cloud storage. */
	private String pushedId() {
		ArgumentCaptor<String> id = ArgumentCaptor.captor();
		this.cluster.verify(() -> ClusterUtil.pushEngine(id.capture()));
		return id.getValue();
	}

	/** The names of the files and folders in the folder of all databases. */
	private List<String> databaseFiles() throws IOException {
		try (Stream<Path> files = Files.list(this.databases)) {
			return files.map(file -> file.getFileName().toString()).sorted().toList();
		}
	}

	private <T> MockedStatic<T> keep(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}
}
