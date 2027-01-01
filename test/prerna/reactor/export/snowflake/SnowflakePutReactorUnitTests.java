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
package prerna.reactor.export.snowflake;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.om.Insight;
import prerna.rdf.engine.wrappers.RawRDBMSSelectWrapper;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.AssetUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * Tests the PUT statement that SnowflakePutReactor sends to Snowflake to upload
 * a file. The statement must hold every value, because the Snowflake driver
 * does not send bind parameters for a PUT.
 */
class SnowflakePutReactorUnitTests {

	private static final String DATABASE_ID = "snowflake-db";
	private static final List<Map<String, Object>> UPLOAD_RESULT = List.of(Map.of("status", "UPLOADED"));

	private Connection connection;
	private Statement statement;
	private IRDBMSEngine engine;
	private NounStore store;
	private String assetFolder;

	@TempDir
	Path folder;

	@BeforeEach
	void setUp() throws Exception {
		assetFolder = Files.createDirectories(folder.toRealPath().resolve("assets")).toString();
		statement = mock(Statement.class);
		connection = mock(Connection.class);
		when(connection.createStatement()).thenReturn(statement);
		engine = mock(IRDBMSEngine.class);
		when(engine.getDbType()).thenReturn(RdbmsTypeEnum.SNOWFLAKE);
		when(engine.getConnection()).thenReturn(connection);

		store = new NounStore("all");
		addInput(ReactorKeysEnum.DATABASE.getKey(), DATABASE_ID);
	}

	private void addInput(String key, String value) {
		store.makeGenRowStruct(key).addLiteral(value);
	}

	private void makeFile(String path) throws Exception {
		Path file = Path.of(assetFolder, path);
		Files.createDirectories(file.getParent());
		Files.writeString(file, "id,total");
	}

	private Object runReactor() {
		SnowflakePutReactor reactor = new SnowflakePutReactor();
		reactor.setInsight(mock(Insight.class));
		reactor.setNounStore(store);
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class,
						call -> "getDatabase".equals(call.getMethod().getName()) ? engine : call.callRealMethod());
				MockedStatic<RawRDBMSSelectWrapper> wrapper = mockStatic(RawRDBMSSelectWrapper.class);
				MockedStatic<QueryExecutionUtility> queries = mockStatic(QueryExecutionUtility.class)) {
			security.when(() -> SecurityEngineUtils.userCanEditEngine(any(), anyString())).thenReturn(true);
			assets.when(() -> AssetUtility.getRootFolderPath(any(), any(), anyBoolean())).thenReturn(assetFolder);
			wrapper.when(() -> RawRDBMSSelectWrapper.flushRsToWrapper(any()))
					.thenReturn(mock(RawRDBMSSelectWrapper.class));
			queries.when(() -> QueryExecutionUtility.flushWrapperToMap(any())).thenReturn(UPLOAD_RESULT);
			return reactor.execute().getValue();
		}
	}

	@Test
	void statementNamesTheFileTheStageAndTheDefaultOptions() throws Exception {
		makeFile("data/daily orders.csv");
		addInput(ReactorKeysEnum.FILE_PATH.getKey(), "data/daily orders.csv");
		addInput("userStage", "uploads");
		when(statement.getResultSet()).thenReturn(mock(ResultSet.class));

		Object result = runReactor();

		assertEquals(UPLOAD_RESULT, result);
		verify(statement).execute("PUT 'file://" + assetFolder
				+ "/data/daily orders.csv' @~uploads AUTO_COMPRESS = TRUE OVERWRITE = FALSE");
	}

	@Test
	void statementHoldsEveryOptionThatIsPassedIn() throws Exception {
		makeFile("orders.csv.gz");
		addInput(ReactorKeysEnum.FILE_PATH.getKey(), "orders.csv.gz");
		addInput("namedStage", "landing/orders");
		addInput("autoCompress", "false");
		addInput("sourceCompression", "gzip");
		addInput("parallel", "8");
		addInput("overwrite", "true");

		runReactor();

		verify(statement).execute("PUT 'file://" + assetFolder + "/orders.csv.gz' @landing/orders AUTO_COMPRESS = FALSE"
				+ " OVERWRITE = TRUE SOURCE_COMPRESSION = GZIP PARALLEL = 8");
	}

	@Test
	void fileWithASingleQuoteInItsPathIsRejected() throws Exception {
		makeFile("orders' @~other --.csv");
		addInput(ReactorKeysEnum.FILE_PATH.getKey(), "orders' @~other --.csv");
		addInput("userStage", "uploads");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, this::runReactor);

		assertTrue(refused.getMessage().contains("single quote"), refused.getMessage());

		verify(connection, never()).createStatement();
	}

	@Test
	void aFileThatDoesNotExistIsRejected() throws Exception {
		addInput(ReactorKeysEnum.FILE_PATH.getKey(), "missing.csv");
		addInput("userStage", "uploads");

		assertThrows(IllegalArgumentException.class, this::runReactor);

		verify(connection, never()).createStatement();
	}

	@Test
	void aWildcardUploadsTheMatchingFilesOfAFolder() throws Exception {
		makeFile("data/monday.csv");
		makeFile("data/tuesday.csv");
		addInput(ReactorKeysEnum.FILE_PATH.getKey(), "data/*.csv");
		addInput("userStage", "uploads");

		runReactor();

		verify(statement).execute(
				"PUT 'file://" + assetFolder + "/data/*.csv' @~uploads AUTO_COMPRESS = TRUE OVERWRITE = FALSE");
	}

	@ParameterizedTest
	@ValueSource(strings = { "../secret.csv", "reports/../../secret.csv", "link.csv", "*.csv" })
	void aFileOutsideTheSpaceIsNotUploaded(String path) throws Exception {
		Path secret = Files.writeString(folder.resolve("secret.csv"), "secret");
		Files.createSymbolicLink(Path.of(assetFolder, "link.csv"), secret);
		addInput(ReactorKeysEnum.FILE_PATH.getKey(), path);
		addInput("userStage", "uploads");

		assertThrows(IllegalArgumentException.class, this::runReactor);

		verify(connection, never()).createStatement();
	}
}
