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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.storage.S3StorageEngine;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.masterdatabase.DeleteFromMasterDB;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * Tests the rules {@link UploadUtilities} applies to the name and the details
 * of a new engine, where the settings of the engine are written, and what the
 * clean up of a failed creation deletes.
 */
class UploadUtilitiesUnitTests {

	private static final String ENGINE_ID = "engine-1";
	private static final User USER = mock(User.class);

	@TempDir
	private Path directory;

	@Test
	void catalogNameIsDroppedFromEngineDetailsInAnyCase() {
		Map<String, Object> details = new HashMap<>();
		details.put(UploadUtilities.CATALOG_NAME_KEY, "My PII Filter");
		details.put("catalog_name", "My PII Filter");
		details.put("MODEL_NAME", "urchade/gliner_multi-v2.1");
		details.put("GUARDRAIL_TYPE", "EMBEDDED_GLINER");

		UploadUtilities.removeReservedDetails(details);

		assertEquals(Map.of("MODEL_NAME", "urchade/gliner_multi-v2.1", "GUARDRAIL_TYPE", "EMBEDDED_GLINER"), details);
	}

	@Test
	void theIdNameAndClassOfAnEngineAreDroppedFromItsDetailsInAnyCase() {
		Map<String, Object> details = new HashMap<>();
		details.put("ENGINE", "engine-2");
		details.put("engine_alias", "Other");
		details.put("Engine_Type", "prerna.engine.impl.storage.LocalFileSystemStorageEngine");
		details.put("S3_BUCKET", "bucket");

		UploadUtilities.removeReservedDetails(details);

		assertEquals(Map.of("S3_BUCKET", "bucket"), details);
	}

	@Test
	void engineDetailsWithoutACatalogNameAreUnchanged() {
		Map<String, Object> details = new HashMap<>();
		details.put("NAME", "My Bucket");
		details.put("S3_BUCKET", "bucket");

		UploadUtilities.removeReservedDetails(details);

		assertEquals(Map.of("NAME", "My Bucket", "S3_BUCKET", "bucket"), details);
	}

	@ParameterizedTest
	@ValueSource(strings = { "Sales.v2", "2024 Sales", "Sales (copy)", "_Sales", "Sales/Data" })
	void aNewDatabaseNameFollowsTheRuleEveryNewEngineNameFollows(String name) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.DATABASE, null, name, "engine-1"));

		assertEquals("Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.",
				refusal.getMessage());
	}

	@Test
	void theSettingsOfAnEngineGoInTheSecretStoreAndTheDefaultsInTheFile() throws IOException {
		ISecrets secretStore = mock(ISecrets.class);
		when(secretStore.writeEngineSecrets(any(), anyString(), anyString(), anyMap())).thenReturn(true);

		Properties file;
		try (MockedStatic<SecretsFactory> secrets = serverWith(secretStore);
				MockedStatic<EngineUtility> folders = engineFolders()) {
			file = Utility.loadProperties(UploadUtilities.createTemporaryStorageSmss(ENGINE_ID, "Sales",
					S3StorageEngine.class.getName(), new HashMap<>(Map.of("S3_BUCKET", "bucket"))).getPath());
		}

		verify(secretStore).writeEngineSecrets(IEngine.CATALOG_TYPE.STORAGE, ENGINE_ID, "Sales",
				Map.of("S3_BUCKET", "bucket", Constants.ENGINE, ENGINE_ID, Constants.ENGINE_ALIAS, "Sales",
						Constants.ENGINE_TYPE, S3StorageEngine.class.getName()));
		assertFalse(file.containsKey("S3_BUCKET"));
		assertEquals("pipeline.json", file.getProperty(IEngine.PIPELINE));
		assertEquals("false", file.getProperty(Constants.MCP_ENABLED));
	}

	@Test
	void settingsThatTheSecretStoreDoesNotSaveAreAnError() {
		try (MockedStatic<SecretsFactory> secrets = serverWith(mock(ISecrets.class));
				MockedStatic<EngineUtility> folders = engineFolders()) {
			assertThrows(IOException.class, () -> UploadUtilities.createTemporaryStorageSmss(ENGINE_ID, "Sales",
					S3StorageEngine.class.getName(), new HashMap<>(Map.of("S3_BUCKET", "bucket"))));
		}
	}

	@Test
	void theSecretStoreHoldsTheClassOfARelationalDatabase() throws IOException {
		ISecrets secretStore = mock(ISecrets.class);
		when(secretStore.writeEngineSecrets(any(), anyString(), anyString(), anyMap())).thenReturn(true);

		try (MockedStatic<SecretsFactory> secrets = serverWith(secretStore);
				MockedStatic<EngineUtility> folders = engineFolders()) {
			UploadUtilities.createTemporaryExternalRdbmsSmss(ENGINE_ID, "Sales", new File("Sales_OWL.OWL"),
					RDBMSNativeEngine.class.getName(), RdbmsTypeEnum.POSTGRES, "jdbc:postgresql://host/sales",
					new HashMap<>(), Map.of());
		}

		ArgumentCaptor<Map<String, Object>> settings = ArgumentCaptor.captor();
		verify(secretStore).writeEngineSecrets(eq(IEngine.CATALOG_TYPE.DATABASE), eq(ENGINE_ID), eq("Sales"),
				settings.capture());
		assertEquals(RDBMSNativeEngine.class.getName(), settings.getValue().get(Constants.ENGINE_TYPE));
	}

	@Test
	void theSecretsOfAnEngineThatNeverOpenedAreDeletedUnderTheNameOfItsFolder() throws IOException {
		ISecrets secretStore = mock(ISecrets.class);
		// an engine that was not opened has no name yet
		IEngine engine = engine(IEngine.CATALOG_TYPE.STORAGE);
		File engineFolder = Files.createDirectory(this.directory.resolve("Sales Files__" + ENGINE_ID)).toFile();

		try (MockedStatic<SecretsFactory> secrets = serverWith(secretStore)) {
			UploadUtilities.cleanUpCreateNewError(USER, engine, ENGINE_ID, null, null, engineFolder);
		}

		verify(secretStore).deleteEngineSecrets(IEngine.CATALOG_TYPE.STORAGE, ENGINE_ID, "Sales Files");
		assertFalse(engineFolder.exists());
	}

	@Test
	void theFilesOfAnEngineThatCannotBeClosedAreDeleted() throws IOException {
		IEngine engine = mock(IEngine.class);
		doThrow(new IOException("The connection is gone")).when(engine).close();
		File smss = Files.createFile(this.directory.resolve("Sales__engine-1.smss")).toFile();

		try (MockedStatic<SecretsFactory> secrets = serverWith(null)) {
			UploadUtilities.cleanUpCreateNewError(USER, engine, ENGINE_ID, null, smss, null);
		}

		assertFalse(smss.exists());
	}

	@Test
	void anEngineThatIsNotInTheSecurityDatabaseIsNotDeletedThereOrFromCloudStorage() {
		IEngine engine = engine(IEngine.CATALOG_TYPE.STORAGE);

		try (MockedStatic<SecretsFactory> secrets = serverWith(null);
				MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
				MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
				MockedStatic<ClusterUtil> cluster = mockStatic(ClusterUtil.class)) {
			UploadUtilities.cleanUpCreateNewError(USER, engine, ENGINE_ID, null, null, null);

			engines.verify(() -> SecurityEngineUtils.deleteEngine(any(), anyString()), never());
			cluster.verify(() -> ClusterUtil.deleteEngine(anyString(), any()), never());
		}
	}

	@Test
	void theMetadataOfAModelThatCouldNotBeOpenedIsDeleted() {
		IEngine engine = engine(IEngine.CATALOG_TYPE.MODEL);

		try (MockedStatic<SecretsFactory> secrets = serverWith(null);
				MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
				MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
				MockedStatic<SecurityModelMetadataUtils> metadata = mockStatic(SecurityModelMetadataUtils.class)) {
			// a model is only in the security database once it is open
			security.when(() -> AbstractSecurityUtils.containsEngineId(ENGINE_ID)).thenReturn(false);

			UploadUtilities.cleanUpCreateNewError(USER, engine, ENGINE_ID, null, null, null);

			metadata.verify(() -> SecurityModelMetadataUtils.deleteModelMetadata(ENGINE_ID));
			engines.verify(() -> SecurityEngineUtils.deleteEngine(any(), anyString()), never());
		}
	}

	@Test
	void theRowsOfAnEngineAreDeletedWhenCloudStorageIsNotAvailable() {
		IEngine engine = engine(IEngine.CATALOG_TYPE.DATABASE);

		try (MockedStatic<SecretsFactory> secrets = serverWith(null);
				MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
				MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
				MockedStatic<ClusterUtil> cluster = mockStatic(ClusterUtil.class);
				MockedConstruction<DeleteFromMasterDB> localMaster = mockConstruction(DeleteFromMasterDB.class)) {
			security.when(() -> AbstractSecurityUtils.containsEngineId(ENGINE_ID)).thenReturn(true);
			cluster.when(() -> ClusterUtil.deleteEngine(ENGINE_ID, IEngine.CATALOG_TYPE.DATABASE))
					.thenThrow(new IllegalStateException("Cloud storage is not available"));

			UploadUtilities.cleanUpCreateNewError(USER, engine, ENGINE_ID, null, null, null);

			engines.verify(() -> SecurityEngineUtils.deleteEngine(USER, ENGINE_ID));
			verify(localMaster.constructed().get(0)).deleteEngineRDBMS(ENGINE_ID);
		}
	}

	@Test
	void anEngineThatWasOpenedAgainDuringItsPushIsClosed() throws IOException {
		IEngine engine = engine(IEngine.CATALOG_TYPE.STORAGE);
		IEngine reopened = engine(IEngine.CATALOG_TYPE.STORAGE);

		try (MockedStatic<SecretsFactory> secrets = serverWith(null);
				MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
				MockedStatic<InternalUtility> registry = mockStatic(InternalUtility.class)) {
			registry.when(() -> InternalUtility.getLoadedEngine(ENGINE_ID)).thenReturn(reopened);

			UploadUtilities.cleanUpCreateNewError(USER, engine, ENGINE_ID, null, null, null);
		}

		verify(engine).close();
		verify(reopened).close();
	}

	private static IEngine engine(IEngine.CATALOG_TYPE type) {
		IEngine engine = mock(IEngine.class);
		when(engine.getCatalogType()).thenReturn(type);
		return engine;
	}

	/** Gives the server a secret store, or none for null. */
	private static MockedStatic<SecretsFactory> serverWith(ISecrets secretStore) {
		MockedStatic<SecretsFactory> secrets = mockStatic(SecretsFactory.class);
		secrets.when(SecretsFactory::getSecretConnector).thenReturn(secretStore);
		return secrets;
	}

	/** Puts the folders and smss files of every engine in the test's folder. */
	private MockedStatic<EngineUtility> engineFolders() {
		MockedStatic<EngineUtility> folders = mockStatic(EngineUtility.class, CALLS_REAL_METHODS);
		folders.when(() -> EngineUtility.getLocalEngineBaseDirectory(any(IEngine.CATALOG_TYPE.class)))
				.thenReturn(this.directory.toString());
		return folders;
	}

}
