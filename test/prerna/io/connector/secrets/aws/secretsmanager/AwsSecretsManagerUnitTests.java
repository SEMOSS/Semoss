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
package prerna.io.connector.secrets.aws.secretsmanager;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.storage.S3StorageEngine;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.io.connector.secrets.SecretsUtility;
import prerna.security.InsightCipher;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.MotoServer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.DescribeSecretResponse;

/**
 * The AWS Secrets Manager secret store, turned on through the server settings
 * and reading and writing a disposable moto server. Each test also looks at the
 * secret with an AWS client of its own, as an administrator would in the AWS
 * console.
 */
class AwsSecretsManagerUnitTests {

	private static final String DATABASE_PATH = "semoss/database";
	private static final String PROJECT_PATH = "semoss/project";
	private static final String BUCKET = "engine-files";
	private static final String KMS_KEY = "alias/semoss-secrets";

	@TempDir
	static Path baseFolder;

	private static MotoServer moto;
	private static SecretsManagerClient aws;
	private static ISecrets secrets;
	private static Properties savedCoreProp;

	@BeforeAll
	static void turnOnTheSecretStore() throws Exception {
		moto = MotoServer.start();
		var credentials = StaticCredentialsProvider
				.create(AwsBasicCredentials.create(MotoServer.ACCESS_KEY, MotoServer.SECRET_KEY));
		aws = SecretsManagerClient.builder().endpointOverride(moto.endpoint()).region(Region.of(MotoServer.REGION))
				.credentialsProvider(credentials).build();
		try (S3Client s3 = S3Client.builder().endpointOverride(moto.endpoint()).region(Region.of(MotoServer.REGION))
				.credentialsProvider(credentials).forcePathStyle(true).build()) {
			s3.createBucket(r -> r.bucket(BUCKET));
		}

		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, baseFolder.toString());
		settings.setProperty(Constants.SECRET_STORE_ENABLED, "true");
		settings.setProperty(Constants.SECRET_STORE_TYPE, ISecrets.AWS_SECRETS_MANAGER);
		settings.setProperty(ISecrets.SECRETS_DB_PATH, DATABASE_PATH);
		settings.setProperty(ISecrets.SECRETS_PROJECT_PATH, PROJECT_PATH);
		settings.setProperty("AWS_SECRETS_MANAGER_REGION", MotoServer.REGION);
		settings.setProperty("AWS_SECRETS_MANAGER_ENDPOINT", moto.endpoint().toString());
		settings.setProperty("AWS_SECRETS_MANAGER_ACCESS_KEY", MotoServer.ACCESS_KEY);
		settings.setProperty("AWS_SECRETS_MANAGER_SECRET_KEY", MotoServer.SECRET_KEY);
		settings.setProperty("AWS_SECRETS_MANAGER_KMS_KEY_ID", KMS_KEY);
		savedCoreProp = InternalUtility.getCoreProp();
		InternalUtility.setCoreProp(settings);
		forgetTheConnector();
		secrets = assertInstanceOf(AwsSecretsManagerUtil.class, SecretsFactory.getSecretConnector());
	}

	@AfterAll
	static void turnOffTheSecretStore() throws Exception {
		if (secrets != null) {
			forgetTheConnector();
			InternalUtility.setCoreProp(savedCoreProp);
		}
		if (aws != null) {
			aws.close();
		}
		if (moto != null) {
			moto.close();
		}
	}

	@Test
	void anEnginesSecretsAreReadBackAsTheyWereWritten() {
		String engineId = newId();
		Map<String, Object> written = Map.of("USERNAME", "sales_reader", "PASSWORD", "p\"a's\\s<w>&o=r\nd éλ",
				"HOSTNAME", "db.example.com");

		assertTrue(secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", written));

		assertEquals(written, secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
		assertEquals(DATABASE_PATH + "/" + engineId, describe(DATABASE_PATH + "/" + engineId).name());
	}

	@Test
	void writingAnEnginesSecretsAgainReplacesThem() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("USERNAME", "a", "PASSWORD", "b"));

		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("PASSWORD", "c"));

		assertEquals(Map.of("PASSWORD", "c"), secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
	}

	@Test
	void addingASecretKeepsTheOthers() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("USERNAME", "a"));

		assertTrue(secrets.appendEngineSecret(CATALOG_TYPE.DATABASE, engineId, "Sales", "PASSWORD", "b"));

		assertEquals(Map.of("USERNAME", "a", "PASSWORD", "b"),
				secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
	}

	@Test
	void anEngineWithoutSecretsHasNone() {
		assertEquals(Map.of(), secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, newId(), "Sales"));
	}

	@Test
	void aSecretThatIsNotJsonIsReadAsNone() {
		String engineId = newId();
		aws.createSecret(r -> r.name(DATABASE_PATH + "/" + engineId).secretString("not json"));

		assertEquals(Map.of(), secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
	}

	@Test
	void aCatalogTypeWithoutAPathIsNamedByItsIdAlone() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.MODEL, engineId, "Chat", Map.of("OPEN_AI_KEY", "k"));

		assertEquals(engineId, describe(engineId).name());
		assertEquals(Map.of("OPEN_AI_KEY", "k"), secrets.getEngineSecrets(CATALOG_TYPE.MODEL, engineId, "Chat"));
	}

	@Test
	void aNewSecretIsEncryptedWithTheConfiguredKey() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("PASSWORD", "b"));

		assertEquals(KMS_KEY, describe(DATABASE_PATH + "/" + engineId).kmsKeyId());
	}

	@Test
	void aDeletedEnginesSecretsAreGoneUntilTheyAreWrittenAgain() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("PASSWORD", "old"));

		assertTrue(secrets.deleteEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
		assertNotNull(describe(DATABASE_PATH + "/" + engineId).deletedDate());
		assertEquals(Map.of(), secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));

		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("PASSWORD", "new"));
		assertEquals(Map.of("PASSWORD", "new"), secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
	}

	@Test
	void deletingAnEngineWithoutSecretsSucceeds() {
		assertTrue(secrets.deleteEngineSecrets(CATALOG_TYPE.DATABASE, newId(), "Sales"));
	}

	@Test
	void anInsightsSecretsAreKeptUnderItsProject() {
		String projectId = newId();
		String insightId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.PROJECT, projectId, "App", Map.of("KEY", "project"));

		assertTrue(secrets.writeInsightSecret(projectId, "App", insightId, "KEY", "insight"));

		assertEquals(Map.of("KEY", "insight"), secrets.getInsightSecrets(projectId, "App", insightId));
		assertEquals(Map.of("KEY", "project"), secrets.getEngineSecrets(CATALOG_TYPE.PROJECT, projectId, "App"));
		assertEquals(PROJECT_PATH + "/" + projectId + "/" + insightId,
				describe(PROJECT_PATH + "/" + projectId + "/" + insightId).name());
	}

	@Test
	void anInsightCacheIsDecryptedWithItsStoredKey() throws Exception {
		String projectId = newId();
		String insightId = newId();
		byte[] cache = "the cached insight".getBytes(StandardCharsets.UTF_8);

		InsightCipher encrypt = SecretsUtility.generateCipherForInsight(projectId, "App", insightId);
		byte[] encrypted = encrypt.encryptToBytes(cache);
		InsightCipher decrypt = SecretsUtility.retrieveCipherForInsight(projectId, "App", insightId);

		assertArrayEquals(cache, decrypt.decryptFromBytes(encrypted));
	}

	/**
	 * A database whose smss names only the engine, with its connection in the
	 * secret store, as the platform saves a new database when the store is on.
	 */
	@Test
	void aDatabaseConnectsWithTheSettingsInItsSecret() throws Exception {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of(Constants.RDBMS_TYPE, "H2_DB",
				Constants.CONNECTION_URL, "jdbc:h2:mem:" + engineId, Constants.USERNAME, "sa", Constants.PASSWORD, ""));
		Properties smss = new Properties();
		smss.setProperty(Constants.ENGINE, engineId);
		smss.setProperty(Constants.ENGINE_ALIAS, "Sales");

		RDBMSNativeEngine engine = new RDBMSNativeEngine();
		try {
			engine.open(smss);
			assertTrue(engine.isConnected());
		} finally {
			engine.close();
		}
	}

	/**
	 * A storage engine reads its settings from the properties it is opened with, so
	 * the secret store's values have to be in those too.
	 */
	@Test
	void aStorageEngineOpenedWithPropertiesUsesTheSettingsInItsSecret() throws Exception {
		String engineId = newId();
		writeStorageSecret(engineId);
		Properties smss = new Properties();
		smss.setProperty(Constants.ENGINE, engineId);
		smss.setProperty(Constants.ENGINE_ALIAS, "Files");

		S3StorageEngine engine = new S3StorageEngine();
		engine.open(smss);

		assertStoresFiles(engine, engineId);
	}

	@Test
	void aStorageEngineLoadedFromItsSmssUsesTheSettingsInItsSecret() throws Exception {
		String engineId = newId();
		writeStorageSecret(engineId);

		S3StorageEngine engine = new S3StorageEngine();
		engine.open(writeSmss(engineId, "Files"));

		assertStoresFiles(engine, engineId);
		assertNull(engine.getOrigSmssProp().getProperty(S3StorageEngine.S3_SECRET_KEY));
	}

	/**
	 * A secret made by hand in the AWS console, with its keys in lower case and a
	 * number.
	 */
	@Test
	void aSecretsKeysMatchInAnyCaseAndItsNumbersAreText() throws Exception {
		String engineId = newId();
		aws.createSecret(r -> r.name(DATABASE_PATH + "/" + engineId)
				.secretString("{\"rdbms_type\":\"H2_DB\",\"connection_url\":\"jdbc:h2:mem:" + engineId
						+ "\",\"username\":\"sa\",\"password\":\"\",\"port\":5432}"));

		RDBMSNativeEngine engine = new RDBMSNativeEngine();
		try {
			engine.open(writeSmss(engineId, "Sales"));
			assertTrue(engine.isConnected());
			assertEquals("5432", engine.getSmssProp().getProperty("PORT"));
		} finally {
			engine.close();
		}
	}

	private static void writeStorageSecret(String engineId) {
		secrets.writeEngineSecrets(CATALOG_TYPE.STORAGE, engineId, "Files",
				Map.of(S3StorageEngine.S3_REGION_KEY, MotoServer.REGION, S3StorageEngine.S3_BUCKET_KEY, BUCKET,
						S3StorageEngine.S3_ACCESS_KEY, MotoServer.ACCESS_KEY, S3StorageEngine.S3_SECRET_KEY,
						MotoServer.SECRET_KEY, S3StorageEngine.S3_ENDPOINT_KEY, moto.endpoint().toString(),
						S3StorageEngine.S3_PATH_STYLE_ACCESS_KEY, "true"));
	}

	private static void assertStoresFiles(S3StorageEngine engine, String folder) throws Exception {
		Path file = Files.writeString(baseFolder.resolve(folder + ".txt"), "hello");
		try {
			engine.copyToStorage(file.toString(), folder, Map.of());
			assertEquals(List.of(folder + ".txt"), engine.list(folder));
		} finally {
			engine.close();
		}
	}

	/** Writes an smss that names the engine and nothing else. */
	private static String writeSmss(String engineId, String engineName) throws IOException {
		return Files
				.writeString(baseFolder.resolve(engineId + ".smss"),
						Constants.ENGINE + "\t" + engineId + "\n" + Constants.ENGINE_ALIAS + "\t" + engineName + "\n")
				.toString();
	}

	private static String newId() {
		return UUID.randomUUID().toString();
	}

	private static DescribeSecretResponse describe(String secretName) {
		return aws.describeSecret(r -> r.secretId(secretName));
	}

	/** Makes the next use of the secret store connect with the current settings. */
	private static void forgetTheConnector() throws ReflectiveOperationException {
		Field instance = AwsSecretsManagerUtil.class.getDeclaredField("instance");
		instance.setAccessible(true);
		instance.set(null, null);
	}
}
