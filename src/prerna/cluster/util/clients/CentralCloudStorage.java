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
package prerna.cluster.util.clients;

import java.io.File;
import java.io.FilenameFilter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.UserAssetUtils;
import prerna.cluster.sync.impl.ClusterSynchronizerFactory;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.engine.impl.storage.AbstractStorageEngine;
import prerna.engine.impl.storage.AzureBlobStorageEngine;
import prerna.engine.impl.storage.GoogleCloudStorageEngine;
import prerna.engine.impl.storage.LocalFileSystemStorageEngine;
import prerna.engine.impl.storage.MinioStorageEngine;
import prerna.engine.impl.storage.S3StorageEngine;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineSyncUtility;
import prerna.util.EngineUtility;
import prerna.util.ProjectSyncUtility;
import prerna.util.UploadUtilities;
import prerna.util.InternalUtility;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;

public final class CentralCloudStorage implements ICloudClient {

	private static final Logger classLogger = LogManager.getLogger(CentralCloudStorage.class);

	public static final String DATABASE_BLOB = "semoss-db";
	public static final String STORAGE_BLOB = "semoss-storage";
	public static final String MODEL_BLOB = "semoss-model";
	public static final String VECTOR_BLOB = "semoss-vector";
	public static final String FUNCTION_BLOB = "semoss-function";
	public static final String GUARDRAIL_BLOB = "semoss-guardrail";
	public static final String VENV_BLOB = "semoss-venv";
	public static final String PROJECT_BLOB = "semoss-project";
	public static final String USER_BLOB = "semoss-user";
	public static final String ROOM_BLOB = "semoss-room";

	// images
	public static final String DB_IMAGES_BLOB = "semoss-dbimagecontainer";
	public static final String STORAGE_IMAGES_BLOB = "semoss-storageimagecontainer";
	public static final String MODEL_IMAGES_BLOB = "semoss-modelimagecontainer";
	public static final String VECTOR_IMAGES_BLOB = "semoss-vectorimagecontainer";
	public static final String FUNCTION_IMAGES_BLOB = "semoss-functionimagecontainer";
	public static final String GUARDRAIL_IMAGES_BLOB = "semoss-guardrailimagecontainer";
	public static final String VENV_IMAGES_BLOB = "semoss-venvimagecontainer";
	public static final String PROJECT_IMAGES_BLOB = "semoss-projectimagecontainer";

	private static volatile CentralCloudStorage instance = null;
	private static volatile AbstractStorageEngine centralStorageEngine = null;

	private static final String FILE_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();
	public static final String SMSS_POSTFIX = "-smss";

	// the user asset projects whose last pull to this node failed. Changed only
	// while the project's lock is held
	private static final Set<String> failedUserAssetPulls = ConcurrentHashMap.newKeySet();

	// these can change based on the cloud client type
	private static String DB_CONTAINER_PREFIX = "/" + DATABASE_BLOB + "/";
	private static String STORAGE_CONTAINER_PREFIX = "/" + STORAGE_BLOB + "/";
	private static String MODEL_CONTAINER_PREFIX = "/" + MODEL_BLOB + "/";
	private static String VECTOR_CONTAINER_PREFIX = "/" + VECTOR_BLOB + "/";
	private static String FUNCTION_CONTAINER_PREFIX = "/" + FUNCTION_BLOB + "/";
	private static String GUARDRAIL_CONTAINER_PREFIX = "/" + GUARDRAIL_BLOB + "/";
	private static String VENV_CONTAINER_PREFIX = "/" + VENV_BLOB + "/";
	private static String PROJECT_CONTAINER_PREFIX = "/" + PROJECT_BLOB + "/";
	private static String USER_CONTAINER_PREFIX = "/" + USER_BLOB + "/";
	private static String ROOM_CONTAINER_PREFIX = "/" + ROOM_BLOB + "/";

	/**
	 * 
	 * @throws Exception
	 */
	private CentralCloudStorage() throws Exception {
		buildStorageEngine();
	}

	public static CentralCloudStorage getInstance() throws Exception {
		if (instance != null) {
			return instance;
		}

		if (instance == null) {
			synchronized (CentralCloudStorage.class) {
				if (instance != null) {
					return instance;
				}

				String baseFolder = Utility.getBaseFolder().replace("\\", "/");
				if (!baseFolder.endsWith("/")) {
					baseFolder += "/";
				}
				instance = new CentralCloudStorage();

				// instantiate the sync
				if (ClusterSynchronizerFactory.IS_CLUSTER_SYNC_SETUP) {
					classLogger.info("Cluster synchronization is enabled - initializing the cluster synchronizer");
					ClusterSynchronizerFactory.getClusterSynchronizer();
					classLogger.info("Cluster synchronizer initialized");
				} else {
					classLogger.info("Cluster synchronization is not enabled - skipping cluster synchronizer setup");
				}
			}
		}

		return instance;
	}

	private static synchronized void buildStorageEngine() throws Exception {
		Properties props = new Properties();
		AppCloudClientProperties clientProps = AppCloudClientProperties.build();

		propertiesMigratePut(props, AbstractStorageEngine.TRANSFER_LIMIT_KEY, clientProps,
				AbstractStorageEngine.TRANSFER_LIMIT_KEY);

		if (ClusterUtil.STORAGE_PROVIDER == null || ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("AZURE")) {

			centralStorageEngine = new AzureBlobStorageEngine();
			propertiesMigratePut(props, AzureBlobStorageEngine.AZ_CONN_STRING, clientProps,
					AbstractClientBuilder.AZ_CONN_STRING);
			propertiesMigratePut(props, AzureBlobStorageEngine.AZ_ACCOUNT_NAME, clientProps,
					AbstractClientBuilder.AZ_NAME);
			// account name plus this key is turned into a connection string on open
			propertiesMigratePut(props, prerna.engine.impl.storage.RCloneAzureBlobStorageEngine.AZ_PRIMARY_KEY,
					clientProps, AbstractClientBuilder.AZ_KEY);
			propertiesMigratePut(props, AzureBlobStorageEngine.AZ_SAS_URL, clientProps, AbstractClientBuilder.SAS_URL);
			propertiesMigratePut(props, AzureBlobStorageEngine.AZ_USE_MSI, clientProps,
					AzureBlobStorageEngine.AZ_USE_MSI);

			// we have a different structure for AZ storage since it doesn't represent the
			// blobs as folders
			CentralCloudStorage.DB_CONTAINER_PREFIX = "db-";
			CentralCloudStorage.STORAGE_CONTAINER_PREFIX = "semoss-storage";
			CentralCloudStorage.MODEL_CONTAINER_PREFIX = "semoss-model";
			CentralCloudStorage.VECTOR_CONTAINER_PREFIX = "semoss-vector";
			CentralCloudStorage.FUNCTION_CONTAINER_PREFIX = "semoss-function";
			CentralCloudStorage.GUARDRAIL_CONTAINER_PREFIX = "semoss-guardrail";
			CentralCloudStorage.VENV_CONTAINER_PREFIX = "semoss-venv";
			CentralCloudStorage.PROJECT_CONTAINER_PREFIX = "project-";
			CentralCloudStorage.USER_CONTAINER_PREFIX = "user-";
			CentralCloudStorage.ROOM_CONTAINER_PREFIX = "semoss-room-";

		} else if (ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("AWS")
				|| ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("S3")) {

			centralStorageEngine = new S3StorageEngine();
			propertiesMigratePut(props, S3StorageEngine.S3_REGION_KEY, clientProps,
					AbstractClientBuilder.S3_REGION_KEY);
			propertiesMigratePut(props, S3StorageEngine.S3_BUCKET_KEY, clientProps,
					AbstractClientBuilder.S3_BUCKET_KEY);
			// optional. With neither set the sdk falls back to the environment, which
			// is how an instance profile or IRSA is picked up
			propertiesMigratePut(props, S3StorageEngine.S3_ACCESS_KEY, clientProps,
					AbstractClientBuilder.S3_ACCESS_KEY);
			propertiesMigratePut(props, S3StorageEngine.S3_SECRET_KEY, clientProps,
					AbstractClientBuilder.S3_SECRET_KEY);

		} else if (ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("MINIO")) {

			centralStorageEngine = new MinioStorageEngine();
			// minio is s3 with an endpoint, so it reads the same keys. The older
			// MINIO_ prefixed names are still accepted as a fallback below
			propertiesMigratePut(props, S3StorageEngine.S3_REGION_KEY, clientProps,
					AbstractClientBuilder.S3_REGION_KEY);
			propertiesMigratePut(props, S3StorageEngine.S3_BUCKET_KEY, clientProps,
					AbstractClientBuilder.S3_BUCKET_KEY);
			propertiesMigratePut(props, S3StorageEngine.S3_ACCESS_KEY, clientProps,
					AbstractClientBuilder.S3_ACCESS_KEY);
			propertiesMigratePut(props, S3StorageEngine.S3_SECRET_KEY, clientProps,
					AbstractClientBuilder.S3_SECRET_KEY);
			propertiesMigratePut(props, S3StorageEngine.S3_ENDPOINT_KEY, clientProps,
					AbstractClientBuilder.S3_ENDPOINT_KEY);

			if (!props.containsKey(S3StorageEngine.S3_REGION_KEY)) {
				propertiesMigratePut(props, S3StorageEngine.S3_REGION_KEY, clientProps,
						prerna.engine.impl.storage.RCloneMinioStorageEngine.MINIO_REGION_KEY);
			}
			if (!props.containsKey(S3StorageEngine.S3_BUCKET_KEY)) {
				propertiesMigratePut(props, S3StorageEngine.S3_BUCKET_KEY, clientProps,
						prerna.engine.impl.storage.RCloneMinioStorageEngine.MINIO_BUCKET_KEY);
			}
			if (!props.containsKey(S3StorageEngine.S3_ACCESS_KEY)) {
				propertiesMigratePut(props, S3StorageEngine.S3_ACCESS_KEY, clientProps,
						prerna.engine.impl.storage.RCloneMinioStorageEngine.MINIO_ACCESS_KEY);
			}
			if (!props.containsKey(S3StorageEngine.S3_SECRET_KEY)) {
				propertiesMigratePut(props, S3StorageEngine.S3_SECRET_KEY, clientProps,
						prerna.engine.impl.storage.RCloneMinioStorageEngine.MINIO_SECRET_KEY);
			}
			if (!props.containsKey(S3StorageEngine.S3_ENDPOINT_KEY)) {
				propertiesMigratePut(props, S3StorageEngine.S3_ENDPOINT_KEY, clientProps,
						prerna.engine.impl.storage.RCloneMinioStorageEngine.MINIO_ENDPOINT_KEY);
			}
		} else if (ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("GCS")
				|| ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("GCP")
				|| ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("GOOGLE")) {

			centralStorageEngine = new GoogleCloudStorageEngine();
			// every one of these answers to a GCS_ and a GCP_ name, with GCS_ winning
			propertiesMigratePut(props, GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_FILE_KEY, clientProps,
					GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_FILE_KEY,
					GoogleCloudStorageEngine.GCP_SERVICE_ACCOUNT_FILE_KEY);
			propertiesMigratePut(props, GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_JSON_KEY, clientProps,
					GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_JSON_KEY,
					GoogleCloudStorageEngine.GCP_SERVICE_ACCOUNT_JSON_KEY);
			propertiesMigratePut(props, GoogleCloudStorageEngine.GCS_BUCKET_KEY, clientProps,
					GoogleCloudStorageEngine.GCS_BUCKET_KEY, GoogleCloudStorageEngine.GCP_BUCKET_KEY);
			// when this is absent the engine reads it out of the service account
			// credential
			propertiesMigratePut(props, GoogleCloudStorageEngine.GCS_PROJECT_ID, clientProps,
					GoogleCloudStorageEngine.GCS_PROJECT_ID, GoogleCloudStorageEngine.GCP_PROJECT_ID);

		} else if (ClusterUtil.STORAGE_PROVIDER.equalsIgnoreCase("LOCAL_FILE_SYSTEM")) {

			centralStorageEngine = new LocalFileSystemStorageEngine();
			propertiesMigratePut(props, LocalFileSystemStorageEngine.PATH_PREFIX, clientProps,
					LocalFileSystemStorageEngine.PATH_PREFIX);
			if (!props.containsKey(LocalFileSystemStorageEngine.PATH_PREFIX)) {
				propertiesMigratePut(props, LocalFileSystemStorageEngine.PATH_PREFIX, clientProps,
						LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX);
			}
		} else {
			throw new IllegalArgumentException("You have specified an incorrect storage provider");
		}

		props.put(Constants.ENGINE, "CENTRAL_CLOUD_STORAGE");
		centralStorageEngine.open(props);
	}

	/**
	 * 
	 * @param prop
	 * @param propKey
	 * @param clientProps
	 * @param oldKey
	 */
	///////////////////////////////////////////////////////////////////////////////////

	// The storage engines declare throws Exception, while this class and
	// ICloudClient are declared to throw IOException and InterruptedException.
	// These adapters keep that contract rather than widening it across every
	// caller of the cloud client.

	private static void storageSyncLocalToStorage(String localPath, String storagePath)
			throws IOException, InterruptedException {
		try {
			centralStorageEngine.syncLocalToStorage(localPath, storagePath, null);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageSyncStorageToLocal(String storagePath, String localPath)
			throws IOException, InterruptedException {
		try {
			centralStorageEngine.syncStorageToLocal(storagePath, localPath);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageSyncStorageToLocalRequireAllFiles(String storagePath, String localPath)
			throws IOException, InterruptedException {
		try {
			centralStorageEngine.syncStorageToLocalRequireAllFiles(storagePath, localPath);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageCopyToStorage(String localPath, String storageFolder)
			throws IOException, InterruptedException {
		try {
			centralStorageEngine.copyToStorage(localPath, storageFolder, null);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageCopyToLocal(String storagePath, String localFolder)
			throws IOException, InterruptedException {
		try {
			centralStorageEngine.copyToLocal(storagePath, localFolder);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageCopyToLocalRequireAllFiles(String storagePath, String localFolder)
			throws IOException, InterruptedException {
		try {
			centralStorageEngine.copyToLocalRequireAllFiles(storagePath, localFolder);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageDeleteFolder(String storageFolder) throws IOException, InterruptedException {
		try {
			centralStorageEngine.deleteFolderFromStorage(storageFolder);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static void storageDelete(String storagePath) throws IOException, InterruptedException {
		try {
			centralStorageEngine.deleteFromStorage(storagePath);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	private static List<String> storageList(String storagePath) throws IOException, InterruptedException {
		try {
			return centralStorageEngine.list(storagePath);
		} catch (Exception e) {
			throw asTransferFailure(e);
		}
	}

	/**
	 * Rethrows what the engine threw when it already fits the contract, and wraps
	 * it when it does not, so the original cause is never dropped.
	 */
	private static IOException asTransferFailure(Exception e) throws InterruptedException {
		if (e instanceof InterruptedException) {
			throw (InterruptedException) e;
		}
		if (e instanceof IOException) {
			return (IOException) e;
		}
		if (e instanceof RuntimeException) {
			throw (RuntimeException) e;
		}
		return new IOException(e);
	}

	/**
	 * Copies the first of {@code lookupKeys} that resolves to a value onto
	 * {@code propKey}. Several of these settings answer to more than one name, so
	 * the order the keys are passed in is the order of preference.
	 *
	 * @param prop        the engine properties being assembled, updated in place
	 * @param propKey     the key the engine reads
	 * @param clientProps the resolver, checking RDF_Map then the environment
	 * @param lookupKeys  the names to look the value up under, most preferred first
	 */
	private static void propertiesMigratePut(Properties prop, String propKey, AppCloudClientProperties clientProps,
			String... lookupKeys) {
		for (String lookupKey : lookupKeys) {
			String value = clientProps.get(lookupKey);
			if (value != null) {
				prop.put(propKey, value);
				return;
			}
		}
	}

	/**
	 * 
	 * @param type
	 * @return
	 */
	public String getCloudPrefixForEngine(IEngine.CATALOG_TYPE type) {
		if (IEngine.CATALOG_TYPE.DATABASE == type) {
			return DB_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.STORAGE == type) {
			return STORAGE_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.MODEL == type) {
			return MODEL_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.VECTOR == type) {
			return VECTOR_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.FUNCTION == type) {
			return FUNCTION_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.GUARDRAIL == type) {
			return GUARDRAIL_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.VENV == type) {
			return VENV_CONTAINER_PREFIX;
		} else if (IEngine.CATALOG_TYPE.PROJECT == type) {
			return PROJECT_CONTAINER_PREFIX;
		}

		throw new IllegalArgumentException("Unhandled engine type = " + type);
	}

	/**
	 * 
	 * @param type
	 * @return
	 */
	public String getCloudEngineImageBucket(IEngine.CATALOG_TYPE type) {
		if (IEngine.CATALOG_TYPE.DATABASE == type) {
			return DB_IMAGES_BLOB;
		} else if (IEngine.CATALOG_TYPE.STORAGE == type) {
			return STORAGE_IMAGES_BLOB;
		} else if (IEngine.CATALOG_TYPE.MODEL == type) {
			return MODEL_IMAGES_BLOB;
		} else if (IEngine.CATALOG_TYPE.VECTOR == type) {
			return VECTOR_IMAGES_BLOB;
		} else if (IEngine.CATALOG_TYPE.FUNCTION == type) {
			return FUNCTION_IMAGES_BLOB;
		} else if (IEngine.CATALOG_TYPE.GUARDRAIL == type) {
			return GUARDRAIL_IMAGES_BLOB;
		}
		if (IEngine.CATALOG_TYPE.VENV == type) {
			return VENV_IMAGES_BLOB;
		} else if (IEngine.CATALOG_TYPE.PROJECT == type) {
			return PROJECT_IMAGES_BLOB;
		}

		throw new IllegalArgumentException("Unhandled engine type = " + type);
	}

	/**
	 * 
	 * @param aliasAndEngineId
	 * @param localSmssFileName
	 * @param type
	 */
	public void catalogPulledEngine(String aliasAndEngineId, String localSmssFileName, IEngine.CATALOG_TYPE type) {
		if (IEngine.CATALOG_TYPE.DATABASE == type) {
			classLogger.info("Synchronizing the database metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.DATABASE));
			return;
		} else if (IEngine.CATALOG_TYPE.STORAGE == type) {
			classLogger.info("Synchronizing the storage metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.STORAGE));
			return;
		} else if (IEngine.CATALOG_TYPE.MODEL == type) {
			classLogger.info("Synchronizing the model metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.MODEL));
			return;
		} else if (IEngine.CATALOG_TYPE.VECTOR == type) {
			classLogger.info("Synchronizing the vector metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.VECTOR));
			return;
		} else if (IEngine.CATALOG_TYPE.FUNCTION == type) {
			classLogger.info("Synchronizing the function metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.FUNCTION));
			return;
		} else if (IEngine.CATALOG_TYPE.GUARDRAIL == type) {
			classLogger.info("Synchronizing the guardrail metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.GUARDRAIL));
			return;
		} else if (IEngine.CATALOG_TYPE.VENV == type) {
			classLogger.info("Synchronizing the venv metadata for {}", aliasAndEngineId);
			InternalUtility.catalogEngine(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.VENV));
			return;
		} else if (IEngine.CATALOG_TYPE.PROJECT == type) {
			classLogger.info("Synchronizing the project for {}", aliasAndEngineId);
			InternalUtility.catalogProject(localSmssFileName,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT));
			return;
		}

		throw new IllegalArgumentException("Unhandled engine type = " + type);
	}

	/*
	 * Engine methods
	 */

	@Override
	public void pushEngine(String engineId) throws IOException, InterruptedException {
		IEngine engine = Utility.getEngine(engineId, false);
		if (engine == null) {
			throw new IllegalArgumentException("Engine not found...");
		}

		IEngine.CATALOG_TYPE engineType = engine.getCatalogType();

		String engineName = SecurityEngineUtils.getEngineAliasForId(engineId);
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		String localEngineBaseFolder = EngineUtility.getLocalEngineBaseDirectory(engineType);
		String localEngineFolder = Utility.normalizePath(localEngineBaseFolder + FILE_SEPARATOR + aliasAndEngineId);
		{
			// lets make sure this exists
			File localEngineF = new File(localEngineFolder);
			if (!localEngineF.exists() || !localEngineF.isDirectory()) {
				localEngineF.mkdirs();
			}
			ClusterUtil.validateFolder(localEngineFolder);
		}
		String localSmssFileName = aliasAndEngineId + ".smss";
		String localSmssFilePath = localEngineBaseFolder + FILE_SEPARATOR + localSmssFileName;

		String cloudContainerPrefix = getCloudPrefixForEngine(engineType);
		String cloudEngineFolder = cloudContainerPrefix + engineId;
		String cloudSmssFolder = cloudContainerPrefix + engineId + SMSS_POSTFIX;

		// synchronize on the engine id
		classLogger.info("Applying lock for {} to push engine {}", aliasAndEngineId, aliasAndEngineId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			if (engine.holdsFileLocks()) {
				UploadUtilities.removeEngineExcludingSMSSFromDIHelper(engineId);
				engine.close();
			}

			storageSyncLocalToStorage(localEngineFolder, cloudEngineFolder);
			storageCopyToStorage(localSmssFilePath, cloudSmssFolder);
		} finally {
			try {
				// Re-open the engine
				if (engine.holdsFileLocks()) {
					Utility.getEngine(engineId, false);
				}
			} catch (Exception e) {
				classLogger.error("Failed to reopen engine {} ({}) after pushEngine.", engineId, aliasAndEngineId, e);
			}
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void pullEngine(String engineId) throws IOException, InterruptedException {
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		IEngine.CATALOG_TYPE engineType = (CATALOG_TYPE) typeAndSubtype[0];
		pullEngine(engineId, engineType);
	}

	@Override
	public void pullEngine(String engineId, IEngine.CATALOG_TYPE engineType) throws IOException, InterruptedException {
		pullEngine(engineId, engineType, false);
	}

	@Override
	public void pullEngine(String engineId, IEngine.CATALOG_TYPE engineType, boolean engineAlreadyLoaded)
			throws IOException, InterruptedException {
		IEngine engine = null;
		if (engineAlreadyLoaded) {
			engine = Utility.getEngine(engineId, false);
			if (engine == null) {
				throw new IllegalArgumentException("Engine not found...");
			}
			engineType = engine.getCatalogType();
		} else if (engineType == null) {
			Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
			engineType = (CATALOG_TYPE) typeAndSubtype[0];
		}

		if (!SecurityEngineUtils.engineExists(engineId)) {
			classLogger.warn("Engine id '{}' is being requested but does not exist", engineId);
			return;
		}
		// the id makes up the local folder name below
		Utility.requireSafePathSegment(engineId, "engine id");

		// We need to pull the folder alias__databaseId and the file
		// alias__databaseId.smss
		String engineName = SecurityEngineUtils.getEngineAliasForId(engineId);
		// this is done for FE where something like ModelInferenceLogsDatabase
		// doesn't have an alias and its ID is loaded as the alias
		if (engineId.equals(engineName)) {
			engineName = null;
		}
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		String localEngineBaseFolder = EngineUtility.getLocalEngineBaseDirectory(engineType);
		String localEngineFolder = localEngineBaseFolder + FILE_SEPARATOR + aliasAndEngineId;
		String localSmssFileName = aliasAndEngineId + ".smss";
		String localSmssFilePath = Utility.normalizePath(localEngineBaseFolder + FILE_SEPARATOR + localSmssFileName);
		// the stored alias and the id are normalized
		// into these names, so check the final paths
		requireInsideFolder(localEngineBaseFolder, localEngineFolder);
		requireInsideFolder(localEngineBaseFolder, localSmssFilePath);

		String cloudContainerPrefix = getCloudPrefixForEngine(engineType);
		String cloudEngineFolder = cloudContainerPrefix + engineId;
		String cloudEngineSmssFolder = cloudContainerPrefix + engineId + SMSS_POSTFIX;

		// synchronize on the engine id
		classLogger.info("Applying lock for {} to pull engine", aliasAndEngineId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			if (engine != null) {
				try {
					UploadUtilities.removeEngineExcludingSMSSFromDIHelper(engineId);
					engine.close();
				} catch (Exception e) {
					classLogger.warn(
							"Error occurred trying to close engine {} - will proceed with pulling details in attempt to fix engine when re-opened",
							aliasAndEngineId);
					classLogger.error(
							"Unable to close loaded engine {} before pullEngine. Continuing pull from remote '{}' to local '{}'.",
							aliasAndEngineId, cloudEngineFolder, localEngineFolder, e);
				}
			}

			// Make the database directory (if it doesn't already exist)
			File localEngineF = new File(Utility.normalizePath(localEngineFolder));
			if (!localEngineF.exists() || !localEngineF.isDirectory()) {
				localEngineF.mkdirs();
			}

			// Pull the contents of the database folder before the smss
			classLogger.info("Pulling engine from remote={} to target={}", Utility.cleanLogString(aliasAndEngineId),
					Utility.cleanLogString(localEngineFolder));
			storageSyncStorageToLocal(cloudEngineFolder, localEngineFolder);
			classLogger.debug("Done pulling from remote={} to target={}", Utility.cleanLogString(aliasAndEngineId),
					Utility.cleanLogString(localEngineFolder));

			// Now pull the smss
			classLogger.info("Pulling smss from remote={} to target={}", Utility.cleanLogString(cloudEngineSmssFolder),
					localEngineBaseFolder);
			// THIS MUST BE COPY AND NOT SYNC TO AVOID DELETING EVERYTHING IN THE DB FOLDER
			storageCopyToLocal(cloudEngineSmssFolder, localEngineBaseFolder);
			classLogger.debug("Done pulling from remote={} to target={}", Utility.cleanLogString(cloudEngineSmssFolder),
					localEngineBaseFolder);

			// Catalog the db if it is new
			if (!engineAlreadyLoaded) {
				catalogPulledEngine(aliasAndEngineId, localSmssFileName, engineType);
			}
		} finally {
			if (engineAlreadyLoaded) {
				try {
					// Re-open the engine
					Utility.getEngine(engineId, engineType, false);
				} catch (Exception e) {
					classLogger.error("Failed to reopen engine {} after pullEngine. engineType={}, smssPath={}.",
							engineId, engineType, localSmssFilePath, e);
				}
			}
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void pushEngineSmss(String engineId) throws IOException, InterruptedException {
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		IEngine.CATALOG_TYPE engineType = (CATALOG_TYPE) typeAndSubtype[0];
		pushEngineSmss(engineId, engineType);
	}

	@Override
	public void pushEngineSmss(String engineId, IEngine.CATALOG_TYPE engineType)
			throws IOException, InterruptedException {
		// We need to push the file alias__appId.smss
		String engineName = SecurityEngineUtils.getEngineAliasForId(engineId);
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);
		String localSmssFileName = SmssUtilities.getUniqueName(engineName, engineId) + ".smss";
		String localEngineBaseFolder = EngineUtility.getLocalEngineBaseDirectory(engineType);
		String localSmssFilePath = Utility.normalizePath(localEngineBaseFolder + FILE_SEPARATOR + localSmssFileName);
		requireInsideFolder(localEngineBaseFolder, localSmssFilePath);

		String cloudContainerPrefix = getCloudPrefixForEngine(engineType);
		String cloudSmssFolder = cloudContainerPrefix + engineId + SMSS_POSTFIX;

		// synchronize on the model id
		classLogger.info("Applying lock for {} to push engine", aliasAndEngineId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			storageCopyToStorage(localSmssFilePath, cloudSmssFolder);
		} finally {
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void pullEngineSmss(String engineId) throws IOException, InterruptedException {
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		IEngine.CATALOG_TYPE engineType = (CATALOG_TYPE) typeAndSubtype[0];
		pullEngineSmss(engineId, engineType);
	}

	@Override
	public void pullEngineSmss(String engineId, IEngine.CATALOG_TYPE engineType)
			throws IOException, InterruptedException {
		// We need to push the file alias__modelId.smss
		String engineName = SecurityEngineUtils.getEngineAliasForId(engineId);
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		String cloudContainerPrefix = getCloudPrefixForEngine(engineType);
		String cloudSmssFolder = cloudContainerPrefix + engineId + SMSS_POSTFIX;

		// synchronize on the engine id
		classLogger.info("Applying lock for {} to push engine smss", aliasAndEngineId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			storageCopyToLocal(cloudSmssFolder, cloudContainerPrefix);
		} finally {
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void pushEngineFolder(String engineId, String localAbsoluteFilePath, String storageRelativePath)
			throws IOException, InterruptedException {
		IEngine engine = Utility.getEngine(engineId, false);
		if (engine == null) {
			throw new IllegalArgumentException("Engine not found...");
		}

		if (storageRelativePath != null) {
			storageRelativePath = storageRelativePath.replace("\\", "/");
			if (storageRelativePath.startsWith("/")) {
				storageRelativePath = storageRelativePath.substring(1);
			}
		}

		IEngine.CATALOG_TYPE engineType = engine.getCatalogType();

		String engineName = SecurityEngineUtils.getEngineAliasForId(engineId);
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		String localEngineBaseFolder = EngineUtility.getLocalEngineBaseDirectory(engineType);
		String localEngineFolder = Utility.normalizePath(localEngineBaseFolder + FILE_SEPARATOR + aliasAndEngineId);
		{
			// lets make sure this exists
			File localEngineF = new File(localEngineFolder);
			if (!localEngineF.exists() || !localEngineF.isDirectory()) {
				localEngineF.mkdirs();
			}
			ClusterUtil.validateFolder(localEngineFolder);
		}

		String storageEngineFolderPath = getCloudPrefixForEngine(engineType) + engineId;
		if (storageRelativePath != null) {
			storageEngineFolderPath = storageEngineFolderPath + "/" + storageRelativePath;
		}

		// TODO: we might not need the lock - these are only assets
		classLogger.info("Applying lock for engine {} to push engine relative folder {}", aliasAndEngineId,
				storageRelativePath);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			classLogger.info("Pushing folder from local={} to remote={}", localAbsoluteFilePath,
					storageEngineFolderPath);
			storageSyncLocalToStorage(localAbsoluteFilePath, storageEngineFolderPath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void pullEngineFolder(String engineId, String localAbsoluteFilePath, String storageRelativePath)
			throws IOException, InterruptedException {
		IEngine engine = Utility.getEngine(engineId, false);
		if (engine == null) {
			throw new IllegalArgumentException("Engine not found...");
		}
		if (storageRelativePath != null) {
			storageRelativePath = storageRelativePath.replace("\\", "/");
			if (storageRelativePath.startsWith("/")) {
				storageRelativePath = storageRelativePath.substring(1);
			}
		}

		IEngine.CATALOG_TYPE engineType = engine.getCatalogType();

		String engineName = SecurityEngineUtils.getEngineAliasForId(engineId);
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		String localEngineBaseFolder = EngineUtility.getLocalEngineBaseDirectory(engineType);
		String localEngineFolder = Utility.normalizePath(localEngineBaseFolder + FILE_SEPARATOR + aliasAndEngineId);
		{
			// lets make sure this exists
			File localEngineF = new File(localEngineFolder);
			if (!localEngineF.exists() || !localEngineF.isDirectory()) {
				localEngineF.mkdirs();
			}
			ClusterUtil.validateFolder(localEngineFolder);
		}
		String cloudContainerPrefix = getCloudPrefixForEngine(engineType);
		String cloudEngineFolder = cloudContainerPrefix + engineId;
		if (storageRelativePath != null) {
			cloudEngineFolder = cloudEngineFolder + "/" + storageRelativePath;
		}

		// TODO: we might not need the lock - these are only assets

		classLogger.info("Applying lock for engine {} to pull engine relative folder {}", aliasAndEngineId,
				storageRelativePath);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			classLogger.info("Pulling folder from remote={} to local={}", cloudEngineFolder, localAbsoluteFilePath);
			storageSyncStorageToLocal(cloudEngineFolder, localAbsoluteFilePath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void deleteEngine(String engineId) throws IOException, InterruptedException {
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		IEngine.CATALOG_TYPE engineType = (CATALOG_TYPE) typeAndSubtype[0];
		deleteEngine(engineId, engineType);
	}

	@Override
	public void deleteEngine(String engineId, IEngine.CATALOG_TYPE engineType)
			throws IOException, InterruptedException {
		String cloudContainerPrefix = getCloudPrefixForEngine(engineType);
		String cloudEngineFolder = cloudContainerPrefix + engineId;
		String cloudSmssFolder = cloudContainerPrefix + engineId + SMSS_POSTFIX;

		storageDeleteFolder(cloudEngineFolder);
		storageDeleteFolder(cloudSmssFolder);

		deleteEngineAndProjectImageById(engineType, engineId);
	}

	@Override
	public void pullEngineAndProjectImageFolder(IEngine.CATALOG_TYPE engineType)
			throws IOException, InterruptedException {
		String cloudImageFolder = getCloudEngineImageBucket(engineType);
		String localImagesFolderPath = EngineUtility.getLocalEngineImageDirectory(engineType);
		File localImageF = new File(localImagesFolderPath);
		if (!localImageF.exists() || !localImageF.isDirectory()) {
			localImageF.mkdirs();
		}
		storageCopyToLocal(cloudImageFolder, localImagesFolderPath);
	}

	@Override
	public void pushEngineAndProjectImage(IEngine.CATALOG_TYPE engineType, String fileName)
			throws IOException, InterruptedException {
		String cloudImageFolder = getCloudEngineImageBucket(engineType);
		String localImagesFolderPath = EngineUtility.getLocalEngineImageDirectory(engineType);
		String fileToPush = localImagesFolderPath + "/" + fileName;
		storageCopyToStorage(fileToPush, cloudImageFolder);
	}

	@Override
	public void deleteEngineAndProjectImage(IEngine.CATALOG_TYPE engineType, String fileName)
			throws IOException, InterruptedException {
		String cloudImageFolder = getCloudEngineImageBucket(engineType);
		String fileToDelete = cloudImageFolder + "/" + fileName;
		storageDelete(fileToDelete);
	}

	@Override
	public void deleteEngineAndProjectImageById(CATALOG_TYPE engineType, String engineId)
			throws IOException, InterruptedException {
		String localImageDirectory = EngineUtility.getLocalEngineImageDirectory(engineType);
		File localCloudImageF = new File(localImageDirectory);
		// find all the image file that have this engineId
		File[] oldImageFiles = localCloudImageF.listFiles(new FilenameFilter() {

			String engineId = null;

			private FilenameFilter init(String engineId) {
				this.engineId = engineId;
				return this;
			}

			@Override
			public boolean accept(File dir, String name) {
				return name.startsWith(engineId);
			}
		}.init(engineId));

		for (File f : oldImageFiles) {
			// delete from the cloud
			deleteEngineAndProjectImage(engineType, f.getName());
			// delete locally
			f.delete();
		}
	}

	@Override
	public void copyLocalFileToEngineCloudFolder(String engineId, CATALOG_TYPE engineType, String localFilePath)
			throws IOException, InterruptedException {
		IEngine engine = Utility.getEngine(engineId, false);
		if (engine == null) {
			throw new IllegalArgumentException("Engine not found...");
		}

		String engineName = engine.getEngineName();
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		// from the local file path
		// determine where it should be in the cloud storage
		String localEngineFolder = EngineUtility.getLocalEngineBaseDirectory(engineType) + FILE_SEPARATOR
				+ aliasAndEngineId;
		Path localEnginePath = Paths.get(localEngineFolder);
		Path storagePath = null;

		File absoluteFolder = new File(localFilePath);
		if (absoluteFolder.isDirectory()) {
			// this is adding a hidden file into every sub folder
			// to make sure there is no empty directory
			ClusterUtil.validateFolder(absoluteFolder.getAbsolutePath());
			storagePath = localEnginePath.relativize(absoluteFolder.toPath());
		} else {
			storagePath = localEnginePath.relativize(absoluteFolder.toPath());
			// we need to get the parent folder since we are pushing a file
			storagePath = storagePath.getParent();
		}

		String cloudStorageFolderPath = getCloudPrefixForEngine(engineType) + engineId + "/" + storagePath;

		classLogger.info("Applying lock for engine {} to push local file {} to cloud path {}", aliasAndEngineId,
				localFilePath, cloudStorageFolderPath);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			classLogger.info("Pushing folder local={} to from remote={}", localFilePath, cloudStorageFolderPath);
			storageCopyToStorage(localFilePath, cloudStorageFolderPath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void copyEngineCloudFileToLocalFile(String engineId, CATALOG_TYPE engineType, String localFilePath)
			throws IOException, InterruptedException {
		IEngine engine = Utility.getEngine(engineId, false);
		if (engine == null) {
			throw new IllegalArgumentException("Engine not found...");
		}

		String engineName = engine.getEngineName();
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		File absoluteFolder = new File(localFilePath);
		if (!absoluteFolder.exists()) {
			if (absoluteFolder.isDirectory()) {
				absoluteFolder.mkdirs();
			} else {
				absoluteFolder.getParentFile().mkdirs();
			}
		}

		// from the local file path
		// determine where it should be in the cloud storage
		String localEngineFolder = EngineUtility.getLocalEngineBaseDirectory(engineType) + FILE_SEPARATOR
				+ aliasAndEngineId;
		Path localEnginePath = Paths.get(localEngineFolder);

		Path storagePath = localEnginePath.relativize(absoluteFolder.toPath());
		String cloudStorageFolderPath = getCloudPrefixForEngine(engineType) + engineId + "/" + storagePath;

		classLogger.info("Applying lock for engine {} to pull cloud path {} to local file {}", aliasAndEngineId,
				cloudStorageFolderPath, localFilePath);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			classLogger.info("Pulling remote={} to folder local={}", cloudStorageFolderPath, localFilePath);
			storageCopyToLocal(cloudStorageFolderPath, localFilePath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	@Override
	public void deleteEngineCloudFile(String engineId, CATALOG_TYPE engineType, String localFilePath)
			throws IOException, InterruptedException {
		IEngine engine = Utility.getEngine(engineId, false);
		if (engine == null) {
			throw new IllegalArgumentException("Engine not found...");
		}

		String engineName = engine.getEngineName();
		String aliasAndEngineId = SmssUtilities.getUniqueName(engineName, engineId);

		File absoluteFolder = new File(localFilePath);
		// from the local file path
		// determine where it should be in the cloud storage
		String localEngineFolder = EngineUtility.getLocalEngineBaseDirectory(engineType) + FILE_SEPARATOR
				+ aliasAndEngineId;
		Path localEnginePath = Paths.get(localEngineFolder);

		Path storagePath = localEnginePath.relativize(absoluteFolder.toPath());
		String cloudStorageFolderPath = getCloudPrefixForEngine(engineType) + engineId + "/" + storagePath;

		classLogger.info("Applying lock for engine {} to delete cloud path {}", aliasAndEngineId,
				cloudStorageFolderPath);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		classLogger.info("Engine {} is locked", aliasAndEngineId);
		try {
			classLogger.info("Deleting remote={}", cloudStorageFolderPath);
			storageDelete(cloudStorageFolderPath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Engine {} is unlocked", aliasAndEngineId);
		}
	}

	/*
	 * Database
	 */

	@Override
	public void pushLocalDatabaseFile(String databaseId, RdbmsTypeEnum dbType)
			throws IOException, InterruptedException {
		if (dbType != RdbmsTypeEnum.SQLITE && dbType != RdbmsTypeEnum.H2_DB) {
			throw new IllegalArgumentException("Unallowed database type. Must be either SQLITE or H2");
		}

		IDatabaseEngine database = Utility.getDatabase(databaseId, false);
		if (database == null) {
			throw new IllegalArgumentException("Database not found...");
		}

		// We need to push the folder alias__databaseId and the file
		// alias__databaseId.smss
		String databaseName = SecurityEngineUtils.getEngineAliasForId(databaseId);
		String aliasAndDatabaseId = SmssUtilities.getUniqueName(databaseName, databaseId);
		String localDatabaseFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.DATABASE)
				+ FILE_SEPARATOR + aliasAndDatabaseId;

		String storageDatabaseFolder = DB_CONTAINER_PREFIX + databaseId;

		// synchronize on the engine id
		classLogger.info("Applying lock for {} to push db file", aliasAndDatabaseId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(databaseId);
		lock.lock();
		classLogger.info("Database {} is locked", aliasAndDatabaseId);
		try {
			UploadUtilities.removeEngineExcludingSMSSFromDIHelper(databaseId);
			database.close();

			classLogger.info("Pushing local database file from {} to remote {}", localDatabaseFolder,
					storageDatabaseFolder);
			List<String> dbFiles = null;
			if (dbType == RdbmsTypeEnum.SQLITE) {
				dbFiles = getSqlLiteFile(localDatabaseFolder);
			} else if (dbType == RdbmsTypeEnum.H2_DB) {
				dbFiles = getH2File(localDatabaseFolder);
			}
			for (String dbFileName : dbFiles) {
				storageCopyToStorage(localDatabaseFolder + "/" + dbFileName, storageDatabaseFolder);
			}
		} finally {
			try {
				// Re-open the database
				Utility.getDatabase(databaseId, false);
			} catch (Exception e) {
				classLogger.error("Failed to reopen database {} after pushing local {} file(s).", databaseId, dbType,
						e);
			}
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Database {} is unlocked", aliasAndDatabaseId);
		}
	}

	@Override
	public void pullLocalDatabaseFile(String databaseId, RdbmsTypeEnum rdbmsType)
			throws IOException, InterruptedException {
		if (rdbmsType != RdbmsTypeEnum.SQLITE && rdbmsType != RdbmsTypeEnum.H2_DB) {
			throw new IllegalArgumentException("Unallowed database type. Must be either SQLITE or H2");
		}

		IDatabaseEngine database = Utility.getDatabase(databaseId, false);
		if (database == null) {
			throw new IllegalArgumentException("Database not found...");
		}
		String databaseName = SecurityEngineUtils.getEngineAliasForId(databaseId);
		String aliasAndDatabaseId = SmssUtilities.getUniqueName(databaseName, databaseId);
		String localDatabaseFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.DATABASE)
				+ FILE_SEPARATOR + aliasAndDatabaseId;

		String storageDatabaseFolder = DB_CONTAINER_PREFIX + databaseId;

		// synchronize on the engine id
		classLogger.info("Applying lock for {} to pull database file", aliasAndDatabaseId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(databaseId);
		lock.lock();
		classLogger.info("Database {} is locked", databaseId);
		try {
			UploadUtilities.removeEngineExcludingSMSSFromDIHelper(databaseId);
			database.close();

			classLogger.info("Pulling database files for {} from remote={}", aliasAndDatabaseId, databaseId);
			List<String> filesToPull = new ArrayList<>();
			List<String> cloudFiles = storageList(storageDatabaseFolder);
			for (String cloudF : cloudFiles) {
				if (rdbmsType == RdbmsTypeEnum.SQLITE && cloudF.endsWith(".sqlite")) {
					filesToPull.add(cloudF);
				} else if (rdbmsType == RdbmsTypeEnum.H2_DB && cloudF.endsWith(".mv.db")) {
					filesToPull.add(cloudF);
				}
			}

			for (String fileToPull : filesToPull) {
				storageCopyToLocal(storageDatabaseFolder + "/" + fileToPull, localDatabaseFolder);
			}
		} finally {
			try {
				// Re-open the database
				Utility.getDatabase(databaseId, false);
			} catch (Exception e) {
				classLogger.error("Failed to reopen database {} after pullLocalDatabaseFile.", databaseId, e);
			}
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Database {} is unlocked", aliasAndDatabaseId);
		}
	}

	@Override
	public void pushOwl(String databaseId) throws IOException, InterruptedException {
		pushOwl(databaseId, null);
	}

	@Override
	public void pushOwl(String databaseId, WriteOWLEngine owlEngine) throws IOException, InterruptedException {
		IDatabaseEngine database = Utility.getDatabase(databaseId, false);
		if (database == null) {
			throw new IllegalArgumentException("Database not found...");
		}

		String databaseName = SecurityEngineUtils.getEngineAliasForId(databaseId);
		String aliasAndDatabaseId = SmssUtilities.getUniqueName(databaseName, databaseId);
		File localOwlF = SmssUtilities.getOwlFile(database.getSmssFilePath(), database.getSmssProp());
		String localOwlFile = localOwlF.getAbsolutePath();
		String localOwlPositionFile = localOwlF.getParent() + "/" + AbstractDatabaseEngine.OWL_POSITION_FILENAME;
		boolean hasPositionFile = new File(localOwlPositionFile).exists();

		String storageDatabaseFolder = DB_CONTAINER_PREFIX + databaseId;

		// synchronize on the engine id
		classLogger.info("Applying lock for {} to push database owl and postions.json", aliasAndDatabaseId);
		ReentrantLock lock = EngineSyncUtility.getEngineLock(databaseId);
		lock.lock();
		classLogger.info("Database {} is locked", aliasAndDatabaseId);
		try {
			storageCopyToStorage(localOwlFile, storageDatabaseFolder);
			if (hasPositionFile) {
				storageCopyToStorage(localOwlPositionFile, storageDatabaseFolder);
			}
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Database {} is unlocked", aliasAndDatabaseId);
		}
	}

	@Override
	public void pullOwl(String databaseId) throws IOException, InterruptedException {
		pullOwl(databaseId, null);
	}

	@Override
	public void pullOwl(String databaseId, WriteOWLEngine owlEngine) throws IOException, InterruptedException {
		IDatabaseEngine database = Utility.getDatabase(databaseId, false);
		if (database == null) {
			throw new IllegalArgumentException("Database not found...");
		}

		String databaseName = SecurityEngineUtils.getEngineAliasForId(databaseId);
		String aliasAndDatabaseId = SmssUtilities.getUniqueName(databaseName, databaseId);
		String localDatabaseFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.DATABASE)
				+ FILE_SEPARATOR + aliasAndDatabaseId;

		File localOwlF = SmssUtilities.getOwlFile(database.getSmssFilePath(), database.getSmssProp());
		String localOwlFile = localOwlF.getAbsolutePath();
		String owlFileName = localOwlF.getName();

		String storageDatabaseFolder = DB_CONTAINER_PREFIX + databaseId;
		String storageDatabaseOwl = storageDatabaseFolder + "/" + owlFileName;
		String storageDatabaseOwlPosition = storageDatabaseFolder + "/" + AbstractDatabaseEngine.OWL_POSITION_FILENAME;

		// synchronize on the engine id
		boolean autoClose = false;
		try {
			if (owlEngine == null) {
				autoClose = true;
				classLogger.info("Grabbing current owl engine factory");
				owlEngine = database.getOWLEngineFactory().getWriteOWL();
			}
			// close the owl
			owlEngine.closeOwl();
			storageCopyToLocal(storageDatabaseOwl, localDatabaseFolder);
			storageCopyToLocal(storageDatabaseOwlPosition, localDatabaseFolder);
		} finally {
			// there is no owl engine to reload or close when opening one failed
			if (owlEngine != null) {
				try {
					owlEngine.reloadOWLFile();
				} catch (Exception e) {
					classLogger.error("Failed to reload OWL file after pullOwl for database {}. Local owl file='{}'.",
							databaseId, localOwlFile, e);
				}
				if (autoClose) {
					owlEngine.close();
				}
			}
		}
	}

	/*
	 * Project
	 */

	@Override
	public void pushProject(String projectId) throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId, false);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}

		// We need to push the folder alias__projectId and the file
		// alias__projectId.smss
		String alias = project.getProjectName();
		if (alias == null) {
			alias = SecurityProjectUtils.getProjectAliasForId(projectId);
		}

		String aliasAndProjectId = alias + "__" + projectId;
		String localProjectFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT)
				+ FILE_SEPARATOR + aliasAndProjectId;
		String localSmssFileName = aliasAndProjectId + ".smss";
		String localSmssFilePath = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT)
				+ FILE_SEPARATOR + localSmssFileName;

		String storageProjectFolder = PROJECT_CONTAINER_PREFIX + projectId;
		String storageSmssFolder = PROJECT_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;

		// synchronize on the project id
		classLogger.info("Applying lock for {} to push project", aliasAndProjectId);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			UploadUtilities.removeProjectExcludingSMSSFromDIHelper(projectId);
			project.close();

			storageSyncLocalToStorage(localProjectFolder, storageProjectFolder);
			storageCopyToStorage(localSmssFilePath, storageSmssFolder);
		} finally {
			try {
				// Re-open the project
				Utility.getProject(projectId, false);
			} catch (Exception e) {
				classLogger.error("Failed to reopen project {} ({}) after pushProject.", projectId, aliasAndProjectId,
						e);
			}
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void pullProject(String projectId) throws IOException, InterruptedException {
		pullProject(projectId, false);
	}

	@Override
	public void pullProject(String projectId, boolean projectAlreadyLoaded) throws IOException, InterruptedException {
		IProject project = null;
		if (projectAlreadyLoaded) {
			project = Utility.getProject(projectId, false);
			if (project == null) {
				throw new IllegalArgumentException("Project not found...");
			}
		}

		if (!SecurityProjectUtils.projectExists(projectId)) {
			classLogger.warn("Project id '{}' is being requested but does not exist", projectId);
			return;
		}

		// We need to pull the folder alias__projectId and the file
		// alias__projectId.smss
		String alias = SecurityProjectUtils.getProjectAliasForId(projectId);
		String aliasAndProjectId = alias + "__" + projectId;
		String localProjectFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT)
				+ FILE_SEPARATOR + aliasAndProjectId;
		String localSmssFileName = aliasAndProjectId + ".smss";
		String localSmssFilePath = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT)
				+ FILE_SEPARATOR + localSmssFileName;

		String storageProjectFolder = PROJECT_CONTAINER_PREFIX + projectId;
		String storageSmssFolder = PROJECT_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;

		// synchronize on the project id
		classLogger.info("Applying lock for {} to push project", aliasAndProjectId);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			if (projectAlreadyLoaded) {
				UploadUtilities.removeProjectExcludingSMSSFromDIHelper(projectId);
				project.close();
			}

			// Make the project directory (if it doesn't already exist)
			File localProjectF = new File(Utility.normalizePath(localProjectFolder));
			if (!localProjectF.exists() || !localProjectF.isDirectory()) {
				localProjectF.mkdirs();
			}

			storageSyncStorageToLocal(storageProjectFolder, localProjectFolder);
			storageCopyToLocal(storageSmssFolder,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT));

			// Catalog the project if it is new
			if (!projectAlreadyLoaded) {
				catalogPulledEngine(aliasAndProjectId, localSmssFileName, IEngine.CATALOG_TYPE.PROJECT);
			}
		} finally {
			try {
				// Re-open the project - if already loaded
				if (projectAlreadyLoaded) {
					Utility.getProject(projectId, false);
				}
			} catch (Exception e) {
				classLogger.error("Failed to reopen already-loaded project {} ({}) after pullProject.", projectId,
						aliasAndProjectId, e);
			}
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void pushProjectSmss(String projectId) throws IOException, InterruptedException {
		// We need to push the file alias__projectId.smss
		String projectName = SecurityProjectUtils.getProjectAliasForId(projectId);
		String aliasAndProjectId = SmssUtilities.getUniqueName(projectName, projectId);
		String localSmssFileName = SmssUtilities.getUniqueName(projectName, projectId) + ".smss";
		String localSmssFilePath = Utility
				.normalizePath(EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT) + FILE_SEPARATOR
						+ localSmssFileName);

		String storageSmssFolder = PROJECT_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;

		// synchronize on the project id
		classLogger.info("Applying lock for {} to push project smss", aliasAndProjectId);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			storageCopyToStorage(localSmssFilePath, storageSmssFolder);
		} finally {
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void pullProjectSmss(String projectId) throws IOException, InterruptedException {
		// We need to push the file alias__projectId.smss
		String projectName = SecurityProjectUtils.getProjectAliasForId(projectId);
		String aliasAndProjectId = SmssUtilities.getUniqueName(projectName, projectId);

		String storageSmssFolder = PROJECT_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;

		// synchronize on the project id
		classLogger.info("Applying lock for {} to push project smss", aliasAndProjectId);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			storageCopyToLocal(storageSmssFolder,
					EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT));
		} finally {
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void deleteProject(String projectId) throws IOException, InterruptedException {
		String storageProjectFolder = PROJECT_CONTAINER_PREFIX + projectId;
		String storageSmssFolder = PROJECT_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;

		storageDeleteFolder(storageProjectFolder);
		storageDeleteFolder(storageSmssFolder);

		deleteEngineAndProjectImageById(CATALOG_TYPE.PROJECT, projectId);
	}

	@Override
	public void pullInsightsDB(String projectId) throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId, false);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}
		if (!project.getProjectType().holdsInsights()) {
			classLogger.info("Project {} does not hold insights, so there is no insights database to pull", projectId);
			return;
		}

		String projectName = project.getProjectName();
		String aliasAndProjectId = SmssUtilities.getUniqueName(projectName, projectId);
		String localProjectFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT)
				+ FILE_SEPARATOR + aliasAndProjectId;
		String insightDbFileName = getInsightDB(project, localProjectFolder);

		String storageProjectInsightFilePath = PROJECT_CONTAINER_PREFIX + projectId + "/" + insightDbFileName;
		// synchronize on the project id
		classLogger.info("Applying lock for {} to pull insights db", aliasAndProjectId);

		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			try {
				project.getInsightDatabase().close();
				storageCopyToLocal(storageProjectInsightFilePath, localProjectFolder);
			} catch (Exception primary) {
				// pull failed: still reopen the db we closed, but don't let a reload failure
				// hide the cause
				try {
					reopenInsightsDatabase(project, projectId, aliasAndProjectId, "pullInsightsDB");
				} catch (Exception reopenEx) {
					primary.addSuppressed(reopenEx);
				}
				throw primary;
			}
			// pull succeeded: reopen and surface any reload failure to the caller
			reopenInsightsDatabase(project, projectId, aliasAndProjectId, "pullInsightsDB");
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void pushInsightDB(String projectId) throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId, false);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}
		if (!project.getProjectType().holdsInsights()) {
			classLogger.info("Project {} does not hold insights, so there is no insights database to push", projectId);
			return;
		}

		String projectName = project.getProjectName();
		String aliasAndProjectId = SmssUtilities.getUniqueName(projectName, projectId);
		String localProjectFolder = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT)
				+ FILE_SEPARATOR + aliasAndProjectId;
		String insightDbFileName = getInsightDB(project, localProjectFolder);
		String localProjectInsightDb = localProjectFolder + "/" + insightDbFileName;

		String storageProjectFolder = PROJECT_CONTAINER_PREFIX + projectId;

		// synchronize on the project id
		classLogger.info("Applying lock for {} to pull insights db", aliasAndProjectId);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			try {
				project.getInsightDatabase().close();
				storageCopyToStorage(localProjectInsightDb, storageProjectFolder);
			} catch (Exception primary) {
				// push failed: still reopen the db we closed, but don't let a reload failure
				// hide the cause
				try {
					reopenInsightsDatabase(project, projectId, aliasAndProjectId, "pushInsightDB");
				} catch (Exception reopenEx) {
					primary.addSuppressed(reopenEx);
				}
				throw primary;
			}
			// push succeeded: reopen and surface any reload failure to the caller
			reopenInsightsDatabase(project, projectId, aliasAndProjectId, "pushInsightDB");
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void deleteInsightsDB(String projectId) throws IOException, InterruptedException {
		String storageProjectFolder = PROJECT_CONTAINER_PREFIX + projectId;

		// synchronize on the project id
		classLogger.info("Applying lock for {} to delete insights db", projectId);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", projectId);
		try {
			for (String fileName : ProjectHelper.INSIGHTS_DATABASE_FILES) {
				String storageProjectInsightFilePath = storageProjectFolder + "/" + fileName;
				classLogger.info("Deleting remote={}", storageProjectInsightFilePath);
				storageDelete(storageProjectInsightFilePath);
			}
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", projectId);
		}
	}

	/**
	 * Re-opens the project's insight database after it was closed for an insights
	 * DB pull/push. Invoked on both the success and failure paths so the project is
	 * never left with a closed insight database.
	 *
	 * @throws IllegalArgumentException if the insight database cannot be
	 *                                  located/reloaded
	 */
	private void reopenInsightsDatabase(IProject project, String projectId, String aliasAndProjectId,
			String operation) {
		String insightDbLoc = SmssUtilities.getInsightsRdbmsFile(project.getSmssProp()).getAbsolutePath();
		if (insightDbLoc == null) {
			throw new IllegalArgumentException("Insight database was not able to be found");
		}
		try {
			project.setInsightDatabase(ProjectHelper.loadInsightsEngine(project.getSmssProp(), classLogger));
		} catch (Exception e) {
			classLogger.error("Failed to reload insights database engine after {} for project {} ({}).", operation,
					projectId, aliasAndProjectId, e);
			throw new IllegalArgumentException(
					"Error in loading new insights database for project " + aliasAndProjectId);
		}
	}

	@Override
	public void pushProjectFolder(String projectId, String localAbsoluteFilePath, String storageRelativePath)
			throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId, false);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}

		if (storageRelativePath != null) {
			storageRelativePath = storageRelativePath.replace("\\", "/");
			if (storageRelativePath.startsWith("/")) {
				storageRelativePath = storageRelativePath.substring(1);
			}
		}

		String projectName = SecurityProjectUtils.getProjectAliasForId(projectId);
		String aliasAndProjectId = SmssUtilities.getUniqueName(projectName, projectId);

		File absoluteFolder = new File(Utility.normalizePath(localAbsoluteFilePath));
		if (absoluteFolder.isDirectory()) {
			// this is adding a hidden file into every sub folder
			// to make sure there is no empty directory
			ClusterUtil.validateFolder(absoluteFolder.getAbsolutePath());
		}

		String storageProjectFolderPath = PROJECT_CONTAINER_PREFIX + projectId;
		if (storageRelativePath != null) {
			storageProjectFolderPath = storageProjectFolderPath + "/" + storageRelativePath;
		}

		// adding a lock for now, but there may be times we don't need one
		// and other times we do
		// reaching h2 db from version folder vs static assets in project...

		classLogger.info("Applying lock for project {} to push project relative folder {}", aliasAndProjectId,
				storageRelativePath);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			classLogger.info("Pushing folder from local={} to remote={}", localAbsoluteFilePath,
					storageProjectFolderPath);
			storageSyncLocalToStorage(localAbsoluteFilePath, storageProjectFolderPath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	@Override
	public void pullProjectFolder(String projectId, String localAbsoluteFilePath, String storageRelativePath)
			throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId, false);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}
		if (storageRelativePath != null) {
			storageRelativePath = storageRelativePath.replace("\\", "/");
			if (storageRelativePath.startsWith("/")) {
				storageRelativePath = storageRelativePath.substring(1);
			}
		}

		String projectName = SecurityProjectUtils.getProjectAliasForId(projectId);
		String aliasAndProjectId = SmssUtilities.getUniqueName(projectName, projectId);

		String storageProjectFolderPath = PROJECT_CONTAINER_PREFIX + projectId;
		if (storageRelativePath != null) {
			storageProjectFolderPath = storageProjectFolderPath + "/" + storageRelativePath;
		}

		// adding a lock for now, but there may be times we don't need one
		// and other times we do
		// reaching h2 db from version folder vs static assets in project...

		classLogger.info("Applying lock for project {} to pull project relative folder {}", aliasAndProjectId,
				storageRelativePath);
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		classLogger.info("Project {} is locked", aliasAndProjectId);
		try {
			classLogger.info("Pulling folder from remote={} to local={}", storageProjectFolderPath,
					localAbsoluteFilePath);
			storageSyncStorageToLocal(storageProjectFolderPath, localAbsoluteFilePath);
		} finally {
			// always unlock regardless of errors
			lock.unlock();
			classLogger.info("Project {} is unlocked", aliasAndProjectId);
		}
	}

	/*
	 * Insight
	 */

	@Override
	public void pushInsight(String projectId, String rdbmsId) throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}

		// only need to pull the insight folder - 99% the project is always already
		// loaded to get to this point
		String localInsightFolderPath = Utility.normalizePath(
				AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId) + "/" + rdbmsId);
		File localInsightF = new File(localInsightFolderPath);
		if (!localInsightF.exists() || !localInsightF.exists()) {
			localInsightF.mkdirs();
		}
		String storageInsightFolder = PROJECT_CONTAINER_PREFIX + projectId + "/" + Constants.APP_ROOT_FOLDER + "/"
				+ Constants.VERSION_FOLDER + "/" + rdbmsId;

		classLogger.info("Pushing insight from local={} to remote={}", Utility.cleanLogString(localInsightFolderPath),
				Utility.cleanLogString(storageInsightFolder));
		storageSyncLocalToStorage(localInsightFolderPath, storageInsightFolder);
		classLogger.debug("Done pushing insight from local={} to remote={}",
				Utility.cleanLogString(localInsightFolderPath), Utility.cleanLogString(storageInsightFolder));
	}

	@Override
	public void pullInsight(String projectId, String rdbmsId) throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}

		// only need to pull the insight folder - 99% the project is always already
		// loaded to get to this point
		String localInsightFolderPath = Utility.normalizePath(
				AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId) + "/" + rdbmsId);
		File localInsightF = new File(localInsightFolderPath);
		if (!localInsightF.exists() || !localInsightF.exists()) {
			localInsightF.mkdirs();
		}
		String storageInsightFolder = PROJECT_CONTAINER_PREFIX + projectId + "/" + Constants.APP_ROOT_FOLDER + "/"
				+ Constants.VERSION_FOLDER + "/" + rdbmsId;

		classLogger.info("Pulling insight from remote={} to target={}", Utility.cleanLogString(storageInsightFolder),
				Utility.cleanLogString(localInsightFolderPath));
		storageSyncStorageToLocal(storageInsightFolder, localInsightFolderPath);
		classLogger.debug("Done pulling insight from remote={} to target={}",
				Utility.cleanLogString(storageInsightFolder), Utility.cleanLogString(localInsightFolderPath));
	}

	@Override
	public void pushInsightImage(String projectId, String insightId, String oldImageFileName, String newImageFileName)
			throws IOException, InterruptedException {
		IProject project = Utility.getProject(projectId, false);
		if (project == null) {
			throw new IllegalArgumentException("Project not found...");
		}

		try {

			String storageInsightFolder = PROJECT_CONTAINER_PREFIX + projectId + "/" + Constants.APP_ROOT_FOLDER + "/"
					+ Constants.VERSION_FOLDER + "/" + insightId;
			// since extensions might be different, need to actually delete
			// the old file by name
			if (oldImageFileName != null) {
				String storageOldFileToDelete = storageInsightFolder + "/" + oldImageFileName;
				classLogger.info("Deleting old insight image from remote={}",
						Utility.cleanLogString(storageOldFileToDelete));
				storageDelete(storageOldFileToDelete);
				classLogger.debug("Done deleting old insight image from remote={}",
						Utility.cleanLogString(storageOldFileToDelete));
			} else {
				classLogger.info("No old insight image on remote to delete");
			}

			if (newImageFileName != null) {
				String localInsightImageFilePath = Utility
						.normalizePath(AssetUtility.getProjectVersionFolder(project.getProjectName(), projectId) + "/"
								+ insightId + "/" + newImageFileName);
				classLogger.info("Pushing insight image from local={} to remote={}",
						Utility.cleanLogString(localInsightImageFilePath),
						Utility.cleanLogString(storageInsightFolder));
				storageCopyToStorage(localInsightImageFilePath, storageInsightFolder);
				classLogger.debug("Done pushing insight image from local={} to remote={}",
						Utility.cleanLogString(localInsightImageFilePath),
						Utility.cleanLogString(storageInsightFolder));
			} else {
				classLogger.info("No new insight image to add to remote");
			}
		} finally {
		}
	}

	/*
	 * User
	 */

	@Override
	public void pullUserAsset(String projectId, boolean projectAlreadyLoaded) throws IOException, InterruptedException {
		// the project's lock is held for the whole pull, so the files are never
		// downloaded while a push uploads them or a load reads them
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			IProject project = null;
			String alias = null;
			if (projectAlreadyLoaded) {
				project = InternalUtility.getUserAssetProject(projectId);
				if (project == null) {
					throw new IllegalArgumentException("User asset project not found...");
				}
				alias = project.getProjectName();
			} else {
				alias = UserAssetUtils.ASSET_APP_NAME;
			}

			// We need to pull the folder alias__projectId and the file
			// alias__projectId.smss
			String aliasAndUserAssetId = SmssUtilities.getUniqueName(alias, projectId);
			String localUserAndAssetFolder = EngineUtility.getUserFolder() + FILE_SEPARATOR + aliasAndUserAssetId;

			// Close the user asset project so that we can pull without file locks
			try {
				if (project != null) {
					UploadUtilities.removeProjectExcludingSMSSFromDIHelper(projectId);
					project.close();
				}

				// Make the user asset directory (if it doesn't already exist)
				File localUserAndAssetF = new File(localUserAndAssetFolder);
				if (!localUserAndAssetF.exists() || !localUserAndAssetF.isDirectory()) {
					localUserAndAssetF.mkdir();
				}

				pullUserAssetFilesAndRecordResult(projectId, localUserAndAssetFolder);
			} finally {
				// Re-open the project
				if (projectAlreadyLoaded) {
					InternalUtility.getUserAssetProject(projectId);
				}
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Downloads the folder and the smss file of a user's asset project, and records
	 * whether that failed, for {@link #didLastUserAssetPullFail(String)}. The
	 * caller holds the project's lock.
	 *
	 * @param projectId            the user's asset project
	 * @param localUserAssetFolder the project's folder on this node
	 * @throws IOException          if storage cannot be read, or a stored file
	 *                              could not be downloaded
	 * @throws InterruptedException if the download is interrupted
	 */
	private static void pullUserAssetFilesAndRecordResult(String projectId, String localUserAssetFolder)
			throws IOException, InterruptedException {
		String storageUserAssetFolder = USER_CONTAINER_PREFIX + projectId;
		String storageSmssFolder = USER_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;
		boolean succeeded = false;
		try {
			// Pull the contents of the project folder before the smss
			classLogger.info("Pulling user asset from remote={} to target={}", storageUserAssetFolder,
					localUserAssetFolder);
			storageSyncStorageToLocalRequireAllFiles(storageUserAssetFolder, localUserAssetFolder);
			classLogger.debug("Done pulling from remote={} to target={}", storageUserAssetFolder, localUserAssetFolder);

			// Now pull the smss
			classLogger.info("Pulling smss from remote={} to target={}", storageSmssFolder,
					EngineUtility.getUserFolder());
			// THIS MUST BE COPY AND NOT SYNC
			// TO AVOID DELETING EVERYTHING IN THE USER FOLDER
			storageCopyToLocalRequireAllFiles(storageSmssFolder, EngineUtility.getUserFolder());
			classLogger.debug("Done pulling from remote={} to target={}", storageSmssFolder,
					EngineUtility.getUserFolder());
			succeeded = true;
		} finally {
			if (succeeded) {
				failedUserAssetPulls.remove(projectId);
			} else {
				failedUserAssetPulls.add(projectId);
			}
		}
	}

	/**
	 * Whether the last pull of a user's asset project to this node failed, which
	 * can leave stored files out of it. Such a project is not pushed until a pull
	 * succeeds, since a push deletes the stored files that this node does not have.
	 *
	 * @param projectId the user's asset project
	 * @return true when the last pull failed, and false when it succeeded or when
	 *         this node has not pulled the project
	 */
	public static boolean didLastUserAssetPullFail(String projectId) {
		return failedUserAssetPulls.contains(projectId);
	}

	private static void throwIfLastUserAssetPullFailed(String projectId) throws UserAssetPushBlockedException {
		if (didLastUserAssetPullFail(projectId)) {
			throw new UserAssetPushBlockedException(projectId);
		}
	}

	@Override
	public void pushUserAsset(String projectId) throws IOException, InterruptedException {
		// the project's lock is held from before the project is looked up, so a push
		// always closes and uploads the project as the last pull or push left it
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			IProject project = InternalUtility.getUserAssetProject(projectId);
			if (project == null) {
				throw new IllegalArgumentException("User asset project not found...");
			}
			// checked after the lookup, which pulls a project that is not open yet
			throwIfLastUserAssetPullFailed(projectId);

			// We need to push the folder alias__projectId and the file
			// alias__projectId.smss
			String alias = project.getProjectName();
			String aliasAndUserAssetId = alias + "__" + projectId;
			String localUserAssetFolder = EngineUtility.getUserFolder() + FILE_SEPARATOR + aliasAndUserAssetId;
			String localSmssFileName = aliasAndUserAssetId + ".smss";
			String localSmssFilePath = EngineUtility.getUserFolder() + FILE_SEPARATOR + localSmssFileName;

			String storageUserAssetFolder = USER_CONTAINER_PREFIX + projectId;
			String storageSmssFolder = USER_CONTAINER_PREFIX + projectId + SMSS_POSTFIX;

			try {
				UploadUtilities.removeProjectExcludingSMSSFromDIHelper(projectId);
				project.close();

				storageSyncLocalToStorage(localUserAssetFolder, storageUserAssetFolder);
				storageCopyToStorage(localSmssFilePath, storageSmssFolder);
			} finally {
				try {
					// Re-open the project
					InternalUtility.getUserAssetProject(projectId);
				} catch (Exception e) {
					classLogger.error("Failed to reopen user asset project {} after pushUserAsset.", projectId, e);
				}
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Uploads the smss file of a user's asset project to cloud storage, and nothing
	 * else of the project. The project stays as it is on this node, open or not.
	 *
	 * @param projectId the user's asset project
	 * @throws UserAssetPushBlockedException if the project's last pull to this node
	 *                                       failed
	 * @throws IOException                   if the upload fails
	 * @throws InterruptedException          if the upload is interrupted
	 * @deprecated 2026-12-22. Only
	 *             {@link prerna.cluster.util.ClusterUtil#pushUserAssetSmss(String)}
	 *             uses it, for
	 *             {@link prerna.util.InternalUtility#readOrRepairUserAssetSmss(String, String)}
	 *             to upload a user asset smss file it repaired. Remove it together
	 *             with both, and with
	 *             {@link prerna.util.InternalUtility#readSmssThatNamesAProject(java.io.File)}.
	 *             The javadoc of the repair method says when that is possible.
	 *             {@link #pushUserAsset(String)} uploads the smss file with the
	 *             rest of the project
	 */
	@Deprecated
	public void pushUserAssetSmss(String projectId) throws IOException, InterruptedException {
		String localSmssFilePath = EngineUtility.getUserFolder() + FILE_SEPARATOR
				+ SmssUtilities.getUniqueName(UserAssetUtils.ASSET_APP_NAME, projectId) + ".smss";
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			throwIfLastUserAssetPullFailed(projectId);
			storageCopyToStorage(localSmssFilePath, USER_CONTAINER_PREFIX + projectId + SMSS_POSTFIX);
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Downloads one folder of a user's asset project into a local folder of the
	 * caller's. The asset project on this node is neither loaded nor written, so
	 * this can read another user's folder while they are saving to it.
	 *
	 * @param projectId           the user's asset project
	 * @param storageRelativePath the folder inside it, such as
	 *                            app_root/version/assets/reports
	 * @param localFolderPath     the local folder its files are copied into
	 * @throws IOException          if storage cannot be read, or a stored file
	 *                              could not be downloaded
	 * @throws InterruptedException if the download is interrupted
	 */
	public void pullUserAssetFolder(String projectId, String storageRelativePath, String localFolderPath)
			throws IOException, InterruptedException {
		if (projectId == null || projectId.isBlank() || storageRelativePath == null || storageRelativePath.isBlank()
				|| (projectId + "/" + storageRelativePath).replace("\\", "/").contains("..")) {
			throw new IllegalArgumentException("The user asset folder is outside the user's asset project");
		}
		// copy, not sync, and never into the user's own folder: a sync there deletes
		// what they have saved on this node and not pushed yet
		storageCopyToLocalRequireAllFiles(USER_CONTAINER_PREFIX + projectId + "/" + storageRelativePath,
				localFolderPath);
	}

	// the path has to be below the base folder,
	// never the base folder itself or outside it
	private static void requireInsideFolder(String baseFolder, String path) {
		Path base = Paths.get(Utility.normalizePath(baseFolder)).toAbsolutePath().normalize();
		Path target = Paths.get(Utility.normalizePath(path)).toAbsolutePath().normalize();
		if (!target.startsWith(base) || target.equals(base)) {
			classLogger.warn("Refused an engine path outside {}: {}", base, Utility.cleanLogString(path));
			throw new IllegalArgumentException("The engine folder is outside the engine base folder");
		}
	}

	/**
	 * Rooms
	 */

	/**
	 * 
	 * @param roomId
	 * @throws IOException
	 * @throws InterruptedException
	 */
	public void pullRoomFolderFromCloud(String roomId) throws IOException, InterruptedException {
		String localFolderPath = Room.roomFolderPath(roomId);
		// copy, not sync - a sync deletes local files that are missing on the cloud
		// side, which wipes in-flight session state mid turn when the cloud is empty.
		storageCopyToLocal(ROOM_CONTAINER_PREFIX + roomId, localFolderPath);
	}

	/**
	 * 
	 * @param roomId
	 * @throws IOException
	 * @throws InterruptedException
	 */
	public void pushRoomFolderToCloud(String roomId) throws IOException, InterruptedException {
		String localFolderPath = Room.roomFolderPath(roomId);

		if (Utility.folderIsNotEmpty(localFolderPath)) {
			storageSyncLocalToStorage(localFolderPath, ROOM_CONTAINER_PREFIX + roomId);
		}
	}

	/**
	 * Makes one folder inside a room's folder the same in cloud storage as it is on
	 * this node. Files this node does not have are deleted from storage in that
	 * folder only, so the rest of the room is safe when another node wrote to it
	 * since. Does nothing when this node does not have the folder.
	 *
	 * @param roomId         the room
	 * @param relativeFolder the folder's path inside the room's folder
	 * @throws IOException          if storage cannot be written
	 * @throws InterruptedException if the upload is interrupted
	 */
	public void pushRoomSubfolderToCloud(String roomId, String relativeFolder)
			throws IOException, InterruptedException {
		Path roomFolder = Paths.get(Room.roomFolderPath(roomId)).toAbsolutePath().normalize();
		Path folder = roomFolder.resolve(relativeFolder).normalize();
		if (!folder.startsWith(roomFolder) || folder.equals(roomFolder)) {
			throw new IllegalArgumentException("The folder is not inside the room's folder");
		}
		if (Files.isDirectory(folder)) {
			String storageFolder = roomFolder.relativize(folder).toString().replace("\\", "/");
			storageSyncLocalToStorage(folder.toString(), ROOM_CONTAINER_PREFIX + roomId + "/" + storageFolder);
		}
	}

	// utility methods

	/**
	 * 
	 * @param directory
	 * @return
	 */
	protected List<String> getSqlLiteFile(String directory) {
		File dir = new File(directory);
		List<String> sqlFiles = new ArrayList<>();
		// search dir for .sqlite files
		for (File file : dir.listFiles()) {
			if (file.getName().endsWith((".sqlite"))) {
				sqlFiles.add(file.getName());
			}
		}
		if (sqlFiles.size() > 1) {
			if (sqlFiles.contains("insights_database.sqlite")) {
				sqlFiles.remove("insights_database.sqlite");
			}
		}
		if (sqlFiles.size() > 1) {
			classLogger.warn("Found multiple sqlite files. Only expecting 1 for database");
			classLogger.warn("Found multiple sqlite files. Only expecting 1 for database");
			classLogger.warn("Found multiple sqlite files. Only expecting 1 for database");
			classLogger.warn("Found multiple sqlite files. Only expecting 1 for database");
		}
		return sqlFiles;
	}

	/**
	 * 
	 * @param directory
	 * @return
	 */
	protected List<String> getH2File(String directory) {
		File dir = new File(directory);
		List<String> sqlFiles = new ArrayList<>();
		// search dir for .sqlite files
		for (File file : dir.listFiles()) {
			if (file.getName().endsWith((".mv.db"))) {
				sqlFiles.add(file.getName());
			}
		}
		if (sqlFiles.size() > 1) {
			if (sqlFiles.contains("insights_database.mv.db")) {
				sqlFiles.remove("insights_database.mv.db");
			}
		}
		if (sqlFiles.size() > 1) {
			classLogger.warn("Found multiple h2 files. Only expecting 1 for database");
			classLogger.warn("Found multiple h2 files. Only expecting 1 for database");
			classLogger.warn("Found multiple h2 files. Only expecting 1 for database");
			classLogger.warn("Found multiple h2 files. Only expecting 1 for database");
		}
		return sqlFiles;
	}

	/**
	 * 
	 * @param project
	 * @param specificProjectFolder
	 * @return
	 */
	protected String getInsightDB(IProject project, String specificProjectFolder) {
		String insightDbName = getInsightDbFileName(project.getInsightDatabase().getDbType());
		File dir = new File(specificProjectFolder);
		for (File file : dir.listFiles()) {
			if (file.getName().equalsIgnoreCase(insightDbName)) {
				return file.getName();
			}
		}
		throw new IllegalArgumentException("There is no insight database for project: " + project.getProjectName());
	}

	/**
	 * Name the file a project's insights database of the given type is kept in, in
	 * the project folder and in cloud storage.
	 *
	 * @param insightDbType the insights database type
	 * @return insights_database.mv.db for H2, insights_database.sqlite otherwise
	 */
	private static String getInsightDbFileName(RdbmsTypeEnum insightDbType) {
		return insightDbType == RdbmsTypeEnum.H2_DB ? "insights_database.mv.db" : "insights_database.sqlite";
	}

	@Override
	public Map<String, List<String>> listAllContainersByBucket() throws IOException, InterruptedException {
		Map<String, List<String>> allBuckets = new HashMap<String, List<String>>();
		try {

			List<String> buckets = Arrays.asList(DATABASE_BLOB, STORAGE_BLOB, MODEL_BLOB, VECTOR_BLOB, FUNCTION_BLOB,
					VENV_BLOB, PROJECT_BLOB);

			for (String b : buckets) {
				List<String> cloudFiles = storageList(b);
				allBuckets.put(b, cloudFiles);
			}
		} finally {
		}

		return allBuckets;
	}

}
