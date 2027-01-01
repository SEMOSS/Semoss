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
package prerna.engine.api;

import java.util.List;
import java.util.Map;

import prerna.auth.AccessPermissionEnum;
import prerna.engine.impl.storage.IncompleteDownloadException;
import prerna.engine.impl.storage.StorageSyncStatus;
import prerna.logging.IgnoreEngineLogging;

/**
 * An engine that keeps files, such as a bucket in the cloud, an SFTP server or
 * a folder on the server. Paths in storage use forward slashes and start at the
 * root the engine is set up with.
 */
public interface IStorageEngine extends IEngine {

	// this is what the FE sends for the type of storage we are creating
	// as a result, cannot be a key in the smss file
	String STORAGE_TYPE = "STORAGE_TYPE";

	/**
	 * The kind of storage this engine connects to.
	 *
	 * @return the kind, such as {@link StorageTypeEnum#S3}
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	StorageTypeEnum getStorageType();

	/**
	 * The bucket the storage keeps its files in, for the kinds of storage that have
	 * one, such as S3 or Google Cloud Storage.
	 *
	 * @return the bucket name, or null when the storage has no bucket
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default String getBucketName() {
		return null;
	}

	/**
	 * Lists the names of the files and folders directly in a storage folder. The
	 * name of a folder ends with a slash.
	 *
	 * @param path the storage folder
	 * @return the names, without the folder in front
	 * @throws Exception if storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String> list(String path) throws Exception;

	/**
	 * Lists the files and folders directly in a storage folder with their details,
	 * such as {@code Name}, {@code Size}, {@code ModTime} and {@code IsDir}.
	 *
	 * @param path the storage folder
	 * @return one map per file or folder
	 * @throws Exception if storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<Map<String, Object>> listDetails(String path) throws Exception;

	/**
	 * List all versions of a specific object in storage. Only supported by engines
	 * with versioning enabled.
	 * 
	 * @param storagePath the path to the object in storage
	 * @return a list of version details (versionId, lastModified, size, isLatest)
	 * @throws Exception if listing fails
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default List<Map<String, Object>> listVersions(String storagePath) throws Exception {
		throw new UnsupportedOperationException("Object versioning is not supported by this storage engine");
	}

	/**
	 * Mirrors a local folder up to storage, skipping files that are already there
	 * unchanged.
	 *
	 * @param localPath   the local folder
	 * @param storagePath the storage folder
	 * @param metadata    metadata to attach to the uploaded objects, or null
	 * @return the outcome, so a sync where some files failed can be told apart from
	 *         one that fully worked. See StorageSyncStatus for how complete the
	 *         file lists are per engine
	 * @throws Exception if the local folder or storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	StorageSyncStatus syncLocalToStorage(String localPath, String storagePath, Map<String, Object> metadata)
			throws Exception;

	/**
	 * Mirrors a storage folder down to a local folder. Engines that download file
	 * by file log a file they cannot download and carry on with the others. Use
	 * {@link #syncStorageToLocalRequireAllFiles(String, String)} when a missing
	 * file has to be an error.
	 *
	 * @param storagePath the storage folder
	 * @param localPath   the local folder
	 * @throws Exception if storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	void syncStorageToLocal(String storagePath, String localPath) throws Exception;

	/**
	 * Mirrors a storage folder down to a local folder, as
	 * {@link #syncStorageToLocal(String, String)} does, and throws when a stored
	 * file could not be downloaded. Use it for a folder that is pushed back later,
	 * since the push deletes the stored files that the folder does not have.
	 * <p>
	 * A storage folder that is empty or does not exist has no files to download, so
	 * it is not an error.
	 *
	 * @param storagePath the storage folder
	 * @param localPath   the local folder
	 * @throws IncompleteDownloadException   if a stored file could not be
	 *                                       downloaded. The other files are in the
	 *                                       local folder
	 * @throws UnsupportedOperationException if the engine cannot tell which files
	 *                                       it did not download
	 * @throws Exception                     if storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default void syncStorageToLocalRequireAllFiles(String storagePath, String localPath) throws Exception {
		throw new UnsupportedOperationException(
				"syncStorageToLocalRequireAllFiles is not supported by this storage engine");
	}

	/**
	 * Copy a local file or folder to a storage folder path. Returns the version
	 * identifier if the underlying storage has versioning enabled, or null if
	 * versioning is not supported/enabled.
	 * 
	 * @param localFilePath     the one local file or folder to upload; a comma is
	 *                          part of its name
	 * @param storageFolderPath the destination path in storage
	 * @param metadata          optional metadata to attach to the uploaded objects
	 * @return the version identifier or null if not available
	 * @throws Exception if the upload fails
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	String copyToStorage(String localFilePath, String storageFolderPath, Map<String, Object> metadata) throws Exception;

	/**
	 * Copies the latest version of a storage file or folder into a local folder.
	 *
	 * @param storageFilePath the storage file or folder
	 * @param localFolderPath the local folder its files are copied into
	 * @throws Exception if storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default void copyToLocal(String storageFilePath, String localFolderPath) throws Exception {
		copyToLocal(storageFilePath, localFolderPath, null);
	}

	/**
	 * Copies a storage file or folder into a local folder, as
	 * {@link #copyToLocal(String, String)} does, and throws when a stored file
	 * could not be downloaded. A path that nothing is stored under has no files to
	 * download, so it is not an error.
	 *
	 * @param storageFilePath the storage file or folder
	 * @param localFolderPath the local folder its files are copied into
	 * @throws IncompleteDownloadException   if a stored file could not be
	 *                                       downloaded. The other files are in the
	 *                                       local folder
	 * @throws UnsupportedOperationException if the engine cannot tell which files
	 *                                       it did not download
	 * @throws Exception                     if storage cannot be read
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default void copyToLocalRequireAllFiles(String storageFilePath, String localFolderPath) throws Exception {
		throw new UnsupportedOperationException("copyToLocalRequireAllFiles is not supported by this storage engine");
	}

	/**
	 * Copy a specific version of a file from storage to local.
	 * 
	 * @param storageFilePath the path to the file in storage
	 * @param localFolderPath the local folder to download to
	 * @param versionId       the version identifier used by the storage system
	 * @throws Exception if the operation is not supported or fails
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	void copyToLocal(String storageFilePath, String localFolderPath, String versionId) throws Exception;

	/**
	 * Deletes a file, or a folder and everything under it. Equivalent to
	 * deleteFromStorage(storagePath, false): empty folders are allowed to disappear
	 * rather than being kept as placeholders.
	 *
	 * @param storagePath object key or folder to delete
	 * @throws Exception if the delete fails
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	default void deleteFromStorage(String storagePath) throws Exception {
		deleteFromStorage(storagePath, false);
	}

	/**
	 * Deletes a file, or a folder and everything under it.
	 *
	 * @param storagePath          object key or folder to delete
	 * @param leaveFolderStructure true to keep the folders the deleted files were
	 *                             in, as empty ones
	 * @throws Exception if the delete fails
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void deleteFromStorage(String storagePath, boolean leaveFolderStructure) throws Exception;

	/**
	 * Deletes a folder and everything under it.
	 *
	 * @param storageFolderPath the storage folder
	 * @throws Exception if the delete fails
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void deleteFolderFromStorage(String storageFolderPath) throws Exception;

	/**
	 * Reads a blob/file from storage directly into memory as a byte array.
	 * 
	 * @param storagePath the path to the file in storage
	 * @return the file contents as a byte array
	 * @throws Exception if the operation is not supported or fails
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default byte[] readBlobToMemory(String storagePath) throws Exception {
		throw new UnsupportedOperationException("readBlobToMemory is not supported by this storage engine");
	}

	/**
	 * Update the metadata for a specific blob/file.
	 *
	 * @param storagePath the path to the file in storage
	 * @param metadata    the metadata to add to the blob/file
	 * @throws Exception if the operation is not supported or fails
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	default void updateBlobMetadata(String storagePath, Map<String, Object> metadata) throws Exception {
		throw new UnsupportedOperationException("updateBlobMetadata is not supported by this storage engine");
	}

	/**
	 * The externally-addressable URI for a path in this storage (e.g.
	 * "gs://bucket/path" for GCS), for handing to a third party that needs to
	 * read/write the location directly rather than through this engine (e.g. Vertex
	 * AI's own batch prediction service). It names the location only and holds no
	 * credential.
	 *
	 * @param storagePath the path to the file/folder in storage
	 * @return the external URI for that path
	 * @throws Exception if the operation is not supported or fails
	 */
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default String toExternalUri(String storagePath) throws Exception {
		throw new UnsupportedOperationException("toExternalUri is not supported by this storage engine");
	}

}
