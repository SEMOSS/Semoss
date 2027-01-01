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
package prerna.engine.impl.storage;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobContainerItem;
import com.azure.storage.blob.models.BlobContainerItemProperties;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobItemProperties;
import com.azure.storage.blob.models.BlobListDetails;
import com.azure.storage.blob.models.BlobProperties;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.models.ParallelTransferOptions;
import com.azure.storage.blob.options.BlobUploadFromFileOptions;

import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.util.Utility;

/**
 * Storage engine for Azure Blob Storage. It signs in with a connection string,
 * a SAS url, or the managed identity of the server. The first segment of a
 * storage path is the container, except with a SAS url that names a container:
 * that container is then the root, and paths are relative to it.
 */
public class AzureBlobStorageEngine extends AbstractStorageEngine {

	private static final Logger classLogger = LogManager.getLogger(AzureBlobStorageEngine.class);

	public static final String AZ_CONN_STRING = "AZ_CONN_STRING";
	// alternatives to a connection string, for accounts that do not hand one out
	public static final String AZ_ACCOUNT_NAME = "AZ_ACCOUNT_NAME";
	public static final String AZ_SAS_URL = "SAS_URL";
	public static final String AZ_USE_MSI = "AZ_USE_MSI";

	// block size and concurrency match rclone's azureblob defaults
	// (--azureblob-chunk-size 4Mi, --azureblob-upload-concurrency 16). rclone has
	// no equivalent of a single upload cutoff, so that stays at the Azure sdk's own
	// default of 256Mi - meaning blocks only come into play for genuinely large
	// files, and the concurrency below is not multiplied across a folder of small
	// ones
	private static final long UPLOAD_BLOCK_SIZE_BYTES = 4L * 1024 * 1024;
	private static final long SINGLE_UPLOAD_SIZE_BYTES = 256L * 1024 * 1024;
	private static final int UPLOAD_BLOCK_CONCURRENCY = 16;

	// followed by the path the caller gave
	private static final String NO_BLOB_FOR_VERSION = "A version id only applies to a single blob that is in storage, "
			+ "and there is none at: ";

	private transient String connectionString = null;
	private transient String accountName = null;
	private transient String sasUrl = null;
	private transient boolean useMsi = false;
	private transient BlobServiceClient blobServiceClient;

	// set only when the SAS url names a container, which pins this engine to that
	// one container instead of the whole account. See parseSasUrl
	private String sasContainerName = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		migrateLegacyProperties(smssProp);

		this.connectionString = smssProp.getProperty(AZ_CONN_STRING);
		this.accountName = smssProp.getProperty(AZ_ACCOUNT_NAME);
		this.sasUrl = smssProp.getProperty(AZ_SAS_URL);
		this.useMsi = Boolean.parseBoolean(smssProp.getProperty(AZ_USE_MSI, "false"));

		boolean hasConnectionString = this.connectionString != null && !this.connectionString.trim().isEmpty();
		boolean hasSasUrl = this.sasUrl != null && !this.sasUrl.trim().isEmpty();
		boolean hasAccountName = this.accountName != null && !this.accountName.trim().isEmpty();
		if (!hasConnectionString && !hasSasUrl && !(this.useMsi && hasAccountName)) {
			classLogger.error("Azure Blob engine has no usable credentials, cannot initialize the client.");
			throw new IllegalStateException("Set one of " + AZ_CONN_STRING + ", " + AZ_SAS_URL + ", or " + AZ_USE_MSI
					+ " with " + AZ_ACCOUNT_NAME + ".");
		}
		createServiceClient();
	}

	/**
	 * Builds a connection string out of the account name and the primary key when
	 * the smss has those two and no connection string. Does nothing when a
	 * connection string is set or one of the two is missing.
	 *
	 * Account name plus key is the only pair that has to be converted. Managed
	 * identity and SAS url are read directly by createServiceClient, so they need
	 * nothing here.
	 *
	 * @param smssProp the properties being opened, updated in place
	 */
	protected void migrateLegacyProperties(Properties smssProp) {
		String current = smssProp.getProperty(AZ_CONN_STRING);
		if (current != null && !current.trim().isEmpty()) {
			return;
		}

		String legacyAccountName = smssProp.getProperty(AZ_ACCOUNT_NAME);
		String primaryKey = smssProp.getProperty(RCloneAzureBlobStorageEngine.AZ_PRIMARY_KEY);
		if (legacyAccountName != null && !legacyAccountName.trim().isEmpty() && primaryKey != null
				&& !primaryKey.trim().isEmpty()) {
			smssProp.put(AZ_CONN_STRING, "DefaultEndpointsProtocol=https;AccountName=" + legacyAccountName.trim()
					+ ";AccountKey=" + primaryKey.trim() + ";EndpointSuffix=core.windows.net");
			classLogger.warn(
					"Azure Blob engine is still configured with {} and {}. Building a connection string from them for "
							+ "now, but the smss should be updated to set {}.",
					AZ_ACCOUNT_NAME, RCloneAzureBlobStorageEngine.AZ_PRIMARY_KEY, AZ_CONN_STRING);
		}
	}

	/**
	 * Builds the service client from whichever credential the smss supplies.
	 *
	 * A connection string wins when present since it is the most specific. A SAS
	 * url carries its own signature, so it needs no separate credential. Managed
	 * identity needs the account name to know which endpoint to talk to, because
	 * unlike the other two it contains no address.
	 */
	public void createServiceClient() {
		BlobServiceClientBuilder builder = new BlobServiceClientBuilder();

		if (this.connectionString != null && !this.connectionString.trim().isEmpty()) {
			builder.connectionString(this.connectionString);
			classLogger.info("Azure Blob client using a connection string.");
		} else if (this.sasUrl != null && !this.sasUrl.trim().isEmpty()) {
			parseSasUrl(builder);
		} else {
			builder.endpoint("https://" + this.accountName.trim() + ".blob.core.windows.net")
					.credential(new DefaultAzureCredentialBuilder().build());
			classLogger.info("Azure Blob client using managed identity for account: {}", this.accountName);
		}

		this.blobServiceClient = builder.buildClient();
		classLogger.info("Azure Blob Service client created successfully.");
	}

	/**
	 * Points the builder at the account the SAS url belongs to and works out
	 * whether that SAS covers the whole account or a single container.
	 *
	 * The url path is what says which. An account level SAS is issued against the
	 * account itself and has no path
	 * (<code>https://acct.blob.core.windows.net/?sv=...&amp;ss=b&amp;srt=sco&amp;sig=...</code>),
	 * so the account stays the root of this engine and the first segment of every
	 * path is the container, the same as a connection string. A service SAS is
	 * issued against one container and names it in the path
	 * (<code>https://acct.blob.core.windows.net/mycontainer?sv=...&amp;sr=c&amp;sig=...</code>).
	 * That container becomes the root: listing "/" shows what is inside it rather
	 * than the containers in the account, which the token could not read anyway,
	 * and paths are relative to it rather than repeating its name.
	 *
	 * The endpoint handed to the builder is always the bare account, never the
	 * container. A service client built on a container url would glue the container
	 * name on twice as soon as it made a container client.
	 *
	 * @param builder the builder being configured
	 */
	private void parseSasUrl(BlobServiceClientBuilder builder) {
		String trimmedUrl = this.sasUrl.trim();
		URI uri;
		try {
			uri = new URI(trimmedUrl);
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException(AZ_SAS_URL + " is not a valid url", e);
		}

		String token = uri.getRawQuery();
		if (token == null || token.isEmpty()) {
			throw new IllegalArgumentException(
					AZ_SAS_URL + " has no token on it. Expected something like " + "https://<account>.blob.core."
							+ "windows.net/<container>?sv=...&sig=..., copied whole including the query string.");
		}

		String path = uri.getPath() == null ? "" : uri.getPath();
		while (path.startsWith("/")) {
			path = path.substring(1);
		}
		while (path.endsWith("/")) {
			path = path.substring(0, path.length() - 1);
		}
		if (!path.isEmpty()) {
			// a blob level SAS carries container/blob, so only the first segment is
			// the container
			int slashIndex = path.indexOf('/');
			this.sasContainerName = slashIndex < 0 ? path : path.substring(0, slashIndex);
		}

		try {
			builder.endpoint(new URI(uri.getScheme(), uri.getAuthority(), null, null, null).toString());
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException("Could not read the account out of " + AZ_SAS_URL, e);
		}
		builder.sasToken(token);

		if (this.sasContainerName == null) {
			classLogger.info("Azure Blob client using an account level SAS url, the root lists containers.");
		} else {
			classLogger.info("Azure Blob client using a SAS url scoped to container: {}. The root of this engine is "
					+ "that container.", this.sasContainerName);
		}
	}

	/**
	 * Tells whether the credential reaches one container only.
	 *
	 * @return true when the SAS url names a container, so that container is the
	 *         root of this engine rather than the account
	 */
	private boolean isContainerScoped() {
		return this.sasContainerName != null;
	}

	/**
	 * Container client for a path being written to, creating the container when it
	 * is not there yet.
	 *
	 * Writing is the only place this happens. A read or a delete against a missing
	 * container is a caller mistake worth surfacing, but a write cannot land
	 * without one, and callers that lay out a container per engine have no earlier
	 * point to create it. This is also what the rclone azureblob backend does on
	 * copy, so it keeps that behavior.
	 *
	 * @param containerName the container being written to
	 * @return the client, with the container guaranteed to exist
	 */
	private BlobContainerClient writableContainerClient(String containerName) {
		BlobContainerClient containerClient = this.blobServiceClient.getBlobContainerClient(containerName);
		if (containerClient.createIfNotExists()) {
			classLogger.debug("Created container: {}", containerName);
		}
		return containerClient;
	}

	/**
	 * The client for a container being copied out of, or null when there is no such
	 * container.
	 *
	 * Reading something that has never been written is a normal state rather than a
	 * mistake. A room folder is pulled before anything has ever been pushed for it,
	 * and a first pull of a project or engine is the same. On the other providers
	 * that already answers as an empty listing, because they keep one bucket that
	 * always exists and a folder is only a key prefix. Azure lays out a container
	 * per thing, so the same situation arrives as a 404 and has to be turned back
	 * into "nothing here yet".
	 *
	 * Deletes still go through the plain client, where naming a container that is
	 * not there is worth surfacing.
	 *
	 * @param containerName the container being read
	 * @return the client, or null when the container does not exist
	 */
	private BlobContainerClient readableContainerClient(String containerName) {
		BlobContainerClient containerClient = this.blobServiceClient.getBlobContainerClient(containerName);
		if (isContainerScoped()) {
			// the credential is pinned to this one container, so it is there, and
			// asking after it is not necessarily something the token may do
			return containerClient;
		}

		try {
			if (!containerClient.exists()) {
				classLogger.debug("Container {} does not exist yet, so there is nothing to copy from it",
						containerName);
				return null;
			}
		} catch (BlobStorageException e) {
			// not being allowed to ask is not the same as the container being absent,
			// so carry on and let the read itself report whatever is actually wrong
			classLogger.warn("Unable to check whether container {} exists, continuing with the read", containerName, e);
		}
		return containerClient;
	}

	@Override
	public StorageTypeEnum getStorageType() {
		return StorageTypeEnum.MICROSOFT_AZURE_BLOB_STORAGE;
	}

	@Override
	public List<String> list(String storagePath) throws BlobStorageException {
		List<Map<String, Object>> details = listDetails(storagePath);
		List<String> fileList = new ArrayList<>(details.size());
		for (Map<String, Object> item : details) {
			Object nameObj = item.get("Name");
			if (nameObj == null) {
				continue;
			}
			String name = nameObj.toString();
			boolean isDir = Boolean.TRUE.equals(item.get("IsDir"));
			fileList.add(isDir ? name + "/" : name);
		}
		return fileList;
	}

	@Override
	public List<Map<String, Object>> listDetails(String storagePath) throws BlobStorageException {
		List<Map<String, Object>> detailsList = new ArrayList<>();

		// a connection string points at an account, not a container, so the root of
		// this engine is the account and the containers in it are its folders. Every
		// path below the root carries its container as the first segment. A SAS url
		// scoped to one container is the exception - there the root is that container,
		// and listing containers is not something the token is allowed to do
		if (normalizeStoragePrefixPath(storagePath).isEmpty() && !isContainerScoped()) {
			try {
				return listContainers();
			} catch (BlobStorageException e) {
				if (e.getStatusCode() == 403) {
					// an account SAS still has to have been issued with the service
					// resource type and the list permission to do this
					throw new IllegalArgumentException("This engine's credential is not allowed to list the containers "
							+ "in the account. Name a container in the path, for example mycontainer/myfolder, or "
							+ "reissue the SAS with the service resource type and list permission.", e);
				}
				throw e;
			}
		}

		String[] containerAndPath = extractContainerAndPath(storagePath);
		String containerName = containerAndPath[0];
		String blobDirectory = normalizeStoragePrefixPath(containerAndPath[1]);
		String prefix = blobDirectory.isEmpty() ? "" : blobDirectory + "/";
		// what the caller asked for, which is what the paths handed back have to be
		// relative to. On an account scoped engine this still carries the container,
		// and dropping it would hand back paths that cannot be listed again
		String requestedPath = normalizeStoragePrefixPath(storagePath);

		BlobContainerClient containerClient = this.blobServiceClient.getBlobContainerClient(containerName);
		// ask for the metadata up front. Otherwise every file needs its own
		// getProperties call just to fill in this listing
		ListBlobsOptions listBlobsOptions = new ListBlobsOptions()
				.setDetails(new BlobListDetails().setRetrieveMetadata(true))
				.setPrefix(prefix.isEmpty() ? null : prefix);
		for (BlobItem blobItem : containerClient.listBlobsByHierarchy("/", listBlobsOptions, null)) {
			String itemPath = blobItem.getName();
			if (itemPath == null || itemPath.equals(prefix)) {
				continue;
			}
			String name = prefix.isEmpty() ? itemPath : itemPath.substring(prefix.length());
			if (name.endsWith("/")) {
				name = name.substring(0, name.length() - 1);
			}
			if (name.isEmpty() || name.contains("/")) {
				continue;
			}

			boolean isDir = Boolean.TRUE.equals(blobItem.isPrefix());
			Map<String, Object> blobMap = new HashMap<>();
			blobMap.put("Path", requestedPath.isEmpty() ? "/" + name : "/" + requestedPath + "/" + name);
			blobMap.put("Name", name);
			blobMap.put("IsDir", isDir);

			if (isDir) {
				blobMap.put("Size", 0L);
				blobMap.put("MimeType", "inode/directory");
				blobMap.put("ModTime", null);
				blobMap.put("Metadata", Collections.emptyMap());
			} else {
				BlobItemProperties properties = blobItem.getProperties();
				Map<String, String> metadata = blobItem.getMetadata();
				blobMap.put("Size", properties == null ? 0L : properties.getContentLength());
				blobMap.put("MimeType", properties == null ? null : properties.getContentType());
				blobMap.put("ModTime", properties == null || properties.getLastModified() == null ? null
						: properties.getLastModified().toString());
				blobMap.put("Metadata", (metadata == null || metadata.isEmpty()) ? Collections.emptyMap() : metadata);
			}
			detailsList.add(blobMap);
		}
		return detailsList;
	}

	@Override
	public List<Map<String, Object>> listVersions(String storagePath) throws Exception {
		List<Map<String, Object>> versions = new ArrayList<>();

		String[] containerAndPath = extractContainerAndPath(storagePath);
		String containerName = containerAndPath[0];
		String blobName = normalizeStoragePrefixPath(containerAndPath[1]);
		// versions belong to one blob, so a container or a folder is not something
		// this can answer for
		if (blobName.isEmpty()) {
			throw new IllegalArgumentException("Storage path '" + storagePath + "' does not name a blob. Versions "
					+ "belong to a single blob, for example mycontainer/myfolder/myfile.txt");
		}

		BlobContainerClient containerClient = this.blobServiceClient.getBlobContainerClient(containerName);
		ListBlobsOptions listBlobsOptions = new ListBlobsOptions()
				.setDetails(new BlobListDetails().setRetrieveVersions(true)).setPrefix(blobName);

		for (BlobItem blobItem : containerClient.listBlobs(listBlobsOptions, null)) {
			// a prefix listing also returns the siblings that merely start with the
			// same characters, so "file.txt" would drag in "file.txt.bak"
			if (!blobName.equals(blobItem.getName())) {
				continue;
			}

			BlobItemProperties properties = blobItem.getProperties();
			Map<String, Object> versionInfo = new LinkedHashMap<>();
			versionInfo.put("versionId", blobItem.getVersionId());
			versionInfo.put("lastModified", properties == null || properties.getLastModified() == null ? null
					: properties.getLastModified().toString());
			versionInfo.put("size", properties == null ? null : properties.getContentLength());
			// Azure sets this on the current version only and leaves it off the older
			// ones, so anything other than an explicit true is not the current one
			versionInfo.put("isLatest", Boolean.TRUE.equals(blobItem.isCurrentVersion()));
			versionInfo.put("key", blobItem.getName());
			versions.add(versionInfo);
		}

		// an account without versioning turned on returns the blob itself with no flag
		// and no version id, and that single blob is the current one
		if (versions.size() == 1 && versions.get(0).get("versionId") == null) {
			versions.get(0).put("isLatest", true);
		}

		return versions;
	}

	@Override
	public StorageSyncStatus syncLocalToStorage(String localPath, String storagePath, Map<String, Object> metadata)
			throws Exception {
		// Extract container and blob directory
		String[] containerAndPath = extractContainerAndPath(storagePath);
		String containerName = containerAndPath[0];
		String blobDirectory = containerAndPath[1];

		BlobContainerClient containerClient = writableContainerClient(containerName);
		Path localFilePath = Paths.get(localPath);

		List<String> uploadedFiles = new ArrayList<>();
		List<String> skippedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		boolean found = false;

		try {
			if (!Files.exists(localFilePath)) {
				throw new IllegalArgumentException("Invalid path: " + localPath);
			}

			boolean isFolder = Files.isDirectory(localFilePath);
			Path localBasePath = isFolder ? localFilePath : localFilePath.getParent();
			// only a folder says which blobs are extra, one file says nothing about the
			// other blobs in the directory
			if (isFolder) {
				syncStorageDeletion(containerClient, blobDirectory, localBasePath);
			}

			// one listing up front instead of asking about each blob individually
			Map<String, StoredObjectStat> alreadyStored = listStoredBlobs(containerClient, blobDirectory);

			List<Path> localFiles = listFilesToUpload(localFilePath);

			List<Callable<TransferOutcome>> transfers = new ArrayList<>(localFiles.size());
			for (Path file : localFiles) {
				String blobName = buildBlobName(blobDirectory, file, localBasePath);
				if (!needsUpload(file, alreadyStored.get(blobName))) {
					classLogger.debug("Skipping file (No changes detected): {}", blobName);
					skippedFiles.add(blobName);
					continue;
				}
				transfers.add(() -> {
					try {
						uploadBlob(containerClient, blobName, file, metadata);
						return new TransferOutcome(blobName, null);
					} catch (Exception e) {
						classLogger.error("Failed to upload file: {}", file, e);
						return new TransferOutcome(blobName, e);
					}
				});
			}

			for (TransferOutcome outcome : runTransfersInParallel(transfers)) {
				if (outcome.failure() == null) {
					uploadedFiles.add(outcome.fileKey());
				} else {
					failedFiles.add(outcome.fileKey());
				}
			}
			found = true;
		} catch (Exception e) {
			classLogger.error("Failed to sync {} to {}", localFilePath, Utility.cleanLogString(storagePath), e);
			throw e;
		}

		if (uploadedFiles.isEmpty()) {
			classLogger.debug("No files were uploaded.");
		} else {
			classLogger.debug("Successfully uploaded {} files to: {}", uploadedFiles.size(), storagePath);
		}
		if (!skippedFiles.isEmpty()) {
			classLogger.debug("Skipped {} unchanged files", skippedFiles.size());
		}
		if (!failedFiles.isEmpty()) {
			classLogger.error("Failed to sync: {}", failedFiles);
		}

		classLogger.debug(found ? "Sync completed successfully for: {}" : "No files found to sync for: {}",
				storagePath);

		return StorageSyncStatus.of(storagePath, uploadedFiles, skippedFiles, failedFiles);
	}

	@Override
	public void syncStorageToLocal(String storagePath, String localPath) throws Exception {
		syncStorageToLocalWithOutcomes(storagePath, localPath);
	}

	@Override
	public void syncStorageToLocalRequireAllFiles(String storagePath, String localPath) throws Exception {
		throwIfAnyFileFailed(storagePath, localPath, syncStorageToLocalWithOutcomes(storagePath, localPath));
	}

	/**
	 * Makes a local folder a mirror of a storage folder: new and changed files are
	 * downloaded, and local files that storage does not have are deleted. One file
	 * that fails does not stop the others.
	 *
	 * @param storagePath the storage folder
	 * @param localPath   the local folder
	 * @return what happened to each file that had to be downloaded
	 * @throws Exception if storage cannot be listed or the local folder cannot be
	 *                   written
	 */
	private List<TransferOutcome> syncStorageToLocalWithOutcomes(String storagePath, String localPath)
			throws Exception {
		// Extract container and blob directory
		String[] containerAndPath = extractContainerAndPath(storagePath);
		String containerName = containerAndPath[0];
		String blobDirectory = normalizeStoragePrefixPath(containerAndPath[1]);
		Path localDirectory = Paths.get(localPath);

		BlobContainerClient containerClient = readableContainerClient(containerName);
		Files.createDirectories(localDirectory); // Ensure local directory exists
		if (containerClient == null) {
			classLogger.debug("No files found to sync for: {}", storagePath);
			return Collections.emptyList();
		}

		Set<String> cloudFiles = new HashSet<>();
		List<String> downloadedFiles = new ArrayList<>(), failedFiles = new ArrayList<>();
		boolean found = false;

		List<Callable<TransferOutcome>> transfers = new ArrayList<>();
		for (BlobItem blobItem : containerClient
				.listBlobs(new ListBlobsOptions().setPrefix(blobDirectory.isEmpty() ? null : blobDirectory), null)) {
			String blobName = blobItem.getName();
			// the listing already carries size and last modified, so there is no need to
			// fetch each blob's properties separately
			BlobItemProperties properties = blobItem.getProperties();

			String relativePath = resolveRelativeStoragePath(blobName, blobDirectory);
			if (relativePath == null) {
				continue;
			}

			try {
				// a blob name can hold any characters, so check that its file is in the local
				// folder before anything is created for it
				Utility.resolveWithin(localDirectory, relativePath);
			} catch (IllegalArgumentException e) {
				classLogger.error("Failed to sync file: {}", Utility.cleanLogString(blobName), e);
				transfers.add(() -> new TransferOutcome(relativePath, e));
				continue;
			}
			Path localFilePath = localDirectory.resolve(relativePath.replace("/", File.separator));
			cloudFiles.add(localFilePath.toString());
			Files.createDirectories(localFilePath.getParent());

			if (Files.isDirectory(localFilePath)) {
				continue; // Skip directories
			}
			found = true;

			boolean fileExists = Files.exists(localFilePath);
			if (fileExists && properties != null && properties.getContentLength() != null
					&& properties.getLastModified() != null) {
				FileTime localModifiedTime = Files.getLastModifiedTime(localFilePath);
				if (properties.getContentLength() == Files.size(localFilePath)
						&& properties.getLastModified().toInstant().toEpochMilli() <= localModifiedTime.toMillis()) {
					continue;
				}
			}

			BlobClient blobClient = containerClient.getBlobClient(blobName);
			transfers.add(() -> {
				try {
					retryOperation(() -> downloadFile(blobClient, localFilePath), "Syncing file to local: " + blobName);
					classLogger.debug(fileExists ? "Updated file: {}" : "Downloaded new file: {}", localFilePath);
					return new TransferOutcome(blobName, null);
				} catch (Exception e) {
					classLogger.error("Failed to sync file: {}", blobName, e);
					// the rollback works off local paths, so report the relative one
					return new TransferOutcome(relativePath, e);
				}
			});
		}

		List<TransferOutcome> outcomes = runTransfersInParallel(transfers);
		for (TransferOutcome outcome : outcomes) {
			if (outcome.failure() == null) {
				downloadedFiles.add(outcome.fileKey());
			} else {
				failedFiles.add(outcome.fileKey());
			}
		}
		// Delete local files not present in Azure
		try (Stream<Path> stream = Files.walk(localDirectory)) {
			stream.filter(Files::isRegularFile).filter(localFile -> !cloudFiles.contains(localFile.toString()))
					.forEach(localFile -> {
						try {
							Files.delete(localFile);
							classLogger.debug("Deleted extra local file: {}", localFile);
						} catch (IOException e) {
							classLogger.error("Failed to delete extra file: {}", localFile, e);
						}
					});
		}

		// Delete Empty Directories Locally
		deleteLocalEmptyDirectories(localDirectory);

		if (downloadedFiles.isEmpty()) {
			classLogger.debug("No files were downloaded.");
		} else {
			classLogger.debug("Successfully downloaded files: {}", downloadedFiles);
		}
		if (!failedFiles.isEmpty()) {
			classLogger.error("Some files of {} failed to sync. Rolling back the downloads of {}",
					Utility.cleanLogString(storagePath), failedFiles);
			rollbackDownloads(failedFiles, localDirectory);
		}
		classLogger.debug(found ? "Sync completed successfully for: {}" : "No files found to sync for: {}",
				storagePath);
		return outcomes;
	}

	@Override
	public String copyToStorage(String localFilePath, String storageFolderPath, Map<String, Object> metadata)
			throws Exception {
		// Extract container and blob directory
		String[] containerAndPath = extractContainerAndPath(storageFolderPath);
		String containerName = containerAndPath[0];
		String blobDirectory = containerAndPath[1];

		List<String> uploadedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		Exception firstFailure = null;
		Path localPath = getLocalPath(localFilePath);
		if (!Files.exists(localPath)) {
			classLogger.error("File not found: {}", localPath);
			throw new FileNotFoundException("File not found: " + localPath.getFileName());
		}
		BlobContainerClient containerClient = writableContainerClient(containerName);

		// gather everything first so it can all go out together
		Map<Path, String> filesToUpload = new LinkedHashMap<>();
		if (Files.isDirectory(localPath)) {
			for (Path file : listFilesToUpload(localPath)) {
				filesToUpload.put(file, buildBlobName(blobDirectory, file, localPath));
			}
		} else {
			filesToUpload.put(localPath, buildBlobName(blobDirectory, localPath, localPath.getParent()));
		}

		List<Callable<TransferOutcome>> transfers = new ArrayList<>(filesToUpload.size());
		for (Map.Entry<Path, String> entry : filesToUpload.entrySet()) {
			Path file = entry.getKey();
			String blobName = entry.getValue();
			transfers.add(() -> {
				try {
					uploadBlob(containerClient, blobName, file, metadata);
					return new TransferOutcome(blobName, null);
				} catch (Exception e) {
					classLogger.error("Failed to upload file: {}", file, e);
					return new TransferOutcome(blobName, e);
				}
			});
		}

		for (TransferOutcome outcome : runTransfersInParallel(transfers)) {
			if (outcome.failure() == null) {
				uploadedFiles.add(outcome.fileKey());
			} else {
				failedFiles.add(outcome.fileKey());
				if (firstFailure == null) {
					firstFailure = outcome.failure();
				}
			}
		}
		if (!failedFiles.isEmpty()) {
			// an upload that fails stores nothing, so a blob that was there before keeps
			// its content and there is nothing to clean up
			throw new IOException("Could not upload " + failedFiles.size() + " of " + filesToUpload.size()
					+ " files to " + storageFolderPath + ": " + String.join(", ", failedFiles), firstFailure);
		}
		// Delete empty folder from azure storage (zero-byte blob)
		deleteEmptyBlobs(containerClient, blobDirectory);
		if (uploadedFiles.isEmpty()) {
			classLogger.debug("No files were uploaded.");
		} else {
			classLogger.debug("Successfully uploaded files: {}", uploadedFiles);
		}
		classLogger.debug("Copy completed successfully for: {}", storageFolderPath);
		return null;
	}

	@Override
	public void copyToLocal(String storageFilePath, String localFolderPath, String versionId) throws Exception {
		copyToLocalWithOutcomes(storageFilePath, localFolderPath, versionId);
	}

	@Override
	public void copyToLocalRequireAllFiles(String storageFilePath, String localFolderPath) throws Exception {
		throwIfAnyFileFailed(storageFilePath, localFolderPath,
				copyToLocalWithOutcomes(storageFilePath, localFolderPath, null));
	}

	/**
	 * Copies storage files or folders into a local folder, leaving out the files
	 * whose local copy is already as new. One file that fails does not stop the
	 * others.
	 *
	 * @param storageFilePath the storage files or folders, comma separated
	 * @param localFolderPath the local folder their files are copied into
	 * @param versionId       the version of the file to fetch, or null for the
	 *                        current one. With a version the path has to name one
	 *                        blob
	 * @return what happened to each file that had to be downloaded
	 * @throws IllegalArgumentException if a version is given and the path does not
	 *                                  name one blob in storage
	 * @throws Exception                if storage cannot be listed or the local
	 *                                  folder cannot be written
	 */
	private List<TransferOutcome> copyToLocalWithOutcomes(String storageFilePath, String localFolderPath,
			String versionId) throws Exception {
		// Extract container and blob directory
		String[] containerAndPath = extractContainerAndPath(storageFilePath);
		String containerName = containerAndPath[0];
		String blobDirectory = containerAndPath[1];
		BlobContainerClient containerClient = readableContainerClient(containerName);
		Path localDirectory = Paths.get(localFolderPath);
		List<String> paths = parseStorageObjectPaths(blobDirectory);
		if (paths.isEmpty()) {
			// a path that names only a container is a request for everything in it,
			// which is the shape the central cloud storage containers use. The parse
			// drops the empty string, so put it back rather than list nothing at all
			paths = Collections.singletonList("");
		}

		String requestedVersionId = versionId == null ? null : versionId.trim();
		boolean hasVersionId = requestedVersionId != null && !requestedVersionId.isEmpty();
		// a version id names one version of one blob, so there is nothing sensible to
		// do with it across a folder of them. Rejecting it is better than quietly
		// handing back the current version of everything under the path
		if (hasVersionId && (paths.size() != 1 || normalizeStoragePrefixPath(paths.get(0)).isEmpty())) {
			throw new IllegalArgumentException("A version id only applies to a single blob. Name the blob in the "
					+ "path, for example mycontainer/myfolder/myfile.txt");
		}

		// Ensure local directory exists
		Files.createDirectories(localDirectory);
		if (containerClient == null) {
			if (hasVersionId) {
				throw new IllegalArgumentException(NO_BLOB_FOR_VERSION + storageFilePath);
			}
			classLogger.debug("No files found to copy for: {}", storageFilePath);
			return Collections.emptyList();
		}

		List<String> downloadedFiles = new ArrayList<>(), failedFiles = new ArrayList<>();
		boolean found = false;

		List<Callable<TransferOutcome>> transfers = new ArrayList<>();
		for (String path : paths) {
			String requestedPath = normalizeStoragePrefixPath(path);
			Iterable<BlobItem> getBlobItems = requestedPath.isEmpty() ? containerClient.listBlobs()
					: containerClient.listBlobs(new ListBlobsOptions().setPrefix(requestedPath), null);

			for (BlobItem blobItem : getBlobItems) {
				String blobName = blobItem.getName();
				BlobClient blobClient = containerClient.getBlobClient(blobName);

				String relativePath = resolveRelativeStoragePath(blobName, requestedPath);
				// a version belongs to the one blob the path names, not to its siblings or to
				// what is below it
				if (relativePath == null || (hasVersionId && !blobName.equals(requestedPath))) {
					continue;
				}

				// the listing only carries current versions, so an older one is reached
				// by asking this blob for that version rather than by finding it here
				BlobClient sourceClient = hasVersionId ? blobClient.getVersionClient(requestedVersionId) : blobClient;
				String transferLabel = hasVersionId ? blobName + " version " + requestedVersionId : blobName;

				try {
					// a blob name can hold any characters, so check that its file is in the local
					// folder before anything is created for it
					Utility.resolveWithin(localDirectory, relativePath);
				} catch (IllegalArgumentException e) {
					classLogger.error("Failed to download: {}", Utility.cleanLogString(blobName), e);
					transfers.add(() -> new TransferOutcome(relativePath, e));
					continue;
				}
				Path localFilePath = localDirectory.resolve(relativePath.replace("/", File.separator));
				found = true;

				// a named version is always fetched, since the local timestamp says
				// nothing about which version is sitting there
				BlobItemProperties properties = blobItem.getProperties();
				Long storedLastModified = properties == null || properties.getLastModified() == null ? null
						: properties.getLastModified().toInstant().toEpochMilli();
				if (!hasVersionId && !needsDownload(localFilePath, storedLastModified)) {
					classLogger.debug("Skipping file (No changes detected): {}", blobName);
					continue;
				}

				// made here rather than inside the download so parallel tasks are not
				// racing to create the same parent
				Files.createDirectories(localFilePath.getParent());

				transfers.add(() -> {
					try {
						retryOperation(() -> downloadFile(sourceClient, localFilePath),
								"Downloading file: " + transferLabel);
						classLogger.debug("Downloaded file: {} -> {}", transferLabel, localFilePath);
						return new TransferOutcome(blobName, null);
					} catch (Exception e) {
						classLogger.error("Failed to download: {}", blobName, e);
						// the rollback works off local paths, so report the relative one
						return new TransferOutcome(relativePath, e);
					}
				});
			}
		}
		if (hasVersionId && transfers.isEmpty()) {
			throw new IllegalArgumentException(NO_BLOB_FOR_VERSION + storageFilePath);
		}

		List<TransferOutcome> outcomes = runTransfersInParallel(transfers);
		for (TransferOutcome outcome : outcomes) {
			if (outcome.failure() == null) {
				downloadedFiles.add(outcome.fileKey());
			} else {
				failedFiles.add(outcome.fileKey());
			}
		}

		if (downloadedFiles.isEmpty()) {
			classLogger.debug("No files were downloaded.");
		} else {
			classLogger.debug("Successfully downloaded files: {}", downloadedFiles);
		}
		if (!failedFiles.isEmpty()) {
			classLogger.error("Some files of {} failed to download. Rolling back the downloads of {}",
					Utility.cleanLogString(storageFilePath), failedFiles);
			rollbackDownloads(failedFiles, localDirectory);
		}
		classLogger.debug(found ? "Copy completed successfully for: {}" : "No files found to copy for: {}",
				storageFilePath);
		return outcomes;
	}

	@Override
	public void deleteFromStorage(String storagePath, boolean leaveFolderStructure) throws Exception {
		// Extract container and blob directory
		String[] containerAndPath = extractContainerAndPath(storagePath);
		String containerName = containerAndPath[0];
		String blobDirectory = normalizeStoragePrefixPath(containerAndPath[1]);

		List<String> deletedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		BlobContainerClient containerClient = this.blobServiceClient.getBlobContainerClient(containerName);
		// List all blobs for deletion
		Iterable<BlobItem> blobItems = blobDirectory.isEmpty() ? containerClient.listBlobs()
				: containerClient.listBlobs(new ListBlobsOptions().setPrefix(blobDirectory), null);
		boolean hasFilesToDelete = false;

		for (BlobItem blobItem : blobItems) {
			// compare against blobDirectory, not storagePath - storagePath still carries
			// the container name, which blob names never do, so nothing would match
			if (blobDirectory.isEmpty() || blobItem.getName().equals(blobDirectory)
					|| blobItem.getName().startsWith(blobDirectory + "/")) {

				hasFilesToDelete = true;
				String blobName = blobItem.getName();
				if (deleteBlob(containerClient, blobName)) {
					deletedFiles.add(blobName);
				} else {
					failedFiles.add(blobName);
				}
			}
		}
		classLogger.debug(
				hasFilesToDelete ? "Deletion process completed for: {}" : "No files found to delete in path: {}",
				storagePath);
		if (deletedFiles.isEmpty()) {
			classLogger.debug("No files were deleted.");
		} else {
			classLogger.debug("Successfully deleted files: {}", deletedFiles);
		}

		// Preserve folder structure if required. This comes before the retry, which
		// throws when a file still cannot be deleted
		if (leaveFolderStructure && !deletedFiles.isEmpty()) {
			preserveFolderStructure(containerClient, deletedFiles);
		}
		if (!failedFiles.isEmpty()) {
			classLogger.error("Some files of {} failed to delete. Retrying {}", Utility.cleanLogString(storagePath),
					failedFiles);
			retryDelete(failedFiles, containerClient);
		}
	}

	@Override
	public void deleteFolderFromStorage(String storageFolderPath) throws Exception {
		String[] containerAndPath = extractContainerAndPath(storageFolderPath);
		String containerName = containerAndPath[0];
		String blobDirectory = normalizeStoragePrefixPath(containerAndPath[1]);

		List<String> deletedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		BlobContainerClient containerClient = this.blobServiceClient.getBlobContainerClient(containerName);

		boolean folderExists = false;

		classLogger.debug(blobDirectory.isEmpty() ? "Blob directory is empty. Deleting all files in container: {}"
				: "Deleting folder: {}", blobDirectory.isEmpty() ? containerName : blobDirectory);

		// the trailing slash bounds the listing to this folder. A bare prefix of "dir"
		// also returns "dirty/..." and this method deletes everything it lists. An
		// empty path is still the whole container by design
		String prefix = blobDirectory.isEmpty() ? "" : blobDirectory + "/";

		Iterable<BlobItem> blobItems = prefix.isEmpty() ? containerClient.listBlobs()
				: containerClient.listBlobs(new ListBlobsOptions().setPrefix(prefix), null);

		for (BlobItem blobItem : blobItems) {
			String blobName = blobItem.getName();

			folderExists = true;
			try {
				retryOperation(() -> {
					BlobClient blobClient = containerClient.getBlobClient(blobName);
					if (blobClient.deleteIfExists()) {
						classLogger.debug("Deleted file: {}", blobName);
						deletedFiles.add(blobName);
					}
				}, "Deleting file: " + blobName);
			} catch (Exception e) {
				failedFiles.add(blobName);
				classLogger.error("Failed to delete file: {}", blobName, e);
			}
		}
		if (deletedFiles.isEmpty()) {
			classLogger.debug("No files were deleted.");
		} else {
			classLogger.debug("Successfully deleted files: {}", deletedFiles);
		}
		if (!failedFiles.isEmpty()) {
			classLogger.error("Some files of {} failed to delete. Retrying {}",
					Utility.cleanLogString(storageFolderPath), failedFiles);
			retryDelete(failedFiles, containerClient);
		}
		classLogger.debug(folderExists ? "Successfully deleted folder: {}" : "No files found in directory: {}",
				folderExists ? storageFolderPath : blobDirectory);
	}

	/**
	 * Writes one local file to a blob, always. Whether it needed writing is decided
	 * by the caller from a listing, not by asking the service about this one blob.
	 *
	 * Metadata rides along with the upload rather than being applied in a second
	 * call, and larger files are split into blocks that go out concurrently.
	 *
	 * @param containerClient the container being written to
	 * @param blobName        the blob to write
	 * @param file            the local file
	 * @param metadata        user metadata to attach, may be null
	 * @return the blob name written, for logging
	 */
	private String uploadBlob(BlobContainerClient containerClient, String blobName, Path file,
			Map<String, Object> metadata) {
		BlobClient blobClient = containerClient.getBlobClient(blobName);

		ParallelTransferOptions transferOptions = new ParallelTransferOptions()
				.setBlockSizeLong(UPLOAD_BLOCK_SIZE_BYTES).setMaxSingleUploadSizeLong(SINGLE_UPLOAD_SIZE_BYTES)
				.setMaxConcurrency(UPLOAD_BLOCK_CONCURRENCY);

		BlobUploadFromFileOptions uploadOptions = new BlobUploadFromFileOptions(file.toString())
				.setParallelTransferOptions(transferOptions);
		Map<String, String> flatMetadata = flattenMetadata(metadata);
		if (!flatMetadata.isEmpty()) {
			// attaching it here saves the extra setMetadata round trip per file
			uploadOptions.setMetadata(flatMetadata);
		}

		retryOperation(() -> {
			blobClient.uploadFromFileWithResponse(uploadOptions, null, null);
			classLogger.debug("Uploaded file: {}", blobName);
		}, "Uploading file: " + blobName);

		return blobName;
	}

	/**
	 * Builds the blob name for a local file under a blob directory.
	 *
	 * @param blobDirectory the folder inside the container, may be empty
	 * @param file          the local file
	 * @param basePath      the local folder the name is relative to
	 * @return the blob name to write
	 */
	private String buildBlobName(String blobDirectory, Path file, Path basePath) {
		String relativePath = Utility.normalizePath(basePath.relativize(file).toString()).trim();
		return blobDirectory.isEmpty() ? relativePath : Utility.normalizePath(blobDirectory + "/" + relativePath);
	}

	/**
	 * Snapshots what the container already holds under a prefix, so a sync can
	 * compare in memory instead of asking about each blob individually.
	 *
	 * @param containerClient the container to list
	 * @param blobDirectory   the folder inside it, may be empty for the whole
	 *                        container
	 * @return blob name to size and last modified
	 */
	private Map<String, StoredObjectStat> listStoredBlobs(BlobContainerClient containerClient, String blobDirectory) {
		String normalizedDirectory = normalizeStoragePrefixPath(blobDirectory);
		String prefix = normalizedDirectory.isEmpty() ? null : normalizedDirectory + "/";

		Map<String, StoredObjectStat> stored = new HashMap<>();
		try {
			for (BlobItem blobItem : containerClient.listBlobs(new ListBlobsOptions().setPrefix(prefix), null)) {
				BlobItemProperties properties = blobItem.getProperties();
				if (properties == null || properties.getContentLength() == null
						|| properties.getLastModified() == null) {
					continue;
				}
				stored.put(blobItem.getName(), new StoredObjectStat(properties.getContentLength(),
						properties.getLastModified().toInstant().toEpochMilli()));
			}
		} catch (BlobStorageException e) {
			// losing the listing only costs the skip optimization, so upload everything
			classLogger.warn("Unable to list {} before syncing, every file will be uploaded", blobDirectory, e);
			return Collections.emptyMap();
		}
		return stored;
	}

	/**
	 * Deletes one blob, with retries. A blob that does not exist counts as deleted,
	 * and a failure is logged rather than thrown.
	 *
	 * @param containerClient the container the blob is in
	 * @param blobName        the name of the blob
	 * @return false when every attempt failed
	 */
	private boolean deleteBlob(BlobContainerClient containerClient, String blobName) {
		try {
			retryOperation(() -> {
				BlobClient blobClient = containerClient.getBlobClient(blobName);
				if (blobClient.deleteIfExists()) {
					classLogger.debug("Deleted file: {}", blobName);
				}
			}, "Deleting file: " + blobName);
			return true;
		} catch (Exception e) {
			classLogger.error("Failed to delete file: {}", blobName, e);
			return false;
		}
	}

	/**
	 * Uploads a zero byte placeholder for the folder of each deleted file, so the
	 * folders still show when the container is browsed. Files at the root of the
	 * container have no folder and are left out.
	 *
	 * @param containerClient the container the files were in
	 * @param deletedFiles    the names of the deleted blobs
	 */
	private void preserveFolderStructure(BlobContainerClient containerClient, List<String> deletedFiles) {
		Set<String> folderPaths = deletedFiles.stream()
				.map(file -> file.contains("/") ? file.substring(0, file.lastIndexOf("/") + 1) : "")
				.filter(path -> !path.isEmpty()).collect(Collectors.toSet());

		folderPaths.forEach(folderPath -> {
			BlobClient folderBlobClient = containerClient.getBlobClient(folderPath);
			folderBlobClient.upload(new ByteArrayInputStream(new byte[0]), 0, true);
			classLogger.debug("Preserved folder structure: {}", folderPath);
		});
	}

	/**
	 * Cleans up the zero byte placeholders under a folder.
	 *
	 * @param containerClient the container being worked in
	 * @param storagePath     the folder to bound the cleanup to, empty for the
	 *                        whole container
	 */
	private void deleteEmptyBlobs(BlobContainerClient containerClient, String storagePath) {
		// bound to this folder, so placeholders of other folders stay. The trailing
		// slash matters, since a bare prefix of "dir" would also match "dirty/..."
		String normalizedPrefix = normalizeStoragePrefixPath(storagePath);
		String prefix = normalizedPrefix.isEmpty() ? "" : normalizedPrefix + "/";

		Iterable<BlobItem> blobItems = prefix.isEmpty() ? containerClient.listBlobs()
				: containerClient.listBlobs(new ListBlobsOptions().setPrefix(prefix), null);
		for (BlobItem blobItem : blobItems) {
			// the size is already on the listing, no need for a getProperties round trip
			// per blob
			Long contentLength = blobItem.getProperties() == null ? null : blobItem.getProperties().getContentLength();
			if (contentLength != null && isFolderPlaceholder(blobItem.getName(), contentLength)) {
				containerClient.getBlobClient(blobItem.getName()).delete();
				classLogger.debug("Deleted folder placeholder: {}", blobItem.getName());
			}
		}
	}

	/**
	 * Deletes the blobs under a folder that have no file at the same relative path
	 * in the local folder. A blob that cannot be deleted is logged and skipped.
	 *
	 * @param containerClient the container being synced to
	 * @param blobDirectory   the folder in the container, empty for the whole
	 *                        container
	 * @param localBasePath   the local folder the blobs are compared with
	 */
	private void syncStorageDeletion(BlobContainerClient containerClient, String blobDirectory, Path localBasePath) {
		// normalize the same way uploadBlob does, otherwise we list a prefix that does
		// not match the blobs we write
		String normalizedDirectory = normalizeStoragePrefixPath(blobDirectory);
		// the trailing slash bounds the listing to this folder. A bare prefix of "dir"
		// also returns "dirty/..." and none of those resolve to a local file, so every
		// one of them would look stale and get deleted
		String prefix = normalizedDirectory.isEmpty() ? "" : normalizedDirectory + "/";

		Iterable<BlobItem> blobItems = prefix.isEmpty() ? containerClient.listBlobs()
				: containerClient.listBlobs(new ListBlobsOptions().setPrefix(prefix), null);
		for (BlobItem blobItem : blobItems) {
			String blobName = blobItem.getName();
			// safe because listing by prefix only returns names that start with it
			String relativePath = blobName.substring(prefix.length());
			if (relativePath.isEmpty()) {
				// the zero byte placeholder for the folder itself, not a file
				continue;
			}
			Path localFilePath = localBasePath.resolve(relativePath.replace("/", File.separator)).normalize();

			try {
				// nothing local to match it, so it is stale. Size is deliberately not
				// part of this - an empty file the user uploaded is still a file, and
				// a placeholder has no local counterpart anyway
				if (!Files.exists(localFilePath)) {
					containerClient.getBlobClient(blobName).delete();
					classLogger.debug("Deleted storage file not found in local: {}", blobName);
				}
			} catch (Exception e) {
				classLogger.error("Failed to delete blob: {}", blobName, e);
			}
		}
	}

	/**
	 * Downloads a blob over the local file, then gives the file the blob's last
	 * modified time. The time comes from the download's own response, so a named
	 * version gets its own time rather than the current version's.
	 *
	 * @param client        the blob, or the version of it, to fetch
	 * @param localFilePath where to write it
	 */
	private void downloadFile(BlobClient client, Path localFilePath) {
		BlobProperties downloaded = client.downloadToFile(localFilePath.toString(), true);
		applyStoredLastModified(localFilePath, downloaded == null || downloaded.getLastModified() == null ? null
				: downloaded.getLastModified().toInstant().toEpochMilli());
	}

	@Override
	protected boolean isFileNotFoundError(Throwable failure) {
		return failure instanceof BlobStorageException e && e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND;
	}

	/**
	 * Runs an operation up to three times, and waits twice as long after each
	 * failure.
	 *
	 * @param operation         the operation to run
	 * @param actionDescription what the operation does, for the log and the error
	 * @throws RuntimeException when the last attempt fails, with that failure as
	 *                          its cause, or when the thread is interrupted while
	 *                          it waits
	 */
	private void retryOperation(Runnable operation, String actionDescription) {
		int maxRetries = 3;

		for (int attempt = 1; attempt <= maxRetries; attempt++) {
			try {
				operation.run();
				return;
			} catch (Exception e) {
				classLogger.error("Attempt {} failed for {}", attempt, actionDescription, e);
				// If last attempt fails, throw an exception
				if (attempt == maxRetries) {
					classLogger.error("All retry attempts failed for: {}", actionDescription);
					throw new RuntimeException(
							"Operation failed after " + maxRetries + " retries: " + actionDescription, e);
				}
				try {
					long sleepTime = this.retryDelayMillis * (long) Math.pow(2, attempt - 1); // Exponential backoff
					Thread.sleep(sleepTime);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					throw new RuntimeException("Retry operation interrupted: " + actionDescription, ie);
				}
			}
		}
	}

	/**
	 * Deletes the local files of downloads that failed. Anything that is not a
	 * regular file is left alone, and a file that cannot be deleted, or is not
	 * inside the local folder, is logged and skipped.
	 *
	 * @param failedFiles    the files, relative to the local folder
	 * @param localDirectory the folder that was downloaded to
	 */
	private void rollbackDownloads(List<String> failedFiles, Path localDirectory) {
		for (String file : failedFiles) {
			try {
				Path localFile = Utility.resolveWithin(localDirectory, file);
				if (Files.isRegularFile(localFile)) {
					Files.delete(localFile);
					classLogger.info("Rolled back partially downloaded file: {}", file);
				} else {
					classLogger.warn("Skipping rollback for non-regular file: {}", file);
				}
			} catch (IllegalArgumentException | IOException e) {
				classLogger.error("Failed to rollback file: {}", Utility.cleanLogString(file), e);
			}
		}
	}

	/**
	 * Tries again to delete blobs that could not be deleted, and skips the ones
	 * that are already gone.
	 *
	 * @param failedFiles     the names of the blobs
	 * @param containerClient the container the blobs are in
	 * @throws IOException when blobs are left that cannot be deleted. The message
	 *                     names them, and the cause is the first failure
	 */
	private void retryDelete(List<String> failedFiles, BlobContainerClient containerClient) throws IOException {
		List<String> remainingFailedFiles = new ArrayList<>();
		Exception firstFailure = null;

		for (String blobName : failedFiles) {
			try {
				BlobClient blobClient = containerClient.getBlobClient(blobName);

				// Check if the blob exists before retrying delete
				if (!blobClient.exists()) {
					classLogger.info("Blob already deleted: {}", blobName);
					continue;
				}

				retryOperation(() -> {
					blobClient.delete();
					classLogger.info("Retried and deleted file: {}", blobName);
				}, "Retrying delete for file: " + blobName);

			} catch (Exception e) {
				remainingFailedFiles.add(blobName);
				if (firstFailure == null) {
					firstFailure = e;
				}
				classLogger.error("Retry failed for file: {}", blobName, e);
			}
		}

		if (!remainingFailedFiles.isEmpty()) {
			throw new IOException("Could not delete " + remainingFailedFiles.size() + " files from storage: "
					+ String.join(", ", remainingFailedFiles), firstFailure);
		}
		classLogger.info("All files deleted successfully after retries.");
	}

	/**
	 * Lists the containers in the account as directory entries, so browsing the
	 * root of this engine shows what is available to descend into.
	 *
	 * Containers are the top level of an Azure account. They are reported the same
	 * way a virtual folder inside a container is, so a caller walking the tree does
	 * not need to treat the first level specially.
	 *
	 * @return one entry per container, all marked as directories
	 */
	private List<Map<String, Object>> listContainers() {
		List<Map<String, Object>> detailsList = new ArrayList<>();
		for (BlobContainerItem container : this.blobServiceClient.listBlobContainers()) {
			String name = container.getName();
			if (name == null || name.isEmpty()) {
				continue;
			}

			BlobContainerItemProperties properties = container.getProperties();
			Map<String, Object> containerMap = new HashMap<>();
			containerMap.put("Path", "/" + name);
			containerMap.put("Name", name);
			containerMap.put("IsDir", true);
			containerMap.put("Size", 0L);
			containerMap.put("MimeType", "inode/directory");
			containerMap.put("ModTime", properties == null || properties.getLastModified() == null ? null
					: properties.getLastModified().toString());
			// metadata hangs off the item itself, not off its properties
			Map<String, String> metadata = container.getMetadata();
			containerMap.put("Metadata", metadata == null || metadata.isEmpty() ? Collections.emptyMap() : metadata);
			detailsList.add(containerMap);
		}
		return detailsList;
	}

	/**
	 * Splits a storage path into the container and the path inside it. With a
	 * credential for one container, that container is always the first value and
	 * the whole path is the second.
	 *
	 * @param storagePath the path, with or without a leading slash. It may be empty
	 *                    only when the credential is for one container
	 * @return the container name and the path inside the container, which is empty
	 *         when the path names the container itself
	 * @throws IllegalArgumentException when the path does not name a container
	 */
	private String[] extractContainerAndPath(String storagePath) {
		if (storagePath == null || storagePath.trim().isEmpty()) {
			if (isContainerScoped()) {
				// the root of a container scoped engine is the container itself, which
				// is a perfectly good thing to name
				return new String[] { this.sasContainerName, "" };
			}
			throw new IllegalArgumentException("Storage path cannot be null or empty.");
		}

		// Use the utility method for normalization
		String normalizedPath = Utility.normalizePath(storagePath).trim();

		// Remove leading slash if present
		if (normalizedPath.startsWith("/")) {
			normalizedPath = normalizedPath.substring(1);
		}

		if (isContainerScoped()) {
			// the container is fixed by the credential, so the path never carries it -
			// everything the caller passes is a blob path inside that container
			return new String[] { this.sasContainerName, normalizedPath };
		}

		if (normalizedPath.isEmpty()) {
			// the account root is only meaningful for listing, where it enumerates the
			// containers. Reading or writing needs one of them named
			throw new IllegalArgumentException("Storage path '" + storagePath
					+ "' does not name a container. Azure paths start with the container, for example "
					+ "mycontainer/myfolder. List the root of this engine to see the containers available.");
		}

		// Find the first slash to separate container name and blob path
		int slashIndex = normalizedPath.indexOf('/');
		String containerName = (slashIndex == -1) ? normalizedPath : normalizedPath.substring(0, slashIndex);
		String blobDirectory = (slashIndex == -1) ? "" : normalizedPath.substring(slashIndex + 1);

		if (containerName.isEmpty()) {
			throw new IllegalArgumentException("Container name is missing in storage path: " + storagePath);
		}

		if (blobDirectory.isEmpty()) {
			// a path of only a container names everything in it, as the central cloud
			// storage paths do
			classLogger.debug("The storage path names the whole container: {}", containerName);
		}

		return new String[] { containerName, blobDirectory };
	}

	@Override
	public void close() throws IOException {
		// there is no disconnect logic
	}
}
