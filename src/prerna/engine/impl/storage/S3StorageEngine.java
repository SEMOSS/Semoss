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

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.util.Utility;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.pagination.sync.SdkIterable;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Iterable;

/**
 * Storage engine for one bucket of Amazon S3 or of a service with the same API,
 * such as MinIO, which is reached through the endpoint setting. It signs in
 * with an access key, or else with the default credential chain of the server.
 * Storage paths are relative to the bucket.
 */
public class S3StorageEngine extends AbstractStorageEngine {

	private static final Logger classLogger = LogManager.getLogger(S3StorageEngine.class);

	public static final String S3_REGION_KEY = "S3_REGION";
	public static final String S3_BUCKET_KEY = "S3_BUCKET";
	public static final String S3_ACCESS_KEY = "S3_ACCESS_KEY";
	public static final String S3_SECRET_KEY = "S3_SECRET_KEY";
	public static final String S3_ENDPOINT_KEY = "S3_ENDPOINT";
	public static final String S3_PATH_STYLE_ACCESS_KEY = "S3_PATH_STYLE_ACCESS";
	public static final String S3_KMS_ID_KEY = "S3_KMS_ID";

	// these match rclone's s3 defaults, which are a well travelled set of numbers:
	// --s3-upload-cutoff 200Mi, --s3-chunk-size 5Mi, --s3-upload-concurrency 4.
	// A single PUT is also capped at 5GB by S3, so past the cutoff multipart is the
	// only option regardless of speed
	private static final long MULTIPART_THRESHOLD_BYTES = 200L * 1024 * 1024;
	private static final long MULTIPART_PART_SIZE_BYTES = 5L * 1024 * 1024;
	private static final int MULTIPART_UPLOAD_CONCURRENCY = 4;
	// S3 will not accept more than this many parts for one object
	private static final int MULTIPART_MAX_PARTS = 10000;

	// followed by the path the caller gave
	private static final String NO_OBJECT_FOR_VERSION = "A version id only applies to a single object that is in "
			+ "storage, and there is none at: ";

	private transient String accessKey;
	private transient String secretKey;
	private transient String region;
	private transient String bucket;
	private transient String endpoint;
	// Use full ARN or the Key ID. Must match the S3 bucket's AWS Region.
	private transient String kmsId;
	protected boolean pathStyleAccess = false;
	// false means fall back to the sdk's default credential chain
	private boolean keysProvided = false;

	private transient S3Client client = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		migrateLegacyProperties(smssProp);

		this.accessKey = smssProp.getProperty(S3_ACCESS_KEY);
		this.secretKey = smssProp.getProperty(S3_SECRET_KEY);
		this.region = smssProp.getProperty(S3_REGION_KEY);
		this.bucket = smssProp.getProperty(S3_BUCKET_KEY);
		this.endpoint = smssProp.getProperty(S3_ENDPOINT_KEY);
		String pathStyleAccessStr = smssProp.getProperty(S3_PATH_STYLE_ACCESS_KEY);
		if (pathStyleAccessStr != null && !pathStyleAccessStr.isEmpty()) {
			this.pathStyleAccess = Boolean.parseBoolean(pathStyleAccessStr);
		}
		this.kmsId = smssProp.getProperty(S3_KMS_ID_KEY);
		if (this.kmsId != null) {
			this.kmsId = this.kmsId.trim();
		}

		// keys are optional. With neither one set the sdk's default credential chain
		// takes over, which is how an instance profile, IRSA or plain environment
		// variables are picked up. One without the other is a misconfiguration though,
		// since it would silently fall through to the chain and look like a permissions
		// problem
		boolean hasAccessKey = this.accessKey != null && !this.accessKey.isEmpty();
		boolean hasSecretKey = this.secretKey != null && !this.secretKey.isEmpty();
		if (hasAccessKey != hasSecretKey) {
			throw new IllegalArgumentException(
					"Pass in both an access key and a secret key, or neither to use the environment's credentials");
		}
		this.keysProvided = hasAccessKey;

		if (this.region == null || this.region.isEmpty()) {
			throw new IllegalArgumentException("Must pass in a region");
		}
		if (this.bucket == null || this.bucket.isEmpty()) {
			throw new IllegalArgumentException("Must pass in a S3BucketPath");
		}
		createServiceClient();
	}

	/**
	 * Carries the MINIO_ property names over onto the ones this engine reads.
	 *
	 * An smss of the MINIO storage type can use its own MINIO_ property names.
	 * Anything set under the S3_ key wins; the MINIO_ one is only a fallback.
	 *
	 * @param smssProp the properties being opened, updated in place
	 */
	protected void migrateLegacyProperties(Properties smssProp) {
		migrateLegacyProperty(smssProp, S3_ACCESS_KEY, RCloneMinioStorageEngine.MINIO_ACCESS_KEY);
		migrateLegacyProperty(smssProp, S3_SECRET_KEY, RCloneMinioStorageEngine.MINIO_SECRET_KEY);
		migrateLegacyProperty(smssProp, S3_REGION_KEY, RCloneMinioStorageEngine.MINIO_REGION_KEY);
		migrateLegacyProperty(smssProp, S3_BUCKET_KEY, RCloneMinioStorageEngine.MINIO_BUCKET_KEY);
		migrateLegacyProperty(smssProp, S3_ENDPOINT_KEY, RCloneMinioStorageEngine.MINIO_ENDPOINT_KEY);
	}

	/**
	 * Builds the S3 client for the region, with the access key when the smss has
	 * one and with the default credential chain when it does not. An endpoint in
	 * the smss takes the place of the address of Amazon S3.
	 *
	 * @throws RuntimeException when the endpoint is not a valid URI
	 */
	public void createServiceClient() {
		software.amazon.awssdk.services.s3.S3ClientBuilder builder = S3Client.builder();
		builder.region(Region.of(this.region));
		if (this.keysProvided) {
			builder.credentialsProvider(
					StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey)));
		} else {
			// instance profile, IRSA, container credentials, environment variables, the
			// shared credentials file - whatever the environment provides
			builder.credentialsProvider(DefaultCredentialsProvider.builder().build());
			classLogger.info("No access key configured, using the default credential chain");
		}

		if (this.endpoint != null && !this.endpoint.isEmpty()) {
			try {
				builder.endpointOverride(new java.net.URI(this.endpoint));
				if (this.pathStyleAccess) {
					builder.forcePathStyle(true);
				}
				classLogger.info("Using S3 endpoint override: {}", this.endpoint);
			} catch (java.net.URISyntaxException e) {
				classLogger.error("Invalid S3 endpoint URI: {}", this.endpoint, e);
				throw new RuntimeException("Invalid S3 endpoint URI: " + this.endpoint, e);
			}
		}

		this.client = builder.build();
		classLogger.info("S3 Blob Service client created successfully.");
	}

	@Override
	public StorageTypeEnum getStorageType() {
		return StorageTypeEnum.S3;
	}

	@Override
	public String getBucketName() {
		return this.smssProp == null ? null : this.smssProp.getProperty(S3_BUCKET_KEY);
	}

	@Override
	public List<String> list(String path) throws Exception {
		List<Map<String, Object>> details = listDetails(path);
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
	public List<Map<String, Object>> listDetails(String path) throws Exception {
		List<Map<String, Object>> objectDetails = new ArrayList<>();
		path = normalizeStoragePrefixPath(path);
		String prefix = path.isEmpty() ? "" : path + "/";

		try {
			ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder().bucket(this.bucket)
					.delimiter("/");
			if (!prefix.isEmpty()) {
				requestBuilder.prefix(prefix);
			}
			ListObjectsV2Iterable listObjectsV2Response = this.client.listObjectsV2Paginator(requestBuilder.build());
			// commonPrefixes() and contents() each re-walk the pages, so pull both off
			// of a single pass instead of listing the whole prefix twice
			List<S3Object> fileObjects = new ArrayList<>();
			for (ListObjectsV2Response page : listObjectsV2Response) {
				for (CommonPrefix commonPrefix : page.commonPrefixes()) {
					String dirPath = commonPrefix.prefix();
					if (dirPath == null || dirPath.equals(prefix)) {
						continue;
					}
					String dirName = prefix.isEmpty() ? dirPath : dirPath.substring(prefix.length());
					if (dirName.endsWith("/")) {
						dirName = dirName.substring(0, dirName.length() - 1);
					}
					if (dirName.isEmpty() || dirName.contains("/")) {
						continue;
					}
					Map<String, Object> objectInfo = new HashMap<>();
					objectInfo.put("Path", path.isEmpty() ? "/" + dirName : "/" + path + "/" + dirName);
					objectInfo.put("Name", dirName);
					objectInfo.put("Size", 0L);
					objectInfo.put("MimeType", "inode/directory");
					objectInfo.put("ModTime", null);
					objectInfo.put("IsDir", true);
					objectInfo.put("Metadata", Collections.emptyMap());
					objectDetails.add(objectInfo);
				}

				for (S3Object object : page.contents()) {
					String key = object.key();
					if (key == null || key.equals(prefix)) {
						continue;
					}
					String fileName = prefix.isEmpty() ? key : key.substring(prefix.length());
					if (fileName.isEmpty() || fileName.contains("/")) {
						continue;
					}
					fileObjects.add(object);
				}
			}

			// every file needs its own head request for the metadata, so run them
			// against the same bounded pool the transfers use rather than one at a time
			final String filePrefix = prefix;
			final String parentPath = path;
			List<Callable<Map<String, Object>>> headCalls = new ArrayList<>(fileObjects.size());
			for (S3Object object : fileObjects) {
				headCalls.add(() -> {
					String key = object.key();
					String fileName = filePrefix.isEmpty() ? key : key.substring(filePrefix.length());
					HeadObjectRequest headRequest = HeadObjectRequest.builder().bucket(this.bucket).key(key).build();
					HeadObjectResponse headResponse = this.client.headObject(headRequest);
					Map<String, String> metadata = headResponse.metadata();

					Map<String, Object> objectInfo = new HashMap<>();
					objectInfo.put("Path", parentPath.isEmpty() ? "/" + fileName : "/" + parentPath + "/" + fileName);
					objectInfo.put("Name", fileName);
					objectInfo.put("Size", object.size());
					objectInfo.put("MimeType", headResponse.contentType());
					objectInfo.put("ModTime", object.lastModified() == null ? null : object.lastModified().toString());
					objectInfo.put("IsDir", false);
					objectInfo.put("Metadata", (metadata != null) ? metadata : Collections.emptyMap());
					return objectInfo;
				});
			}
			objectDetails.addAll(runTransfersInParallel(headCalls));

		} catch (S3Exception e) {
			classLogger.error("Failed to list S3 storage details for bucket='{}' path='{}'.", this.bucket, path, e);
			throw new IOException("Could not list the storage path /" + path, e);
		}

		return objectDetails;
	}

	@Override
	public List<Map<String, Object>> listVersions(String storagePath) throws Exception {
		List<Map<String, Object>> versions = new ArrayList<>();
		String key = normalizeStoragePrefixPath(storagePath);

		ListObjectVersionsRequest request = ListObjectVersionsRequest.builder().bucket(this.bucket).prefix(key).build();
		for (ObjectVersion version : this.client.listObjectVersionsPaginator(request).versions()) {
			// Only include exact key matches (not prefix matches)
			if (!version.key().equals(key)) {
				continue;
			}
			Map<String, Object> versionInfo = new LinkedHashMap<>();
			versionInfo.put("versionId", version.versionId());
			versionInfo.put("lastModified", version.lastModified() != null ? version.lastModified().toString() : null);
			versionInfo.put("size", version.size());
			versionInfo.put("isLatest", version.isLatest());
			versionInfo.put("key", version.key());
			versions.add(versionInfo);
		}

		return versions;
	}

	@Override
	public StorageSyncStatus syncLocalToStorage(String localPath, String storagePath, Map<String, Object> metadata)
			throws Exception {

		Path localFilePath = Paths.get(localPath);
		List<String> uploadedFiles = new ArrayList<>();
		List<String> skippedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		boolean found = false;
		try {
			if (!Files.exists(localFilePath)) {
				throw new Exception("Invalid path:" + localPath);
			}
			boolean isFolder = Files.isDirectory(localFilePath);
			Path localBasePath = isFolder ? localFilePath : localFilePath.getParent();

			// only a folder says which objects are extra, one file says nothing about the
			// other objects in the directory
			if (isFolder) {
				syncStorageDeletion(storagePath, localBasePath);
			}

			// one listing up front instead of a HEAD per file. A listing page carries the
			// size and last modified of up to 1000 keys, which is all the comparison needs
			Map<String, StoredObjectStat> alreadyStored = listStoredObjects(storagePath);

			List<Path> localFiles = listFilesToUpload(localFilePath);

			List<Callable<TransferOutcome>> transfers = new ArrayList<>(localFiles.size());
			for (Path file : localFiles) {
				String fileKey = buildFileKey(storagePath, file, localBasePath);
				if (!needsUpload(file, alreadyStored.get(fileKey))) {
					classLogger.debug("Skipping unchanged file: {}", fileKey);
					skippedFiles.add(fileKey);
					continue;
				}
				transfers.add(() -> {
					try {
						uploadFile(fileKey, file, metadata);
						return new TransferOutcome(fileKey, null);
					} catch (Exception e) {
						// kept per file so one bad file does not abandon the rest, and the
						// status still reports it
						classLogger.error("Failed to upload file: {}", file, e);
						return new TransferOutcome(fileKey, e);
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
			classLogger.error("Sync operation failed for: {}", storagePath, e);
			throw e;

		}

		if (uploadedFiles.isEmpty()) {
			classLogger.debug("No files were uploaded.");
		} else {
			classLogger.debug("Successfully synced {} files to: {}", uploadedFiles.size(), storagePath);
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

	/**
	 * Snapshots what storage already holds under a prefix, so the sync can compare
	 * in memory instead of issuing a HEAD per file.
	 *
	 * @param storagePath the folder being synced to
	 * @return key to size and last modified, empty when the prefix holds nothing
	 */
	private Map<String, StoredObjectStat> listStoredObjects(String storagePath) {
		String normalizedStoragePath = normalizeStoragePrefixPath(storagePath);
		String prefix = normalizedStoragePath.isEmpty() ? "" : normalizedStoragePath + "/";

		Map<String, StoredObjectStat> stored = new HashMap<>();
		try {
			ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(prefix).build();
			for (S3Object s3Object : this.client.listObjectsV2Paginator(request).contents()) {
				stored.put(s3Object.key(),
						new StoredObjectStat(s3Object.size(), s3Object.lastModified().toEpochMilli()));
			}
		} catch (S3Exception e) {
			// an unreadable listing only costs us the skip optimization, so upload
			// everything rather than failing the sync
			classLogger.warn("Unable to list {} before syncing, every file will be uploaded", prefix, e);
			return Collections.emptyMap();
		}
		return stored;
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
		Path localDirectory = Paths.get(localPath);
		Files.createDirectories(localDirectory);

		Set<String> cloudFiles = new HashSet<>();
		List<String> downloadedFiles = new ArrayList<>(), failedFiles = new ArrayList<>();
		boolean found = false;
		String requestedPath = normalizeStoragePrefixPath(storagePath);

		ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(requestedPath).build();
		ListObjectsV2Iterable response = this.client.listObjectsV2Paginator(request);
		SdkIterable<S3Object> contents = response.contents();

		// the listing already carries size and last modified, so deciding what to pull
		// costs nothing extra. Directories are created up front because doing it inside
		// the parallel downloads would have several threads racing on the same parent
		List<Callable<TransferOutcome>> transfers = new ArrayList<>();
		for (S3Object s3Object : contents) {
			String key = s3Object.key();
			// a folder is made for the files inside it, so its marker is not a file to
			// download
			if (isFolderPlaceholder(key, s3Object.size())) {
				continue;
			}
			String relativePath = resolveRelativeStoragePath(key, requestedPath);
			if (relativePath == null) {
				continue;
			}

			try {
				// an object key can hold any characters, so check that its file is in the
				// local folder before anything is created for it
				Utility.resolveWithin(localDirectory, relativePath);
			} catch (IllegalArgumentException e) {
				classLogger.error("Failed to sync file: {}", Utility.cleanLogString(key), e);
				transfers.add(() -> new TransferOutcome(relativePath, e));
				continue;
			}
			Path localFilePath = localDirectory.resolve(relativePath.replace("/", File.separator));
			cloudFiles.add(localFilePath.toString());
			Files.createDirectories(localFilePath.getParent());

			if (Files.isDirectory(localFilePath)) {
				continue;
			}
			found = true;

			boolean fileExists = Files.exists(localFilePath);
			if (fileExists) {
				FileTime localModifiedTime = Files.getLastModifiedTime(localFilePath);
				if (s3Object.size() == Files.size(localFilePath)
						&& s3Object.lastModified().toEpochMilli() <= localModifiedTime.toMillis()) {
					continue;
				}
			}

			transfers.add(() -> {
				try {
					retryOperation(() -> {
						try {
							downloadFile(key, localFilePath, null);
						} catch (IOException e) {
							classLogger.error("Failed to write file: {}", localFilePath, e);
							throw new RuntimeException("Error writing file: " + localFilePath, e);
						}
					}, "Syncing file to local: " + key);
					classLogger.debug(fileExists ? "Updated file: {}" : "Downloaded new file: {}", localFilePath);
					return new TransferOutcome(key, null);
				} catch (Exception e) {
					classLogger.error("Failed to sync file: {}", key, e);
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

		// Delete local files not present in S3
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
		// Delete empty local directories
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
		Path path = getLocalPath(localFilePath);
		if (!Files.exists(path)) {
			classLogger.error("File not found: {}", path);
			throw new FileNotFoundException("File not found: " + path.getFileName());
		}
		List<String> uploadedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		Exception firstFailure = null;
		AtomicReference<String> lastVersionId = new AtomicReference<>(null);

		// gather every file first so they can all go out together rather than one
		// directory at a time
		Map<Path, String> filesToUpload = new LinkedHashMap<>();
		if (Files.isDirectory(path)) {
			for (Path file : listFilesToUpload(path)) {
				filesToUpload.put(file, buildFileKey(storageFolderPath, file, path));
			}
		} else {
			filesToUpload.put(path, buildFileKey(storageFolderPath, path, path.getParent()));
		}

		List<Callable<TransferOutcome>> transfers = new ArrayList<>(filesToUpload.size());
		for (Map.Entry<Path, String> entry : filesToUpload.entrySet()) {
			Path file = entry.getKey();
			String fileKey = entry.getValue();
			transfers.add(() -> {
				try {
					String versionId = uploadFile(fileKey, file, metadata);
					if (versionId != null) {
						lastVersionId.set(versionId);
					}
					// the object key, so the error can name the file without a path of the server
					return new TransferOutcome(fileKey, null);
				} catch (Exception e) {
					classLogger.error("Failed to upload file: {}", file, e);
					return new TransferOutcome(fileKey, e);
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
			// an upload that fails stores nothing, so an object that was there before
			// keeps its content and there is nothing to clean up
			throw new IOException("Could not upload " + failedFiles.size() + " of " + filesToUpload.size()
					+ " files to " + storageFolderPath + ": " + String.join(", ", failedFiles), firstFailure);
		}
		// Delete empty blobs from S3
		deleteEmptyBlobsFromS3(storageFolderPath);
		if (uploadedFiles.isEmpty()) {
			classLogger.debug("No files were uploaded.");
		} else {
			classLogger.debug("Successfully uploaded files: {}", uploadedFiles);
		}
		classLogger.debug("Copy completed successfully for: {}", storageFolderPath);
		return lastVersionId.get();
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
	 *                        object
	 * @return what happened to each file that had to be downloaded
	 * @throws IllegalArgumentException if a version is given and the path does not
	 *                                  name one object in storage
	 * @throws Exception                if storage cannot be listed or the local
	 *                                  folder cannot be written
	 */
	private List<TransferOutcome> copyToLocalWithOutcomes(String storageFilePath, String localFolderPath,
			String versionId) throws Exception {
		List<String> paths = parseStorageObjectPaths(storageFilePath);
		Path localDirectory = Paths.get(localFolderPath);

		boolean hasVersionId = versionId != null && !versionId.trim().isEmpty();
		if (hasVersionId && paths.size() != 1) {
			throw new IllegalArgumentException(NO_OBJECT_FOR_VERSION + storageFilePath);
		}

		// Ensure local directory exists
		Files.createDirectories(localDirectory);

		List<String> downloadedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		boolean found = false;

		List<Callable<TransferOutcome>> transfers = new ArrayList<>();
		for (String s3FolderPath : paths) {
			String requestedPath = normalizeStoragePrefixPath(s3FolderPath);

			ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(requestedPath)
					.build();
			ListObjectsV2Iterable response = this.client.listObjectsV2Paginator(request);
			SdkIterable<S3Object> contents = response.contents();
			for (S3Object s3Object : contents) {
				String key = s3Object.key();

				// Skip empty folder markers (zero-byte keys ending with "/")
				if (key.endsWith("/") && s3Object.size() == 0) {
					continue;
				}

				String relativePath = resolveRelativeStoragePath(key, requestedPath);
				// a version belongs to the one object the path names, not to its siblings or
				// to what is below it
				if (relativePath == null || (hasVersionId && !key.equals(requestedPath))) {
					continue;
				}

				try {
					// an object key can hold any characters, so check that its file is in the
					// local folder before anything is created for it
					Utility.resolveWithin(localDirectory, relativePath);
				} catch (IllegalArgumentException e) {
					classLogger.error("Failed to download: {}", Utility.cleanLogString(key), e);
					transfers.add(() -> new TransferOutcome(relativePath, e));
					continue;
				}
				Path localFilePath = localDirectory.resolve(relativePath.replace("/", File.separator));
				found = true;

				// a named version is always fetched, since the local timestamp says
				// nothing about which version is sitting there
				if (!hasVersionId && !needsDownload(localFilePath,
						s3Object.lastModified() == null ? null : s3Object.lastModified().toEpochMilli())) {
					classLogger.debug("Skipping file (No changes detected): {}", key);
					continue;
				}

				// made here rather than inside the download so parallel tasks are not
				// racing to create the same parent
				Files.createDirectories(localFilePath.getParent());

				transfers.add(() -> {
					try {
						retryOperation(() -> {
							try {
								downloadFile(key, localFilePath, versionId);
							} catch (Exception e) {
								// rethrow so retryOperation can retry and the outcome
								// reports the failure
								throw new RuntimeException("Failed to download: " + key, e);
							}
						}, "Downloading file: " + key);
						classLogger.debug("Downloaded file: {}", localFilePath);
						return new TransferOutcome(key, null);
					} catch (Exception e) {
						classLogger.error("Failed to download: {}", key, e);
						// the rollback works off local paths, so report the relative one
						return new TransferOutcome(relativePath, e);
					}
				});
			}
		}
		if (hasVersionId && transfers.isEmpty()) {
			throw new IllegalArgumentException(NO_OBJECT_FOR_VERSION + storageFilePath);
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
		storagePath = normalizeStoragePrefixPath(storagePath);

		List<String> deletedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();
		boolean hasFilesToDelete = false;

		ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(storagePath).build();
		ListObjectsV2Iterable response = this.client.listObjectsV2Paginator(request);
		SdkIterable<S3Object> contents = response.contents();
		for (S3Object s3Object : contents) {
			String objectKey = s3Object.key();

			if (storagePath.isEmpty() || objectKey.equals(storagePath) || objectKey.startsWith(storagePath + "/")) {
				hasFilesToDelete = true;

				if (deleteObject(objectKey)) {
					deletedFiles.add(objectKey);
				} else {
					failedFiles.add(objectKey);
				}
			}
		}

		if (!hasFilesToDelete) {
			classLogger.warn(storagePath.isEmpty() ? "No files found in bucket: {}" : "No files found in directory: {}",
					storagePath.isEmpty() ? this.bucket : storagePath);
			return;
		}
		if (deletedFiles.isEmpty()) {
			classLogger.debug("No files were deleted.");
		} else {
			classLogger.debug("Successfully deleted files: {}", deletedFiles);
		}

		// this comes before the retry, which throws when a file still cannot be deleted
		if (leaveFolderStructure && !deletedFiles.isEmpty()) {
			preserveFolderStructure(deletedFiles);
		}

		if (!failedFiles.isEmpty()) {
			classLogger.error("Some files of {} failed to delete. Retrying {}", Utility.cleanLogString(storagePath),
					failedFiles);
			retryDelete(failedFiles);
		}
	}

	@Override
	public void deleteFolderFromStorage(String storageFolderPath) throws Exception {
		List<String> deletedFiles = new ArrayList<>();
		List<String> failedFiles = new ArrayList<>();

		storageFolderPath = normalizeStoragePrefixPath(storageFolderPath);

		boolean folderExists = false;

		classLogger.debug(storageFolderPath.isEmpty() ? "Folder path is empty. Deleting all files in bucket: {}"
				: "Deleting folder: {}", storageFolderPath.isEmpty() ? this.bucket : storageFolderPath);

		// the trailing slash bounds the listing to this folder. A bare prefix of "dir"
		// also returns "dirty/..." and this method deletes everything it lists. An
		// empty path is still the whole bucket by design
		String prefix = storageFolderPath.isEmpty() ? "" : storageFolderPath + "/";

		ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(prefix).build();
		ListObjectsV2Iterable response = this.client.listObjectsV2Paginator(request);
		SdkIterable<S3Object> contents = response.contents();
		for (S3Object s3Object : contents) {
			folderExists = true;
			String objectKey = s3Object.key();
			try {
				retryOperation(() -> {
					DeleteObjectRequest deleteRequest = DeleteObjectRequest.builder().bucket(this.bucket).key(objectKey)
							.build();
					this.client.deleteObject(deleteRequest);
					classLogger.debug("Deleted file: {}", objectKey);
					deletedFiles.add(objectKey);
				}, "Deleting file: " + objectKey);
			} catch (Exception e) {
				failedFiles.add(objectKey);
				classLogger.error("Failed to delete file: {}", objectKey, e);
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
			retryDelete(failedFiles);
		}

		classLogger.debug(folderExists ? "Successfully deleted folder: {}" : "No files found in directory: {}",
				storageFolderPath);
	}

	@Override
	protected boolean isFileNotFoundError(Throwable failure) {
		return failure instanceof S3Exception e && e.statusCode() == HttpURLConnection.HTTP_NOT_FOUND;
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
	 * Deletes the objects under a folder that have no file at the same relative
	 * path in the local folder. An error from S3 is logged and ends the cleanup.
	 *
	 * @param storagePath   the folder in the bucket, empty for the whole bucket
	 * @param localBasePath the local folder the objects are compared with
	 */
	private void syncStorageDeletion(String storagePath, Path localBasePath) {
		try {
			// normalize the same way uploadFile does, otherwise we list a prefix that
			// does not match the keys we write
			String normalizedStoragePath = normalizeStoragePrefixPath(storagePath);
			// the trailing slash bounds the listing to this folder. A bare prefix of
			// "dir" also returns "dirty/..." and none of those resolve to a local file,
			// so every one of them would look stale and get deleted
			String prefix = normalizedStoragePath.isEmpty() ? "" : normalizedStoragePath + "/";

			ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(prefix).build();
			ListObjectsV2Iterable response = this.client.listObjectsV2Paginator(request);
			SdkIterable<S3Object> contents = response.contents();
			for (S3Object s3Object : contents) {
				String objectKey = s3Object.key();
				// safe because listing by prefix only returns keys that start with it
				String relativePath = objectKey.substring(prefix.length());
				if (relativePath.isEmpty()) {
					// the zero byte folder marker for the folder itself, not a file
					continue;
				}
				Path localFile = localBasePath.resolve(relativePath.replace("/", File.separator)).normalize();

				if (!Files.exists(localFile)) {
					this.client.deleteObject(DeleteObjectRequest.builder().bucket(this.bucket).key(objectKey).build());

					classLogger.debug("Deleted stale object from S3: {}", objectKey);
				}
			}
		} catch (S3Exception e) {
			classLogger.error("Error while deleting stale objects from S3", e);
		}
	}

	/**
	 * Downloads an object over the local file, makes the folders above it when they
	 * are missing, and gives the file the object's last modified time.
	 *
	 * @param key             the object key to fetch
	 * @param destinationPath where to write it
	 * @param versionId       the version to fetch, or null or blank for the current
	 *                        one
	 * @throws IOException when the local file cannot be written
	 */
	private void downloadFile(String key, Path destinationPath, String versionId) throws IOException {
		GetObjectRequest.Builder getRequestBuilder = GetObjectRequest.builder().bucket(this.bucket).key(key);
		if (versionId != null && !(versionId = versionId.trim()).isEmpty()) {
			getRequestBuilder.versionId(versionId);
		}
		GetObjectRequest getRequest = getRequestBuilder.build();

		Files.createDirectories(destinationPath.getParent());
		// Download and write the object
		Long objectLastModified = null;
		try (ResponseInputStream<GetObjectResponse> s3Object = this.client.getObject(getRequest)) {
			Files.copy(s3Object, destinationPath, StandardCopyOption.REPLACE_EXISTING);
			if (s3Object.response().lastModified() != null) {
				objectLastModified = s3Object.response().lastModified().toEpochMilli();
			}
		}
		// the response carries the time of the object actually fetched, so a named
		// version gets its own time rather than the current version's
		applyStoredLastModified(destinationPath, objectLastModified);

		classLogger.debug("File downloaded from S3: {} -> {}", key, destinationPath);
	}

	/**
	 * Deletes one object, with retries. An object that does not exist counts as
	 * deleted, and a failure is logged rather than thrown.
	 *
	 * @param objectKey the key of the object
	 * @return false when every attempt failed
	 */
	private boolean deleteObject(String objectKey) {
		try {
			retryOperation(() -> {
				this.client.deleteObject(DeleteObjectRequest.builder().bucket(this.bucket).key(objectKey).build());
				classLogger.debug("Deleted object: {}", objectKey);
			}, "Deleting object: " + objectKey);
			return true;
		} catch (Exception e) {
			classLogger.error("Failed to delete object: {}", objectKey, e);
			return false;
		}
	}

	/**
	 * Uploads an empty placeholder for the folder of each deleted file, so the
	 * folders still show when the bucket is browsed. Files at the root of the
	 * bucket have no folder and are left out.
	 *
	 * @param deletedFiles the keys of the deleted objects
	 */
	private void preserveFolderStructure(List<String> deletedFiles) {
		Set<String> folderPaths = deletedFiles.stream()
				.map(file -> file.contains("/") ? file.substring(0, file.lastIndexOf("/") + 1) : "")
				.filter(path -> !path.isEmpty()).collect(Collectors.toSet());

		for (String folderPath : folderPaths) {
			PutObjectRequest request = PutObjectRequest.builder().bucket(this.bucket).key(folderPath).build();

			this.client.putObject(request, RequestBody.empty());
			classLogger.debug("Preserved folder structure: {}", folderPath);
		}
	}

	/**
	 * Deletes the local files of downloads that failed, when they exist. A file
	 * that cannot be deleted, or is not inside the local folder, is logged and
	 * skipped.
	 *
	 * @param failedKeys    the files, relative to the local folder
	 * @param baseDirectory the folder that was downloaded to
	 */
	private void rollbackDownloads(List<String> failedKeys, Path baseDirectory) {
		for (String key : failedKeys) {
			try {
				Path filePath = Utility.resolveWithin(baseDirectory, key);
				Files.deleteIfExists(filePath);
				classLogger.info("Rolled back file: {}", filePath);
			} catch (IllegalArgumentException | IOException e) {
				classLogger.error("Failed to rollback file: {}", Utility.cleanLogString(key), e);
			}
		}
	}

	/**
	 * Cleans up the empty placeholders under a folder.
	 *
	 * @param storagePrefix the folder to bound the cleanup to, empty for the whole
	 *                      bucket
	 */
	private void deleteEmptyBlobsFromS3(String storagePrefix) {
		// normalize and bound to this folder, the same as syncStorageDeletion. A bare
		// prefix of "dir" would also match "dirty/..." and delete zero byte objects
		// that live outside the folder we just wrote to
		String normalizedPrefix = normalizeStoragePrefixPath(storagePrefix);
		String prefix = normalizedPrefix.isEmpty() ? "" : normalizedPrefix + "/";

		ListObjectsV2Request request = ListObjectsV2Request.builder().bucket(this.bucket).prefix(prefix).build();
		ListObjectsV2Iterable response = this.client.listObjectsV2Paginator(request);
		SdkIterable<S3Object> contents = response.contents();
		for (S3Object s3Object : contents) {
			if (isFolderPlaceholder(s3Object.key(), s3Object.size())) {
				DeleteObjectRequest deleteRequest = DeleteObjectRequest.builder().bucket(this.bucket)
						.key(s3Object.key()).build();
				this.client.deleteObject(deleteRequest);
				classLogger.debug("Deleted folder placeholder from S3: {}", s3Object.key());
			}
		}
	}

	/**
	 * Builds the S3 object key for a local file. The storage path is run through
	 * normalizeStoragePrefixPath, so callers can pass whatever the user typed - see
	 * that method for the assumptions made about whitespace and leading/trailing
	 * slashes.
	 *
	 * @param storagePath the storage folder the file belongs under, may be empty to
	 *                    write at the root of the bucket
	 * @param filePath    the local file being uploaded
	 * @param basePath    the local folder the key is made relative to, so walking a
	 *                    directory keeps its structure in S3
	 * @return the object key to write to
	 */
	private String buildFileKey(String storagePath, Path filePath, Path basePath) {
		String normalizedStoragePath = normalizeStoragePrefixPath(storagePath);
		String relativePath = Utility.normalizePath(basePath.relativize(filePath).toString()).trim();
		return normalizedStoragePath.isEmpty() ? relativePath : normalizedStoragePath + "/" + relativePath;
	}

	/**
	 * Uploads a single local file to S3. Always writes - the sync path decides what
	 * to skip by comparing against a listing before it gets here.
	 *
	 * @param fileKey  the object key to write, from buildFileKey
	 * @param filePath the local file to upload
	 * @param metadata user metadata to attach, may be null. S3 metadata is string
	 *                 only, so any other value is written as JSON, and null values
	 *                 are left out
	 * @return the S3 version id of the object just written, or null when the bucket
	 *         is not versioned. A null here never means failure: a failed upload
	 *         throws instead
	 * @throws Exception if the upload still fails after retryOperation exhausts its
	 *                   attempts, or if a part fails of a file large enough to go
	 *                   out in parts
	 */
	private String uploadFile(String fileKey, Path filePath, Map<String, Object> metadata) throws Exception {
		AtomicReference<String> versionIdRef = new AtomicReference<>(null);
		// Prepare metadata
		Map<String, String> metaMap = flattenMetadata(metadata);

		long fileSize = Files.size(filePath);
		if (fileSize > MULTIPART_THRESHOLD_BYTES) {
			return uploadFileInParts(fileKey, filePath, metaMap, fileSize);
		}

		retryOperation(() -> {
			PutObjectRequest.Builder putRequestBuilder = PutObjectRequest.builder().bucket(this.bucket).key(fileKey);
			if (!metaMap.isEmpty()) {
				putRequestBuilder.metadata(metaMap);
			}
			if (this.kmsId != null && !this.kmsId.isEmpty()) {
				putRequestBuilder.serverSideEncryption(ServerSideEncryption.AWS_KMS).ssekmsKeyId(this.kmsId);
			}
			PutObjectRequest putRequest = putRequestBuilder.build();

			PutObjectResponse response = this.client.putObject(putRequest, filePath);
			classLogger.debug("Uploaded/Updated file: {}", fileKey);
			if (response.versionId() != null) {
				classLogger.debug("Version ID for {}: {}", fileKey, response.versionId());
				versionIdRef.set(response.versionId());
			}
		}, "Uploading file to S3: " + fileKey);

		return versionIdRef.get();
	}

	/**
	 * Sends one file as a multipart upload.
	 *
	 * A single PUT cannot exceed 5GB, so anything large has to go out this way
	 * regardless of speed. Parts are streamed from the file rather than read into
	 * memory, so the heap cost stays flat no matter how big the file is.
	 *
	 * Parts go out MULTIPART_UPLOAD_CONCURRENCY at a time, from their own permit
	 * pool. They cannot draw from the file level pool: the file already holds one
	 * of those permits, so sharing would let the outer batch starve its own parts.
	 * The product is what to watch - transferLimit files times this concurrency is
	 * the most requests in flight, and the sdk's connection pool defaults to 50.
	 *
	 * @param fileKey  the object key to write
	 * @param filePath the local file
	 * @param metaMap  already flattened metadata
	 * @param fileSize size in bytes, already known by the caller
	 * @return the version id, or null when the bucket is not versioned
	 * @throws Exception if any part fails. The upload is aborted first so the parts
	 *                   do not linger in the bucket
	 */
	private String uploadFileInParts(String fileKey, Path filePath, Map<String, String> metaMap, long fileSize)
			throws Exception {
		CreateMultipartUploadRequest.Builder createBuilder = CreateMultipartUploadRequest.builder().bucket(this.bucket)
				.key(fileKey);
		if (!metaMap.isEmpty()) {
			createBuilder.metadata(metaMap);
		}
		if (this.kmsId != null && !this.kmsId.isEmpty()) {
			createBuilder.serverSideEncryption(ServerSideEncryption.AWS_KMS).ssekmsKeyId(this.kmsId);
		}

		long partSize = partSizeFor(fileSize);
		String uploadId = this.client.createMultipartUpload(createBuilder.build()).uploadId();
		classLogger.debug("Started multipart upload of {} ({} bytes, {} byte parts) as {}", fileKey, fileSize, partSize,
				uploadId);

		try {
			List<Callable<CompletedPart>> partUploads = new ArrayList<>();
			int partNumber = 1;
			for (long offset = 0; offset < fileSize; offset += partSize, partNumber++) {
				long partLength = Math.min(partSize, fileSize - offset);
				final long partOffset = offset;
				final int currentPart = partNumber;

				partUploads.add(() -> {
					UploadPartRequest partRequest = UploadPartRequest.builder().bucket(this.bucket).key(fileKey)
							.uploadId(uploadId).partNumber(currentPart).contentLength(partLength).build();
					// a fresh stream per call, since the sdk reopens the body to retry a part
					String eTag = this.client.uploadPart(partRequest, RequestBody.fromContentProvider(() -> {
						try {
							return new FileSliceStream(filePath, partOffset, partLength);
						} catch (IOException e) {
							throw new UncheckedIOException(e);
						}
					}, partLength, "application/octet-stream")).eTag();
					return CompletedPart.builder().partNumber(currentPart).eTag(eTag).build();
				});
			}

			// results come back in submission order, which is part number order, and
			// CompleteMultipartUpload requires them ascending
			List<CompletedPart> completedParts = runTransfersInParallel(partUploads, MULTIPART_UPLOAD_CONCURRENCY);

			CompleteMultipartUploadResponse response = this.client.completeMultipartUpload(
					CompleteMultipartUploadRequest.builder().bucket(this.bucket).key(fileKey).uploadId(uploadId)
							.multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build()).build());
			classLogger.debug("Uploaded/Updated file: {} in {} parts", fileKey, completedParts.size());
			return response.versionId();
		} catch (Exception e) {
			classLogger.error("Multipart upload of {} failed, aborting {}", fileKey, uploadId, e);
			try {
				this.client.abortMultipartUpload(AbortMultipartUploadRequest.builder().bucket(this.bucket).key(fileKey)
						.uploadId(uploadId).build());
			} catch (Exception abortException) {
				// the parts are now orphaned and will bill until a lifecycle rule reaps them
				classLogger.error("Unable to abort multipart upload {} for {}", uploadId, fileKey, abortException);
			}
			throw e;
		}
	}

	/**
	 * Picks the part size for a file.
	 *
	 * The configured size is used as-is until the file is big enough that it would
	 * need more than the 10,000 parts S3 allows, at which point the parts have to
	 * grow. With 5MiB parts that happens just under 50GB.
	 *
	 * @param fileSize the size of the file about to be uploaded
	 * @return the part size to use, never smaller than the configured one
	 */
	private long partSizeFor(long fileSize) {
		long partSize = MULTIPART_PART_SIZE_BYTES;
		if (fileSize / partSize >= MULTIPART_MAX_PARTS) {
			// round up so the last part is not left over the limit
			partSize = (fileSize + MULTIPART_MAX_PARTS - 1) / MULTIPART_MAX_PARTS;
			classLogger.debug("File is {} bytes, growing the part size to {} to stay within {} parts", fileSize,
					partSize, MULTIPART_MAX_PARTS);
		}
		return partSize;
	}

	/**
	 * One slice of a file exposed as a stream, so a multipart part can be sent
	 * without holding it in the heap.
	 */
	private static final class FileSliceStream extends InputStream {

		private final FileChannel channel;
		private long remaining;

		/**
		 * Opens the file at the start of the slice.
		 *
		 * @param file   the file to read
		 * @param offset where the slice starts, in bytes
		 * @param length how many bytes the slice holds
		 * @throws IOException when the file cannot be opened
		 */
		private FileSliceStream(Path file, long offset, long length) throws IOException {
			this.channel = FileChannel.open(file, StandardOpenOption.READ);
			this.channel.position(offset);
			this.remaining = length;
		}

		@Override
		public int read() throws IOException {
			byte[] single = new byte[1];
			int read = read(single, 0, 1);
			return read == -1 ? -1 : single[0] & 0xFF;
		}

		@Override
		public int read(byte[] buffer, int offset, int length) throws IOException {
			if (this.remaining <= 0) {
				return -1;
			}
			int read = this.channel.read(ByteBuffer.wrap(buffer, offset, (int) Math.min(length, this.remaining)));
			if (read > 0) {
				this.remaining -= read;
			}
			return read;
		}

		@Override
		public void close() throws IOException {
			this.channel.close();
		}
	}

	/**
	 * Tries again to delete objects that could not be deleted.
	 *
	 * @param failedFiles the keys of the objects
	 * @throws IOException when objects are left that cannot be deleted. The message
	 *                     names them
	 */
	private void retryDelete(List<String> failedFiles) throws IOException {
		List<String> remainingFailedFiles = new ArrayList<>();

		for (String objectKey : failedFiles) {
			if (deleteObject(objectKey)) {
				classLogger.info("Successfully deleted on retry: {}", objectKey);
			} else {
				remainingFailedFiles.add(objectKey);
			}
		}

		if (!remainingFailedFiles.isEmpty()) {
			throw new IOException("Could not delete " + remainingFailedFiles.size() + " files from storage: "
					+ String.join(", ", remainingFailedFiles));
		}
		classLogger.info("All previously failed files were successfully deleted after retry.");
	}

	@Override
	public void close() throws IOException {
		if (client != null) {
			client.close();
		}
	}

}
