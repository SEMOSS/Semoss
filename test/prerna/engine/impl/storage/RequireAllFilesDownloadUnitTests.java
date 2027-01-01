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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.rest.PagedIterable;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobItemProperties;
import com.azure.storage.blob.models.BlobStorageException;
import com.google.api.gax.paging.Page;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Iterable;

/**
 * The downloads that throw when a stored file does not arrive, on every storage
 * the platform can keep its shared files in. The cloud providers are faked by
 * the status each stored file answers its download with, and the local file
 * system is the real one.
 */
class RequireAllFilesDownloadUnitTests {

	private static final String STORED_FOLDER = "stored";
	private static final String CONTENT = "content";
	private static final Instant LAST_MODIFIED = Instant.ofEpochMilli(1_700_000_000_000L);

	private static final int ARRIVES = 200;
	private static final int NOT_FOUND = 404;
	private static final int FAILS = 500;

	private enum Provider {
		AZURE, S3, GOOGLE
	}

	@TempDir
	Path folder;

	@ParameterizedTest
	@EnumSource(Provider.class)
	void aSyncThrowsAndNamesOnlyTheFileThatFailed(Provider provider) throws Exception {
		AbstractStorageEngine engine = engineStoring(provider,
				Map.of("kept.txt", ARRIVES, "failed.txt", FAILS, "deleted.txt", NOT_FOUND));

		IncompleteDownloadException failure = assertThrows(IncompleteDownloadException.class,
				() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, this.folder.toString()));

		assertEquals(List.of("failed.txt"), failure.getFailedFiles());
		assertEquals(CONTENT, Files.readString(this.folder.resolve("kept.txt")));
		assertFalse(Files.exists(this.folder.resolve("failed.txt")));
	}

	@ParameterizedTest
	@EnumSource(Provider.class)
	void aCopyThrowsAndNamesOnlyTheFileThatFailed(Provider provider) throws Exception {
		AbstractStorageEngine engine = engineStoring(provider,
				Map.of("kept.txt", ARRIVES, "failed.txt", FAILS, "deleted.txt", NOT_FOUND));

		IncompleteDownloadException failure = assertThrows(IncompleteDownloadException.class,
				() -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, this.folder.toString()));

		assertEquals(List.of("failed.txt"), failure.getFailedFiles());
		assertEquals(CONTENT, Files.readString(this.folder.resolve("kept.txt")));
		assertFalse(Files.exists(this.folder.resolve("failed.txt")));
	}

	@ParameterizedTest
	@EnumSource(Provider.class)
	void aFileDeletedAfterTheListingIsNotAFailure(Provider provider) throws Exception {
		AbstractStorageEngine engine = engineStoring(provider, Map.of("deleted.txt", NOT_FOUND));

		assertDoesNotThrow(() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced")));
		assertDoesNotThrow(() -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, localFolder("copied")));
	}

	@ParameterizedTest
	@EnumSource(Provider.class)
	void aFolderThatHoldsNothingIsNotAFailure(Provider provider) throws Exception {
		AbstractStorageEngine engine = engineStoring(provider, Map.of());

		assertDoesNotThrow(() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced")));
		assertDoesNotThrow(() -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, localFolder("copied")));
	}

	@ParameterizedTest
	@EnumSource(Provider.class)
	void theMarkerOfAFolderIsNotAFileThatIsMissing(Provider provider) throws Exception {
		AbstractStorageEngine engine = engineStoring(provider,
				Map.of("reports/", ARRIVES, "reports/monthly.txt", ARRIVES));

		assertDoesNotThrow(() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced")));
		assertDoesNotThrow(() -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, localFolder("copied")));

		assertEquals(CONTENT, Files.readString(this.folder.resolve("synced/reports/monthly.txt")));
		assertEquals(CONTENT, Files.readString(this.folder.resolve("copied/reports/monthly.txt")));
	}

	@ParameterizedTest
	@EnumSource(Provider.class)
	void theOtherDownloadsLeaveOutAFileThatFails(Provider provider) throws Exception {
		AbstractStorageEngine engine = engineStoring(provider, Map.of("kept.txt", ARRIVES, "failed.txt", FAILS));

		assertDoesNotThrow(() -> engine.syncStorageToLocal(STORED_FOLDER, localFolder("synced")));
		assertDoesNotThrow(() -> engine.copyToLocal(STORED_FOLDER, localFolder("copied")));

		assertEquals(CONTENT, Files.readString(this.folder.resolve("synced/kept.txt")));
		assertEquals(CONTENT, Files.readString(this.folder.resolve("copied/kept.txt")));
	}

	@Test
	void theLocalFileSystemThrowsForAFileItCannotCopy() throws Exception {
		AbstractStorageEngine engine = localFileSystemEngine();
		Path stored = Files.createDirectories(this.folder.resolve("storage").resolve(STORED_FOLDER));
		Path failed = Files.writeString(stored.resolve("failed.txt"), CONTENT);
		Files.setPosixFilePermissions(failed, Set.of());
		assumeFalse(Files.isReadable(failed), "the user who runs the tests can read every file");

		assertThrows(IOException.class,
				() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced")));
		assertThrows(IOException.class, () -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, localFolder("copied")));
	}

	@Test
	void theLocalFileSystemCopiesEveryFile() throws Exception {
		AbstractStorageEngine engine = localFileSystemEngine();
		Path stored = Files.createDirectories(this.folder.resolve("storage").resolve(STORED_FOLDER));
		Files.writeString(stored.resolve("kept.txt"), CONTENT);

		engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced"));

		assertEquals(CONTENT, Files.readString(this.folder.resolve("synced/kept.txt")));
	}

	@Test
	void theLocalFileSystemHasNothingToCopyForAPathThatIsNotThere() throws Exception {
		AbstractStorageEngine engine = localFileSystemEngine();

		assertDoesNotThrow(() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced")));
		assertDoesNotThrow(() -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, localFolder("copied")));
	}

	@Test
	void anEngineThatCannotTellWhichFilesFailedSaysSo() {
		AbstractStorageEngine engine = new SFTPStorageEngine();

		assertThrows(UnsupportedOperationException.class,
				() -> engine.syncStorageToLocalRequireAllFiles(STORED_FOLDER, localFolder("synced")));
		assertThrows(UnsupportedOperationException.class,
				() -> engine.copyToLocalRequireAllFiles(STORED_FOLDER, localFolder("copied")));
	}

	@Test
	void theMessageNamesTheFirstTenFilesAndCountsTheRest() {
		List<String> failedFiles = IntStream.rangeClosed(1, 12).mapToObj(number -> "file-" + number).toList();
		Exception firstFailure = new IOException("timed out");

		IncompleteDownloadException failure = new IncompleteDownloadException(STORED_FOLDER, failedFiles, firstFailure);

		assertEquals("Could not download 12 of the files in stored: file-1, file-2, file-3, file-4, file-5, file-6, "
				+ "file-7, file-8, file-9, file-10 and 2 more", failure.getMessage());
		assertEquals(failedFiles, failure.getFailedFiles());
		assertSame(firstFailure, failure.getCause());
	}

	/*
	 * The storages
	 */

	private String localFolder(String name) {
		return this.folder.resolve(name).toString();
	}

	private LocalFileSystemStorageEngine localFileSystemEngine() throws IOException {
		LocalFileSystemStorageEngine engine = new LocalFileSystemStorageEngine();
		engine.pathPrefixRoot = Files.createDirectories(this.folder.resolve("storage")).toAbsolutePath().normalize();
		return engine;
	}

	/**
	 * Builds a storage engine over a faked cloud provider.
	 *
	 * @param provider the cloud provider
	 * @param answers  the files in the stored folder, each with the status its
	 *                 download is answered with. A name that ends in a slash is the
	 *                 marker of a folder
	 * @return the engine, which retries a failed download without waiting
	 */
	private static AbstractStorageEngine engineStoring(Provider provider, Map<String, Integer> answers)
			throws ReflectiveOperationException {
		// a provider lists its files in the order of their names
		Map<String, Integer> listed = new TreeMap<>(answers);
		AbstractStorageEngine engine = switch (provider) {
		case AZURE -> azureEngine(listed);
		case S3 -> s3Engine(listed);
		case GOOGLE -> googleEngine(listed);
		};
		engine.retryDelayMillis = 0;
		return engine;
	}

	private static AzureBlobStorageEngine azureEngine(Map<String, Integer> answers)
			throws ReflectiveOperationException {
		BlobContainerClient container = mock();
		List<BlobItem> items = new ArrayList<>();
		for (Map.Entry<String, Integer> answer : answers.entrySet()) {
			String name = answer.getKey();
			items.add(new BlobItem().setName(name).setProperties(new BlobItemProperties().setContentLength(sizeOf(name))
					.setLastModified(LAST_MODIFIED.atOffset(ZoneOffset.UTC))));
			BlobClient blob = mock();
			when(blob.downloadToFile(anyString(), eq(true))).thenAnswer(call -> {
				if (answer.getValue() != ARRIVES) {
					throw azureError(answer.getValue());
				}
				write(Path.of(call.<String>getArgument(0)));
				return null;
			});
			when(container.getBlobClient(name)).thenReturn(blob);
		}
		PagedIterable<BlobItem> listing = mock();
		when(listing.iterator()).thenAnswer(call -> items.iterator());
		when(container.listBlobs()).thenReturn(listing);
		when(container.listBlobs(any(), any())).thenReturn(listing);
		// a container is made with the first file put in it
		when(container.exists()).thenReturn(!answers.isEmpty());
		BlobServiceClient account = mock();
		when(account.getBlobContainerClient(STORED_FOLDER)).thenReturn(container);

		AzureBlobStorageEngine engine = new AzureBlobStorageEngine();
		setField(AzureBlobStorageEngine.class, "blobServiceClient", engine, account);
		return engine;
	}

	private static BlobStorageException azureError(int status) {
		HttpResponse response = mock();
		when(response.getStatusCode()).thenReturn(status);
		when(response.getHeaders()).thenReturn(new HttpHeaders());
		return new BlobStorageException("storage answered " + status, response, null);
	}

	private static S3StorageEngine s3Engine(Map<String, Integer> answers) throws ReflectiveOperationException {
		List<S3Object> objects = new ArrayList<>();
		for (String name : answers.keySet()) {
			objects.add(S3Object.builder().key(STORED_FOLDER + "/" + name).size(sizeOf(name))
					.lastModified(LAST_MODIFIED).build());
		}
		ListObjectsV2Iterable listing = mock();
		when(listing.contents()).thenReturn(objects::iterator);
		S3Client client = mock();
		when(client.listObjectsV2Paginator(any(ListObjectsV2Request.class))).thenReturn(listing);
		when(client.getObject(any(GetObjectRequest.class))).thenAnswer(call -> {
			String name = call.<GetObjectRequest>getArgument(0).key().substring(STORED_FOLDER.length() + 1);
			int status = answers.get(name);
			if (status != ARRIVES) {
				throw S3Exception.builder().message("storage answered " + status).statusCode(status).build();
			}
			return new ResponseInputStream<>(GetObjectResponse.builder().build(),
					new ByteArrayInputStream(CONTENT.getBytes(StandardCharsets.UTF_8)));
		});

		S3StorageEngine engine = new S3StorageEngine();
		setField(S3StorageEngine.class, "client", engine, client);
		setField(S3StorageEngine.class, "bucket", engine, "bucket");
		return engine;
	}

	private static GoogleCloudStorageEngine googleEngine(Map<String, Integer> answers)
			throws ReflectiveOperationException {
		List<Blob> blobs = new ArrayList<>();
		for (Map.Entry<String, Integer> answer : answers.entrySet()) {
			Blob blob = mock();
			when(blob.getName()).thenReturn(STORED_FOLDER + "/" + answer.getKey());
			when(blob.getSize()).thenReturn(sizeOf(answer.getKey()));
			when(blob.getUpdateTimeOffsetDateTime()).thenReturn(LAST_MODIFIED.atOffset(ZoneOffset.UTC));
			doAnswer(call -> {
				if (answer.getValue() != ARRIVES) {
					throw new StorageException(answer.getValue(), "storage answered " + answer.getValue());
				}
				write(call.getArgument(0));
				return null;
			}).when(blob).downloadTo(any(Path.class));
			blobs.add(blob);
		}
		Page<Blob> listing = mock();
		when(listing.iterateAll()).thenReturn(blobs);
		Bucket bucket = mock();
		when(bucket.list(any(Storage.BlobListOption[].class))).thenReturn(listing);

		GoogleCloudStorageEngine engine = new GoogleCloudStorageEngine();
		setField(GoogleCloudStorageEngine.class, "bucket", engine, bucket);
		return engine;
	}

	// a folder marker has no content
	private static long sizeOf(String name) {
		return name.endsWith("/") ? 0 : CONTENT.length();
	}

	// fails when a folder is at the path, as writing a downloaded file there does
	private static void write(Path file) {
		try {
			Files.writeString(file, CONTENT);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private static void setField(Class<?> engineClass, String name, Object engine, Object value)
			throws ReflectiveOperationException {
		Field field = engineClass.getDeclaredField(name);
		field.setAccessible(true);
		field.set(engine, value);
	}
}
