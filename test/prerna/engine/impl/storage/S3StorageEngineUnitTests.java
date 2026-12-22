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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.util.MotoServer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * The S3 storage engine against a bucket on a disposable moto server.
 */
class S3StorageEngineUnitTests {

	private static final String BUCKET = "engine-files";

	private static MotoServer moto;
	private static S3StorageEngine engine;

	@TempDir
	Path folder;

	@BeforeAll
	static void openTheEngine() throws Exception {
		moto = MotoServer.start();
		try (S3Client s3 = S3Client.builder().endpointOverride(moto.endpoint()).region(Region.of(MotoServer.REGION))
				.credentialsProvider(StaticCredentialsProvider
						.create(AwsBasicCredentials.create(MotoServer.ACCESS_KEY, MotoServer.SECRET_KEY)))
				.forcePathStyle(true).build()) {
			s3.createBucket(r -> r.bucket(BUCKET));
		}
		Properties smss = new Properties();
		smss.setProperty(S3StorageEngine.S3_REGION_KEY, MotoServer.REGION);
		smss.setProperty(S3StorageEngine.S3_BUCKET_KEY, BUCKET);
		smss.setProperty(S3StorageEngine.S3_ACCESS_KEY, MotoServer.ACCESS_KEY);
		smss.setProperty(S3StorageEngine.S3_SECRET_KEY, MotoServer.SECRET_KEY);
		smss.setProperty(S3StorageEngine.S3_ENDPOINT_KEY, moto.endpoint().toString());
		smss.setProperty(S3StorageEngine.S3_PATH_STYLE_ACCESS_KEY, "true");
		engine = new S3StorageEngine();
		engine.setBasic(true);
		engine.open(smss);
	}

	@AfterAll
	static void closeTheEngine() throws Exception {
		if (engine != null) {
			engine.close();
		}
		if (moto != null) {
			moto.close();
		}
	}

	@Test
	void anUploadedFileIsDownloadedUnchanged() throws Exception {
		byte[] content = new byte[300_000];
		new Random(7).nextBytes(content);
		Path file = Files.write(this.folder.resolve("report.bin"), content);
		Path downloads = Files.createDirectory(this.folder.resolve("downloads"));

		engine.copyToStorage(file.toString(), "reports", Map.of("owner", "sales"));
		engine.copyToLocal("reports/report.bin", downloads.toString(), null);

		assertEquals(List.of("report.bin"), engine.list("reports"));
		assertArrayEquals(content, Files.readAllBytes(downloads.resolve("report.bin")));
	}

	@Test
	void aSyncedFolderIsTheSameOnBothSides() throws Exception {
		Path source = Files.createDirectory(this.folder.resolve("source"));
		Files.writeString(source.resolve("kept.txt"), "kept");
		Files.createDirectory(source.resolve("inner"));
		Files.writeString(source.resolve("inner/file with spaces.txt"), "inner");
		Path target = this.folder.resolve("target");

		engine.syncLocalToStorage(source.toString(), "synced", null);
		Files.delete(source.resolve("kept.txt"));
		engine.syncLocalToStorage(source.toString(), "synced", null);
		engine.syncStorageToLocal("synced", target.toString());

		assertEquals(Set.of("inner/"), Set.copyOf(engine.list("synced")));
		assertEquals("inner", Files.readString(target.resolve("inner/file with spaces.txt")));
	}

	@Test
	void aDeletedFileIsNoLongerListed() throws Exception {
		Path file = Files.writeString(this.folder.resolve("old.txt"), "old");
		engine.copyToStorage(file.toString(), "archive", Map.of());

		engine.deleteFromStorage("archive/old.txt", false);

		assertTrue(engine.list("archive").isEmpty());
	}
}
