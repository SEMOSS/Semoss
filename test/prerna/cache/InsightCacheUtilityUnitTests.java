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
package prerna.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Vector;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.google.gson.stream.JsonReader;

import prerna.auth.utils.AbstractSecurityUtilsUnitTestsSetup;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.ds.rdbms.h2.H2Frame;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.Utility;
import prerna.util.gson.InsightAdapter;

public class InsightCacheUtilityUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	@BeforeEach
	void setUp() throws IOException {
		if (Files.exists(projectDir)) {
			FileUtils.cleanDirectory(projectDir.toFile());
		}
	}

	@Test
	public void testGetInsightCacheFolderPath() throws Exception {
		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";
		Insight in = new Insight();
		in.setRdbmsId(rdbmsId);
		in.setProjectId(projectId);
		in.setProjectName(projectName);

		// set up base folder
		String fileSeparator = java.nio.file.FileSystems.getDefault().getSeparator();

		// test method
		String insightFolderPath = InsightCacheUtility.getInsightCacheFolderPath(in, null);

		// validate
		String expectedPath = Utility
				.normalizePath(projectDir + fileSeparator + projectName + "__" + projectId + fileSeparator) + "app_root"
				+ "/" + "version" + fileSeparator + rdbmsId + fileSeparator + ".cache";
		assertEquals(expectedPath, insightFolderPath);
	}

	@Test
	public void testGetInsightCacheFolderPath2() throws Exception {
		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";

		// test method
		String insightFolderPath = InsightCacheUtility.getInsightCacheFolderPath(projectId, projectName, rdbmsId,
				new HashMap<>());
		// validate
		String fileSeparator = java.nio.file.FileSystems.getDefault().getSeparator();
		String expectedPath = Utility
				.normalizePath(projectDir + fileSeparator + projectName + "__" + projectId + fileSeparator) + "app_root"
				+ "/" + "version" + fileSeparator + rdbmsId + fileSeparator + ".cache";
		assertEquals(expectedPath, insightFolderPath);
	}

	@Test
	public void testGetInsightCacheFolderPathWithParams() throws Exception {
		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";
		Map<String, Object> params = new HashMap<>();
		Vector v = new Vector<String>();
		v.add("Yes");
		v.add("No");
		params.put("colX", v);

		// set up base folder
		String fileSeparator = java.nio.file.FileSystems.getDefault().getSeparator();

		// test method
		String insightFolderPath = InsightCacheUtility.getInsightCacheFolderPath(projectId, projectName, rdbmsId,
				params);

		// validate base path
		String expectedPath = Utility
				.normalizePath(projectDir + fileSeparator + projectName + "__" + projectId + fileSeparator) + "app_root"
				+ "/" + "version" + fileSeparator + rdbmsId + fileSeparator + ".cache" + fileSeparator;
		assertTrue(insightFolderPath.startsWith(expectedPath));

		// validate params to hex value
//			System.out.println(insightFolderPath);
		int lastSlash = insightFolderPath.lastIndexOf(fileSeparator);
		String hex = insightFolderPath.substring(lastSlash + 1);
		assertEquals("a719c9556fea102a118269c9615b5fffdf4ff3f28f9c35789a33928553463c30", hex);
//			System.out.println(hex);
	}

	@Test
	public void testCacheInsight() throws Exception {
		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";

		Path version = projectDir.resolve(projectName + "__" + projectId).resolve("app_root").resolve("version");
		Files.createDirectories(version);

		Insight in = new Insight();
		in.setRdbmsId(rdbmsId);
		in.setProjectId(projectId);
		in.setProjectName(projectName);

		// test method
		File zipFile = null;
		try (MockedStatic<SecurityInsightUtils> ignored = Mockito.mockStatic(SecurityInsightUtils.class)) {
			in.runPixel("Date();");
			zipFile = InsightCacheUtility.cacheInsight(in, new HashSet<>(), new HashMap<>());
		}
		// Create temp/test directory to validate the contents of the zipFile
		File testZipFolder = new File(tempDir + "/test");
		testZipFolder.mkdir();

		// Unzip files
		try (ZipInputStream zis = new ZipInputStream(new FileInputStream(zipFile))) {
			ZipEntry entry;
			while ((entry = zis.getNextEntry()) != null) {
				Path filePath = testZipFolder.toPath().resolve(entry.getName());
				if (entry.isDirectory()) {
					Files.createDirectories(filePath);
				} else {
					Files.createDirectories(filePath.getParent());
					try (BufferedOutputStream bos = new BufferedOutputStream(Files.newOutputStream(filePath))) {
						byte[] buffer = new byte[1024];
						int len;
						while ((len = zis.read(buffer)) > 0) {
							bos.write(buffer, 0, len);
						}
					}
				}
				zis.closeEntry();
			}
		}

		// List files in temp/test directory
		assertEquals(3, testZipFolder.listFiles().length);

		// check that files exist
		File versionFile = new File(tempDir + "/test" + "/.version");
		assertTrue(versionFile.exists());
		File insightCache = new File(tempDir + "/test" + "/InsightCache.json");
		assertTrue(insightCache.exists());
		File viewData = new File(tempDir + "/test" + "/ViewData.json");
		assertTrue(viewData.exists());
	}

	@Test
	void aCachedFrameIsReadFromTheFolderOfTheCache() throws Exception {
		Path outside = tempDir.resolve("outside");
		Files.createDirectories(outside);
		InternalUtility.getCoreProp().setProperty(Constants.INSIGHT_CACHE_DIR, tempDir.resolve("frames").toString());
		Insight insight = savedInsight();
		H2Frame frame = new H2Frame();
		frame.setName("SALES");
		frame.getBuilder().runQuery("CREATE TABLE SALES(A INT)");
		frame.getBuilder().runQuery("INSERT INTO SALES VALUES(1), (2)");
		insight.getVarStore().put("SALES", new NounMetadata(frame, PixelDataType.FRAME));
		File zipFile = cache(insight);
		frame.close();
		String json = Files.readString(zipFile.toPath().resolveSibling(InsightCacheUtility.MAIN_INSIGHT_JSON));
		String changed = json.replaceFirst("\"file\":\"[^\"]*/", "\"file\":\"" + outside + "/");
		Files.delete(zipFile.toPath().resolveSibling("SALES.gz"));

		Insight read;
		try (ZipFile zip = new ZipFile(zipFile); JsonReader reader = new JsonReader(new StringReader(changed))) {
			InsightAdapter adapter = new InsightAdapter(zip);
			adapter.setUserContext(insight);
			read = adapter.read(reader);
		}

		assertNotEquals(json, changed);
		H2Frame loaded = (H2Frame) read.getVarStore().get("SALES").getValue();
		try (ResultSet rows = loaded.execQuery("SELECT COUNT(*) FROM SALES")) {
			rows.next();
			assertEquals(2, rows.getInt(1));
		}
		loaded.close();
		assertEquals(0, outside.toFile().list().length);
	}

	@Test
	void aCacheFolderThatIsALinkToAnotherFolderIsRefused() throws Exception {
		Path outside = Files.createDirectories(tempDir.resolve("linked"));
		Insight insight = savedInsight();
		Path cacheFolder = Path.of(InsightCacheUtility.getInsightCacheFolderPath(insight, null));
		Files.createDirectories(cacheFolder.getParent());
		Files.createSymbolicLink(cacheFolder, outside);

		for (Map<String, Object> parameters : Arrays.<Map<String, Object>>asList(null, Map.of("region", "north"))) {
			assertThrows(IllegalArgumentException.class,
					() -> InsightCacheUtility.getInsightCacheFolderPath(insight, parameters));
		}
	}

	@Test
	void aNewCacheDoesNotWriteToTheFileThatAnOldOneIsALinkTo() throws Exception {
		Path other = Files.writeString(tempDir.resolve("other.txt"), "other");
		Insight insight = savedInsight();
		Path cacheFolder = Path.of(InsightCacheUtility.getInsightCacheFolderPath(insight, null));
		Path otherValues = Files.createDirectories(cacheFolder.resolve("values"));
		Files.createSymbolicLink(cacheFolder.resolve(InsightCacheUtility.INSIGHT_ZIP), other);

		File zipFile = cache(insight);

		assertEquals("other", Files.readString(other));
		assertTrue(Files.isRegularFile(zipFile.toPath(), LinkOption.NOFOLLOW_LINKS));
		assertTrue(Files.isDirectory(otherValues));
	}

	private static Insight savedInsight() {
		Insight insight = new Insight();
		insight.setRdbmsId("rdbmsId");
		insight.setProjectId("projectId");
		insight.setProjectName("projectName");
		return insight;
	}

	private static File cache(Insight insight) throws IOException {
		try (MockedStatic<SecurityInsightUtils> ignored = Mockito.mockStatic(SecurityInsightUtils.class)) {
			return InsightCacheUtility.cacheInsight(insight, new HashSet<>(), new HashMap<>());
		}
	}

	@Test
	public void testCacheInvalidInsight() throws Exception {
		// insight folder test vars
		String rdbmsId = null;
		String projectId = "projectId";
		String projectName = "projectName";
		Insight in = new Insight();
		in.setRdbmsId(rdbmsId);
		in.setProjectId(projectId);
		in.setProjectName(projectName);

		try {
			InsightCacheUtility.cacheInsight(in, null, null);
			fail();
		} catch (IOException e) {
			assertEquals("Cannot jsonify an insight that is not saved", e.getMessage());
		}
	}

	@Test
	public void testWriteInsightCacheVersion() throws Exception {
		File versionFilePath = new File(tempDir.toFile(), ".version");
		assertFalse(versionFilePath.exists());
		versionFilePath = InsightCacheUtility.writeInsightCacheVersion(versionFilePath.getAbsolutePath());
		assertTrue(versionFilePath.exists());

		String contents = FileUtils.readFileToString(versionFilePath);
		assertTrue(contents.startsWith(InsightCacheUtility.VERSION_HEADER));
	}

	@Test
	public void testAddToZipFile() throws Exception {
		// create file to add to zip
		File fileToAdd = new File(tempDir.toFile(), "hello.txt");
		fileToAdd.createNewFile();
		FileUtils.writeStringToFile(fileToAdd, "hello world", Charset.defaultCharset());

		// create zip file
		String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();
		File zipFile = new File(tempDir + DIR_SEPARATOR + "test.zip");

		FileOutputStream fos = new FileOutputStream(zipFile.getAbsolutePath());
		try (ZipOutputStream zos = new ZipOutputStream(fos)) {
			try {
				countFiles(zipFile.getAbsolutePath());
				fail("zip should be empty");
			} catch (Exception e) {
				assertEquals("zip file is empty", e.getMessage());
			}
			InsightCacheUtility.addToZipFile(fileToAdd, zos);
			zos.close();
			assertEquals(1, countFiles(zipFile.getAbsolutePath()));
		}
		fos.close();

	}

	private static int countFiles(String zipFilePath) throws IOException {
		int fileCount = 0;
		try (ZipFile zipFile = new ZipFile(zipFilePath)) {
			Enumeration<? extends ZipEntry> entries = zipFile.entries();
			while (entries.hasMoreElements()) {
				ZipEntry entry = entries.nextElement();
				if (!entry.isDirectory()) {
					fileCount++;
				}
			}
		}
		return fileCount;
	}

	// @Test
	public void testReadInsightCache() throws IOException {

		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";

		Path version = projectDir.resolve(projectName + "__" + projectId).resolve("app_root").resolve("version");
		Files.createDirectories(version);

		String myProjSmss = projectName + "__" + projectId + ".smss";
		File projSmss = new File(projectDir.toFile(), myProjSmss);

		Properties projProps = new Properties();
		projProps.setProperty(Constants.PROJECT, projectId);
		projProps.setProperty(Constants.PROJECT_ALIAS, projectName);
		projProps.setProperty(Constants.PROJECT_TYPE, "prerna.project.impl.Project");
		projProps.setProperty(Constants.RDBMS_INSIGHTS, "project/@PROJECT@/insights_database");
		projProps.setProperty(Constants.RDBMS_INSIGHTS_TYPE, "H2_DB");
		projProps.setProperty(Constants.DRIVER, "org.h2.Driver");
		projProps.setProperty(Constants.RDBMS_TYPE, "H2_DB");
		projProps.setProperty(Constants.USERNAME, "sa");
		projProps.setProperty(Constants.PASSWORD, "");
		projProps.setProperty(Constants.CONNECTION_URL, "jdbc:h2:nio:@BaseFolder@/project/" + projectName + "__"
				+ projectId + "/insights_database;query_timeout=180000;cache_size=32768");

		Files.createDirectories(projectDir);
		// save prop file
		try (FileOutputStream out = new FileOutputStream(projSmss)) {
			projProps.store(out, "Project Properties");
		}

		Insight in = new Insight();
		in.setRdbmsId(rdbmsId);
		in.setProjectId(projectId);
		in.setProjectName(projectName);
		InternalUtility.setProjectSmssPath(projectId, projSmss.getAbsolutePath());

		try (MockedStatic<SecurityInsightUtils> ignored = Mockito.mockStatic(SecurityInsightUtils.class)) {
			in.runPixel("Date();");

			try (MockedStatic<SecurityProjectUtils> ignored2 = Mockito.mockStatic(SecurityProjectUtils.class)) {
				in.getPixelList();
			}
			// test method
			InsightCacheUtility.cacheInsight(in, new HashSet<>(), new HashMap<>());
		}

		Insight newInsight = null;
		try (MockedStatic<SecurityInsightUtils> ignored2 = Mockito.mockStatic(SecurityInsightUtils.class);
				MockedStatic<SecurityProjectUtils> ignored = Mockito.mockStatic(SecurityProjectUtils.class)) {
			newInsight = InsightCacheUtility.readInsightCache(in);
		}
		// validate insight info is read
		assertEquals(projectId, newInsight.getProjectId());
		assertEquals(projectName, newInsight.getProjectName());

		Utility.getProject(projectId).close();
	}

	@Test
	public void testGetCachedInsightViewData() throws IOException {
		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";
		Insight in = new Insight();
		in.setRdbmsId(rdbmsId);
		in.setProjectId(projectId);
		in.setProjectName(projectName);
		in.runPixel("Date();");

		// cache the insight
		InsightCacheUtility.cacheInsight(in, new HashSet<>(), new HashMap<>());

		// test method
		Map<String, Object> viewData = InsightCacheUtility.getCachedInsightViewData(in, null);
		// validate insight info is read
		assertFalse(viewData.isEmpty());
		assertFalse(viewData.get("insightID").toString().isEmpty());
	}

	// this needs fixed
	// @Test
	public void testDeleteCache() throws Exception {
		String fileSeparator = java.nio.file.FileSystems.getDefault().getSeparator();

		// insight folder test vars
		String rdbmsId = "rdbmsId";
		String projectId = "projectId";
		String projectName = "projectName";
		String myProjSmss = projectName + "__" + projectId + ".smss";
		File projSmss = new File(projectDir.toFile(), myProjSmss);

		Properties projProps = new Properties();
		projProps.setProperty(Constants.PROJECT, projectId);
		projProps.setProperty(Constants.PROJECT_ALIAS, projectName);
		projProps.setProperty(Constants.PROJECT_TYPE, "prerna.project.impl.Project");
		projProps.setProperty(Constants.RDBMS_INSIGHTS, "project/@PROJECT@/insights_database");
		projProps.setProperty(Constants.RDBMS_INSIGHTS_TYPE, "H2_DB");
		projProps.setProperty(Constants.DRIVER, "org.h2.Driver");
		projProps.setProperty(Constants.RDBMS_TYPE, "H2_DB");
		projProps.setProperty(Constants.USERNAME, "sa");
		projProps.setProperty(Constants.PASSWORD, "");
		projProps.setProperty(Constants.CONNECTION_URL, "jdbc:h2:nio:@BaseFolder@/project/" + projectName + "__"
				+ projectId + "/insights_database;query_timeout=180000;cache_size=32768");

		Files.createDirectories(projectDir);
		// save prop file
		try (FileOutputStream out = new FileOutputStream(projSmss)) {
			projProps.store(out, "Project Properties");
		}

		String myProjectFolderPath = Utility.normalizePath(projectDir + fileSeparator + projectName + "__" + projectId);

		Insight in = new Insight();
		in.setRdbmsId(rdbmsId);
		in.setProjectId(projectId);
		in.setProjectName(projectName);
		InternalUtility.setProjectSmssPath(projectId, projSmss.getAbsolutePath());

		// set up base folder
		try (MockedStatic<SecurityInsightUtils> ignored = Mockito.mockStatic(SecurityInsightUtils.class)) {

			// insight folder is empty
			String insightCacheFolderPath = InsightCacheUtility.getInsightCacheFolderPath(projectId, projectName,
					rdbmsId, null);
			// need to make sure the insight cache folder exists
			File projectFolder = new File(myProjectFolderPath);
			assertTrue(projectFolder.exists());

			File versionFolder = new File(myProjectFolderPath + fileSeparator + "app_root" + fileSeparator + "version");
			assertTrue(versionFolder.exists());

			File rdbmsFolder = new File(myProjectFolderPath + fileSeparator + "app_root" + fileSeparator + "version"
					+ fileSeparator + rdbmsId);
			rdbmsFolder.mkdir();
			assertTrue(rdbmsFolder.exists());

			File cacheFolder = new File(myProjectFolderPath + fileSeparator + "app_root" + fileSeparator + "version"
					+ fileSeparator + rdbmsId + fileSeparator + ".cache");
			cacheFolder.mkdir();
			assertTrue(cacheFolder.exists());
			assertEquals(0, cacheFolder.list().length);

			// add files to cache folder to test deletion
			File testFolder = new File(insightCacheFolderPath + fileSeparator + "testFolder");
			testFolder.mkdir();
			assertTrue(testFolder.exists());

			File testFile = new File(insightCacheFolderPath + fileSeparator + "hello.txt");
			testFile.createNewFile();
			assertTrue(testFile.exists());

			assertEquals(2, cacheFolder.list().length);

			// test method
			InsightCacheUtility.deleteCache(projectId, projectName, rdbmsId, null, false);
			assertEquals(0, cacheFolder.list().length);

			IProject proj = Utility.getProject(projectId);
			proj.close();
		}
	}

	@Test
	public void testIsRefreshDue_onceAScheduledTimeHasPassed() throws Exception {
		// every day at 6 AM in the application's time zone
		String daily = "0 0 6 * * ?";
		ZoneId zone = Utility.getApplicationZoneIdObj();
		Instant cachedAt = ZonedDateTime.of(2026, 3, 2, 9, 0, 0, 0, zone).toInstant();

		// the next refresh is on March 3 at 6 AM
		assertFalse(InsightCacheUtility.isRefreshDue(daily, cachedAt,
				ZonedDateTime.of(2026, 3, 3, 5, 59, 59, 0, zone).toInstant()));
		assertTrue(InsightCacheUtility.isRefreshDue(daily, cachedAt,
				ZonedDateTime.of(2026, 3, 3, 6, 0, 0, 0, zone).toInstant()));
		assertTrue(InsightCacheUtility.isRefreshDue(daily, cachedAt,
				ZonedDateTime.of(2026, 3, 9, 1, 0, 0, 0, zone).toInstant()));
	}

	@Test
	public void testIsRefreshDue_neverForAScheduleWithNoTimeLeft() throws Exception {
		Instant cachedAt = Instant.parse("2026-03-02T09:00:00Z");
		assertFalse(
				InsightCacheUtility.isRefreshDue("0 0 6 1 1 ? 2020", cachedAt, Instant.parse("2027-01-01T00:00:00Z")));
	}

	@Test
	public void testUnzipFile() throws Exception {
		// create file to add to zip
		String fileContents = "hello world!!!!!!!!!";
		File fileToAdd = new File(tempDir.toFile(), "hello.txt");
		fileToAdd.createNewFile();
		FileUtils.writeStringToFile(fileToAdd, fileContents, Charset.defaultCharset());

		// create zip file
		String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();
		File zipFile = new File(tempDir + DIR_SEPARATOR + "test.zip");

		FileOutputStream fos = new FileOutputStream(zipFile.getAbsolutePath());
		try (ZipOutputStream zos = new ZipOutputStream(fos)) {
			InsightCacheUtility.addToZipFile(fileToAdd, zos);
			zos.close();
			assertEquals(1, countFiles(zipFile.getAbsolutePath()));
		}
		fos.close();
		// remove temp file added to zip
		fileToAdd.delete();
		assertFalse(fileToAdd.exists());

		// unzip file
		ZipFile zip = new ZipFile(zipFile);
		String newFile = tempDir.toFile().getAbsolutePath() + DIR_SEPARATOR + "output.txt";
		InsightCacheUtility.unzipFile(zip, "hello.txt", newFile);
		zip.close();

		// validations
		File unzippedFile = new File(newFile);
		assertTrue(unzippedFile.exists());
	}

}
