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
package prerna.reactor.project;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.reactor.engine.UploadEngineReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.UploadInputUtility;

/**
 * Each test uploads a zip as a user who is not an admin. The zip holds an H2
 * file with a function in Java.
 */
class UploadedDatabaseFilesUnitTests {

	@TempDir
	Path server;

	private final List<MockedStatic<?>> mocks = new ArrayList<>();
	private final Insight insight = mock(Insight.class);
	private MockedStatic<SecurityProjectUtils> projects;
	private Path base;
	private Properties savedCoreProp;
	private byte[] databaseWithCode;

	@BeforeEach
	void createTheServer() throws Exception {
		this.savedCoreProp = InternalUtility.getCoreProp();
		this.base = Files.createDirectories(this.server.resolve("base"));
		Files.createDirectories(this.base.resolve("db"));
		Files.createDirectories(this.base.resolve("project"));
		Properties rdfMap = new Properties();
		rdfMap.setProperty(Constants.BASE_FOLDER, this.base.toString());
		InternalUtility.setCoreProp(rdfMap);
		InternalUtility.setProjectIds("another-project");

		when(this.insight.getUser()).thenReturn(new User());
		when(this.insight.getInsightFolder())
				.thenReturn(Files.createDirectories(this.server.resolve("insight")).toString());
		for (Class<?> security : List.of(AbstractSecurityUtils.class, CatalogAdminSettings.class,
				SecurityAdminUtils.class)) {
			this.mocks.add(mockStatic(security));
		}
		this.projects = mockStatic(SecurityProjectUtils.class);
		this.mocks.add(this.projects);
		MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
		engines.when(() -> SecurityEngineUtils.getEngineTypeAndSubTypeAndCost(any())).thenCallRealMethod();
		this.mocks.add(engines);

		Path database = this.server.resolve("made");
		try (Connection connection = DriverManager.getConnection("jdbc:h2:" + database);
				Statement statement = connection.createStatement()) {
			statement.execute("CREATE ALIAS TWICE AS 'int twice(int i) { return 2 * i; }'");
		}
		this.databaseWithCode = Files.readAllBytes(Path.of(database + ".mv.db"));
	}

	@AfterEach
	void restore() {
		this.mocks.forEach(MockedStatic::close);
		InternalUtility.setProjectIds("");
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@Test
	void anEngineWithCodeInItsDatabaseIsRefusedAndLeavesNoFiles() throws Exception {
		String smss = smss(Constants.ENGINE, "engine-1", Constants.ENGINE_ALIAS, "Sales", Constants.ENGINE_TYPE,
				RDBMSNativeEngine.class.getName(), Constants.RDBMS_TYPE, "H2_DB", Constants.CONNECTION_URL,
				"jdbc:h2:@BaseFolder@/db/@ENGINE@/database");

		SemossPixelException refused = upload(new UploadEngineReactor(),
				Map.of("Sales__engine-1/database.mv.db", this.databaseWithCode, "Sales__engine-1.smss", text(smss)));

		assertTrue(refused.getMessage().contains("It holds a Java function"), refused.getMessage());
		assertEquals(List.of(), filesIn("db"));
	}

	@Test
	void aProjectWithCodeInItsInsightsDatabaseIsRefusedAndLeavesNoFiles() throws Exception {
		SemossPixelException refused = upload(new UploadProjectReactor(),
				Map.of("Reports__project-1/insights_database.mv.db", this.databaseWithCode, "Reports__project-1.smss",
						text(projectSmss("project/@PROJECT@/insights_database"))));

		assertTrue(refused.getMessage().contains("It holds a Java function"), refused.getMessage());
		assertEquals(List.of(), filesIn("project"));
	}

	@Test
	void anAppWithCodeInItsInsightsDatabaseIsRefusedAndKeepsTheAppItWouldReplace() throws Exception {
		Path smss = Files.createFile(this.base.resolve("project/Reports__project-1.smss"));
		this.projects.when(() -> SecurityProjectUtils.projectExists("project-1")).thenReturn(true);

		SemossPixelException refused = upload(new UploadProjectAppReactor(), appWithDatabase(this.databaseWithCode));

		assertTrue(refused.getMessage().contains("It holds a Java function"), refused.getMessage());
		assertEquals(List.of(smss.toFile()), filesIn("project"));
	}

	@Test
	void anAppWhoseDatabaseChangesDuringTheUploadIsRefusedAndLeavesNoFiles() throws Exception {
		this.projects.when(() -> SecurityProjectUtils.projectExists("project-1")).thenAnswer(call -> {
			try (Stream<Path> unzipped = Files.walk(this.server.resolve("insight"))) {
				Path database = unzipped.filter(file -> file.endsWith("insights_database.mv.db")).findFirst()
						.orElseThrow();
				Files.write(database, this.databaseWithCode);
			}
			return false;
		});

		SemossPixelException refused = upload(new UploadProjectAppReactor(), appWithDatabase(emptyDatabase()));

		assertTrue(refused.getMessage().contains("It holds a Java function"), refused.getMessage());
		assertEquals(List.of(), filesIn("project"));
	}

	@Test
	void anAppIsRefusedWhileAnotherUploadHasItsId() throws Exception {
		InternalUtility.addProjectId("project-1");

		SemossPixelException refused = upload(new UploadProjectAppReactor(), appWithDatabase(emptyDatabase()));

		assertEquals("Project id already exists", refused.getMessage());
		assertEquals(List.of(), filesIn("project"));
	}

	@Test
	void anAppThatNamesTheDatabaseOfAnotherFolderIsRefused() throws Exception {
		SemossPixelException refused = upload(new UploadProjectAppReactor(),
				Map.of("Reports__project-1.smss", text(projectSmss("db/security/database"))));

		assertTrue(refused.getMessage().endsWith("these settings cannot be saved: " + Constants.RDBMS_INSIGHTS),
				refused.getMessage());
		assertEquals(List.of(), filesIn("project"));
	}

	private SemossPixelException upload(AbstractReactor reactor, Map<String, byte[]> files) throws IOException {
		Path zip = this.server.resolve("upload.zip");
		try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(zip))) {
			for (Map.Entry<String, byte[]> file : files.entrySet()) {
				out.putNextEntry(new ZipEntry(file.getKey()));
				out.write(file.getValue());
				out.closeEntry();
			}
		}
		reactor.setInsight(this.insight);
		reactor.setNounStore(new NounStore("test"));
		try (MockedStatic<UploadInputUtility> input = mockStatic(UploadInputUtility.class, CALLS_REAL_METHODS)) {
			input.when(() -> UploadInputUtility.getFilePath(any(NounStore.class), any(Insight.class)))
					.thenReturn(zip.toString());
			return assertThrows(SemossPixelException.class, reactor::execute);
		}
	}

	private static Map<String, byte[]> appWithDatabase(byte[] database) throws IOException {
		return Map.of("insights_database.mv.db", database, "Reports__project-1.smss",
				text(projectSmss("project/@PROJECT@/insights_database")));
	}

	private byte[] emptyDatabase() throws Exception {
		Path database = this.server.resolve("empty");
		DriverManager.getConnection("jdbc:h2:" + database).close();
		return Files.readAllBytes(Path.of(database + ".mv.db"));
	}

	private static String projectSmss(String insightsDatabase) throws IOException {
		return smss(Constants.PROJECT, "project-1", Constants.PROJECT_ALIAS, "Reports", Constants.RDBMS_INSIGHTS,
				insightsDatabase);
	}

	/** The text of an smss file, from each name followed by its value. */
	private static String smss(String... namesAndValues) throws IOException {
		Properties settings = new Properties();
		for (int i = 0; i < namesAndValues.length; i += 2) {
			settings.setProperty(namesAndValues[i], namesAndValues[i + 1]);
		}
		StringWriter text = new StringWriter();
		settings.store(text, null);
		return text.toString();
	}

	private static byte[] text(String text) {
		return text.getBytes(StandardCharsets.UTF_8);
	}

	private List<File> filesIn(String folder) throws IOException {
		try (Stream<Path> files = Files.list(this.base.resolve(folder))) {
			return files.map(Path::toFile).toList();
		}
	}
}
