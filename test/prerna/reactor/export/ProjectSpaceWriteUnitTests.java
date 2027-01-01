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
package prerna.reactor.export;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IStorageEngine;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.storage.PullFromStorageReactor;
import prerna.reactor.storage.SyncStorageToLocalReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.git.reactors.DownloadAssetReactor;

/**
 * Checks that a user who can only view a project reads its files without
 * leaving any of their own in it.
 */
class ProjectSpaceWriteUnitTests {

	private static final String PROJECT_ID = "4f1c1d1e-7c1e-4a55-9e0f-1f0f6a3b2c10";
	private static final String FILE_PATH = ReactorKeysEnum.FILE_PATH.getKey();
	private static final String SPACE = ReactorKeysEnum.SPACE.getKey();

	@TempDir
	Path tempDir;

	private Path insightFolder;
	private Path projectFolder;
	private Insight insight;
	private IStorageEngine storage;
	private final User user = new User();
	private MockedStatic<SecurityCachedAccessUtils> access;
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	@BeforeEach
	void aProjectTheUserCanView() throws IOException {
		this.insightFolder = Files.createDirectories(this.tempDir.resolve("insight"));
		this.projectFolder = Files.createDirectories(this.tempDir.resolve("project"));
		Path reports = Files.createDirectories(this.projectFolder.resolve("reports"));
		try (PDDocument document = new PDDocument()) {
			document.addPage(new PDPage());
			document.save(reports.resolve("sales.pdf").toFile());
		}

		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(PROJECT_ID);
		when(project.getProjectName()).thenReturn("Sales");
		opened(mockStatic(Utility.class, call -> switch (call.getMethod().getName()) {
		case "getDIHelperProperty" -> null;
		case "getProject" -> project;
		default -> call.callRealMethod();
		}));
		opened(mockStatic(AssetUtility.class,
				call -> "getProjectAppRootFolder".equals(call.getMethod().getName()) ? this.projectFolder.toString()
						: call.callRealMethod()));
		opened(mockStatic(EngineUtility.class))
				.when(() -> EngineUtility.getSpecificEngineAssetsFolder(any(), eq(PROJECT_ID), any()))
				.thenReturn(this.projectFolder.resolve("version/assets").toString());
		opened(mockStatic(AbstractSecurityUtils.class));
		this.access = opened(mockStatic(SecurityCachedAccessUtils.class));
		this.access.when(SecurityCachedAccessUtils::isSecurityDatabaseLoaded).thenReturn(true);
		userHolds(AccessPermissionEnum.READ_ONLY);
		ThreadStore.setUser(this.user);
		opened(mockStatic(SecurityProjectUtils.class))
				.when(() -> SecurityProjectUtils.userCanViewProject(any(), eq(PROJECT_ID))).thenReturn(true);

		this.storage = mock(IStorageEngine.class);
		this.insight = mock(Insight.class);
		when(this.insight.getInsightFolder()).thenReturn(this.insightFolder.toString());
	}

	@AfterEach
	void closeMocks() {
		this.mocks.reversed().forEach(MockedStatic::close);
		ThreadStore.remove();
	}

	static Stream<AbstractReactor> reactorsThatWriteToTheSpace() {
		return Stream.of(new WriteObjectToFileReactor(), new PdfToImageReactor(), new PullFromStorageReactor(),
				new SyncStorageToLocalReactor());
	}

	@ParameterizedTest
	@MethodSource("reactorsThatWriteToTheSpace")
	void writingToAProjectNeedsEditPermission(AbstractReactor reactor) throws IOException {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> run(reactor, "reports/sales.pdf"));

		assertEquals("User does not have permission for this project", refused.getMessage());
		assertEquals(List.of("reports", "reports/sales.pdf"), contents(this.projectFolder));
		verifyNoInteractions(this.storage);
	}

	@Test
	void writingImagesToASavedInsightNeedsEditPermission() throws IOException {
		Files.copy(this.projectFolder.resolve("reports/sales.pdf"), this.insightFolder.resolve("sales.pdf"));
		when(this.insight.isSavedInsight()).thenReturn(true);
		opened(mockStatic(SecurityInsightUtils.class));

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> run(new PdfToImageReactor(), "sales.pdf", null));

		assertEquals("User does not have permission for this insight", refused.getMessage());
		assertEquals(List.of("sales.pdf"), contents(this.insightFolder));
	}

	@Test
	void everyPageOfAPdfIsSavedAsAnImageNextToIt() throws IOException {
		Files.copy(this.projectFolder.resolve("reports/sales.pdf"), this.insightFolder.resolve("sales.pdf"));

		run(new PdfToImageReactor(), "sales.pdf", null);

		assertEquals(List.of("sales.pdf", "sales.pdf_page_1.png"), contents(this.insightFolder));
	}

	@ParameterizedTest
	@ValueSource(strings = { "missing.pdf", "folder" })
	void imagesAreNotMadeFromAPdfThatDoesNotExist(String path) throws IOException {
		Files.createDirectories(this.insightFolder.resolve("folder"));

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> run(new PdfToImageReactor(), path, null));

		assertEquals("No PDF file exists at: " + path, refused.getMessage());
	}

	@Test
	void imagesAreNotMadeFromAFileThatIsNotAPdf() throws IOException {
		Files.writeString(this.insightFolder.resolve("notes.pdf"), "These are notes");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> run(new PdfToImageReactor(), "notes.pdf", null));

		assertEquals("Could not convert notes.pdf to images. Check that it is a valid PDF file that opens without "
				+ "a password", refused.getMessage());
		assertEquals(List.of("notes.pdf"), contents(this.insightFolder));
	}

	@Test
	void filesArePulledIntoAProjectTheUserCanEdit() throws Exception {
		userHolds(AccessPermissionEnum.EDIT);

		run(new PullFromStorageReactor(), "pulled");

		ArgumentCaptor<String> target = ArgumentCaptor.forClass(String.class);
		verify(this.storage).copyToLocal(eq("remote/sales"), target.capture());
		assertTrue(Files.isSameFile(this.projectFolder.resolve("pulled"), Path.of(target.getValue())));
	}

	@Test
	void theEncryptedCopyOfAPdfInAProjectIsSavedInTheInsight() throws IOException {
		run(new EncryptPdfReactor(), "reports/sales.pdf");

		InsightFile encrypted = exported();
		assertEquals(this.insightFolder.resolve("sales-encrypted.pdf"), Path.of(encrypted.getFilePath()));
		assertTrue(encrypted.isDeleteOnInsightClose());
		assertEquals(List.of("sales-encrypted.pdf"), contents(this.insightFolder));
		assertEquals(List.of("reports", "reports/sales.pdf"), contents(this.projectFolder));
	}

	@Test
	void aFolderOfAProjectIsZippedInTheInsight() throws IOException {
		run(new DownloadAssetReactor(), "reports");

		InsightFile zip = exported();
		assertEquals(this.insightFolder.resolve("reports.zip"), Path.of(zip.getFilePath()));
		try (ZipFile made = new ZipFile(zip.getFilePath())) {
			assertEquals(List.of("reports/sales.pdf"), made.stream().map(ZipEntry::getName).toList());
		}
		assertEquals(List.of("reports", "reports/sales.pdf"), contents(this.projectFolder));
	}

	/** Gives the signed in user a permission on the project. */
	private void userHolds(AccessPermissionEnum level) {
		this.access.when(() -> SecurityCachedAccessUtils.getUserPermission(this.user, PROJECT_ID, true))
				.thenReturn(level);
	}

	private void run(AbstractReactor reactor, String path) {
		run(reactor, path, PROJECT_ID);
	}

	/** Runs a reactor on a path in a space, or in the insight when it is null. */
	private void run(AbstractReactor reactor, String path, String space) {
		reactor.In();
		NounStore store = reactor.getNounStore();
		store.makeNoun(FILE_PATH).addLiteral(path);
		if (space != null) {
			store.makeNoun(SPACE).addLiteral(space);
		}
		Map.of(ReactorKeysEnum.VALUE.getKey(), "content", ReactorKeysEnum.PASSWORD.getKey(), "password",
				ReactorKeysEnum.STORAGE_PATH.getKey(), "remote/sales")
				.forEach((key, value) -> store.makeNoun(key).addLiteral(value));
		store.makeNoun(ReactorKeysEnum.STORAGE.getKey()).add(new NounMetadata(this.storage, PixelDataType.STORAGE));
		reactor.setInsight(this.insight);
		reactor.execute();
	}

	/** Reads the file the reactor registered for download. */
	private InsightFile exported() {
		ArgumentCaptor<InsightFile> file = ArgumentCaptor.forClass(InsightFile.class);
		verify(this.insight).addExportFile(any(), file.capture());
		return file.getValue();
	}

	/** Lists everything below a folder, as sorted paths relative to it. */
	private static List<String> contents(Path folder) throws IOException {
		try (Stream<Path> files = Files.walk(folder)) {
			return files.filter(file -> !file.equals(folder)).map(file -> folder.relativize(file).toString()).sorted()
					.toList();
		}
	}

	/** Keeps a static mock to close after the test. */
	private <T> MockedStatic<T> opened(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}
}
