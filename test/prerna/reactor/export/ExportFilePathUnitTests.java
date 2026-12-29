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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.reactors.admin.AdminExportAllUsersReactor;
import prerna.auth.utils.reactors.admin.AdminExportUserDatabasePermissionsReactor;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.AbstractReactor;
import prerna.reactor.project.template.TemplateUtility;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ITask;
import prerna.util.ChromeDriverUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * Checks that an export is only saved in the insight folder, and that a
 * template is only read from a project the user can view.
 */
class ExportFilePathUnitTests {

	private static final String PROJECT_ID = "project-1";
	private static final String FILE_PATH = ReactorKeysEnum.FILE_PATH.getKey();
	private static final String OUTPUT_FILE_PATH = ReactorKeysEnum.OUTPUT_FILE_PATH.getKey();

	@TempDir
	Path tempDir;

	private Path folder;
	private Path outside;
	private Insight insight;
	private MockedStatic<Utility> utility;
	private MockedStatic<ChromeDriverUtility> chrome;
	private MockedStatic<SecurityProjectUtils> projects;
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	@BeforeEach
	void anInsightWithAFolder() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("insight"));
		this.outside = Files.createDirectories(this.tempDir.resolve("outside"));

		this.utility = opened(mockStatic(Utility.class, CALLS_REAL_METHODS));
		this.utility.when(() -> Utility.getDIHelperProperty(any())).thenReturn(null);
		this.chrome = opened(mockStatic(ChromeDriverUtility.class));
		this.projects = opened(mockStatic(SecurityProjectUtils.class));
		opened(mockStatic(AbstractSecurityUtils.class));
		opened(mockStatic(SystemEngineRegistry.class));
		SecurityAdminUtils admin = mock(SecurityAdminUtils.class);
		opened(mockStatic(SecurityAdminUtils.class)).when(() -> SecurityAdminUtils.getInstance(any()))
				.thenReturn(admin);
		WrapperManager wrappers = mock(WrapperManager.class);
		opened(mockStatic(WrapperManager.class)).when(WrapperManager::getInstance).thenReturn(wrappers);

		User user = mock(User.class);
		when(user.getZoneId()).thenReturn(ZoneId.of("UTC"));
		ChromeDriverUtility driver = mock(ChromeDriverUtility.class);
		this.insight = mock(Insight.class);
		when(this.insight.getUser()).thenReturn(user);
		when(this.insight.getInsightFolder()).thenReturn(this.folder.toString());
		when(this.insight.getChromeDriver()).thenReturn(driver);
	}

	/** Keeps a static mock to close after the test. */
	private <T> MockedStatic<T> opened(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}

	@AfterEach
	void closeMocks() {
		this.mocks.reversed().forEach(MockedStatic::close);
	}

	private Object run(AbstractReactor reactor, Map<String, String> inputs) {
		reactor.In();
		NounStore store = reactor.getNounStore();
		inputs.forEach((key, value) -> store.makeNoun(key).addLiteral(value));
		store.makeNoun(PixelDataType.TASK.getKey()).add(new NounMetadata(mock(ITask.class), PixelDataType.TASK));
		reactor.setInsight(this.insight);
		return reactor.execute().getValue();
	}

	/** Reads the export the reactor registered for download. */
	private InsightFile exported() {
		ArgumentCaptor<InsightFile> file = ArgumentCaptor.forClass(InsightFile.class);
		verify(this.insight).addExportFile(any(), file.capture());
		return file.getValue();
	}

	private static List<String> namesIn(Path folder) throws IOException {
		try (Stream<Path> files = Files.list(folder)) {
			return files.map(file -> file.getFileName().toString()).toList();
		}
	}

	static Stream<AbstractReactor> everyExport() {
		return Stream.of(new ToCsvReactor(), new ToTsvReactor(), new ToTxtReactor(), new ToXmlReactor(),
				new ToExcelReactor(), new ToPPTReactor(), new ToDocxReactor(), new ToPdfReactor(),
				new ExportToExcelReactor(), new ExportToExcelNNReactor(), new ExportToPPTReactor(),
				new ExportToPPTNNReactor(), new ExportImageReactor(), new AdminExportAllUsersReactor(),
				new AdminExportUserDatabasePermissionsReactor());
	}

	@ParameterizedTest
	@MethodSource("everyExport")
	void anExportOutsideTheInsightIsRefused(AbstractReactor reactor) throws IOException {
		boolean document = reactor instanceof ToDocxReactor || reactor instanceof ToPdfReactor;
		Map<String, String> inputs = new HashMap<>();
		inputs.put(document ? OUTPUT_FILE_PATH : FILE_PATH, "../outside/report");
		inputs.put(ReactorKeysEnum.FILE_NAME.getKey(), "report");
		inputs.put(ReactorKeysEnum.DELIMITER.getKey(), ";");
		inputs.put(ReactorKeysEnum.HTML.getKey(), "<p>report</p>");
		inputs.put(ReactorKeysEnum.URL.getKey(), "http://localhost");
		inputs.put(ReactorKeysEnum.PASSWORD.getKey(), "password");

		RuntimeException refused = assertThrows(RuntimeException.class, () -> run(reactor, inputs));

		assertTrue(refused.getMessage().contains("The file path does not name a file in the insight folder"),
				refused.getMessage());
		assertEquals(List.of(), namesIn(this.outside));
		assertEquals(List.of(), namesIn(this.folder));
		verify(this.insight, never()).addExportFile(any(), any());
	}

	static Stream<AbstractReactor> exportsThatNeedNoBrowser() {
		return Stream.of(new ToCsvReactor(), new ToTsvReactor(), new ExportToExcelReactor(), new ExportToPPTReactor(),
				new ExportImageReactor());
	}

	@ParameterizedTest
	@MethodSource("exportsThatNeedNoBrowser")
	void aFullPathOnTheServerIsReadBelowTheInsight(AbstractReactor reactor) throws IOException {
		run(reactor, Map.of(FILE_PATH, this.outside.toString(), ReactorKeysEnum.URL.getKey(), "http://localhost"));

		assertTrue(Path.of(exported().getFilePath()).startsWith(this.folder));
		assertEquals(List.of(), namesIn(this.outside));
	}

	@Test
	void anExportWithoutAFolderIsRemovedWithTheInsight() {
		run(new ToCsvReactor(), Map.of(ReactorKeysEnum.FILE_NAME.getKey(), "report"));

		InsightFile file = exported();
		assertEquals(this.folder, Path.of(file.getFilePath()).getParent());
		assertTrue(Files.exists(Path.of(file.getFilePath())));
		assertTrue(file.isDeleteOnInsightClose());
	}

	@Test
	void anExportIsKeptInTheFolderTheCallerAskedFor() {
		run(new ToCsvReactor(), Map.of(FILE_PATH, "reports/2026"));

		InsightFile file = exported();
		assertEquals(this.folder.resolve("reports/2026"), Path.of(file.getFilePath()).getParent());
		assertTrue(Files.exists(Path.of(file.getFilePath())));
		assertFalse(file.isDeleteOnInsightClose());
	}

	@Test
	void anImageIsCapturedAtThePathAfterTheWaitTime() {
		run(new ExportImageReactor(), Map.of(FILE_PATH, "/images/chart.png", ReactorKeysEnum.URL.getKey(),
				"http://localhost", ReactorKeysEnum.IMAGE_WAIT_TIME.getKey(), " 1500 "));

		String image = this.folder.resolve("images/chart.png").toString();
		assertEquals(image, exported().getFilePath());
		this.chrome.verify(() -> ChromeDriverUtility.captureImage(any(), any(), eq(image), any(), eq(1500)));
	}

	@Test
	void aTemplateOfAProjectTheUserCannotViewIsRefused() {
		Map<String, String> inputs = Map.of(ReactorKeysEnum.EXPORT_TEMPLATE.getKey(), "sales",
				ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID);
		try (MockedStatic<TemplateUtility> templates = mockStatic(TemplateUtility.class)) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> run(new ExportToExcelReactor(), inputs));

			assertEquals("Project does not exist or user does not have access to view the project",
					refused.getMessage());
			templates.verifyNoInteractions();
		}
	}

	@Test
	void aTableIsWrittenInATemplateOfItsProject() {
		Map<String, String> inputs = Map.of(ReactorKeysEnum.EXPORT_TEMPLATE.getKey(), "sales",
				ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID, ReactorKeysEnum.SHEET.getKey(), "Sales",
				ReactorKeysEnum.HTML.getKey(), "<table><tr><td>1</td></tr></table>");
		when(this.insight.getVarStore()).thenReturn(new VarStore());
		when(this.insight.getInsightId()).thenReturn("insight-1");
		try (MockedStatic<TemplateUtility> templates = mockStatic(TemplateUtility.class)) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> run(new TableToXLSXReactor(), inputs));
			assertEquals("Project does not exist or user does not have access to view the project",
					refused.getMessage());

			this.projects.when(() -> SecurityProjectUtils.userCanViewProject(any(), eq(PROJECT_ID))).thenReturn(true);
			run(new TableToXLSXReactor(), inputs);

			templates.verify(() -> TemplateUtility.getTemplateFile(PROJECT_ID, "sales"));
		}
	}

	@Test
	void aTemplateNeedsItsProject() {
		Map<String, String> inputs = Map.of(ReactorKeysEnum.EXPORT_TEMPLATE.getKey(), "sales");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> run(new ExportToExcelReactor(), inputs));

		assertEquals("Must input the id of the project the export template is in", refused.getMessage());
	}

	@Test
	void aTemplateOfAProjectTheUserCanViewIsUsed() throws IOException {
		Path template = this.tempDir.resolve("sales.xlsx");
		try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(template)) {
			workbook.createSheet("Sales template");
			workbook.write(out);
		}
		this.projects.when(() -> SecurityProjectUtils.userCanViewProject(any(), eq(PROJECT_ID))).thenReturn(true);
		try (MockedStatic<TemplateUtility> templates = mockStatic(TemplateUtility.class)) {
			templates.when(() -> TemplateUtility.getTemplateFile(PROJECT_ID, "sales")).thenReturn(template.toString());

			run(new ExportToExcelReactor(), Map.of(ReactorKeysEnum.EXPORT_TEMPLATE.getKey(), "sales",
					ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID));
		}

		try (XSSFWorkbook exported = new XSSFWorkbook(Files.newInputStream(Path.of(exported().getFilePath())))) {
			assertEquals("Sales template", exported.getSheetName(0));
		}
	}
}
