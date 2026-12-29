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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.awt.image.BufferedImage;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.ZipOutputStream;

import javax.imageio.ImageIO;

import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.apache.poi.xwpf.extractor.XWPFWordExtractor;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.ITableDataFrame;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.reactors.admin.AdminExportProjectAppReactor;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersDataRow;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.om.InsightPanel;
import prerna.om.InsightSheet;
import prerna.project.api.IProject;
import prerna.query.querystruct.AbstractQueryStruct.QUERY_STRUCT_TYPE;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.reactor.AbstractReactor;
import prerna.reactor.project.template.TemplateUtility;
import prerna.reactor.utils.ExportProjectAppReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.sablecc2.om.task.ITask;
import prerna.sablecc2.om.task.options.TaskOptions;
import prerna.security.HttpHelperUtility;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AgentProjectArchiveUtils;
import prerna.util.AssetUtility;
import prerna.util.ChromeDriverUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ZipUtils;
import prerna.util.insight.InsightUtility;

/**
 * Checks what an export leaves behind: a complete file and closed resources
 * when it works, and an error and no download when it does not.
 */
class ExportWriteUnitTests {

	private static final String PROJECT_ID = "project-1";
	private static final String FILE_NAME = ReactorKeysEnum.FILE_NAME.getKey();
	/** A name that is too long for a file, so opening it to write fails. */
	private static final String NAME_THAT_CANNOT_BE_WRITTEN = "a".repeat(300);

	@TempDir
	Path tempDir;

	private Path folder;
	private User user;
	private Insight insight;
	private ITask task;
	private MockedStatic<Utility> utility;
	private MockedStatic<ChromeDriverUtility> chrome;
	private MockedStatic<SecurityProjectUtils> projects;
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	@BeforeEach
	void anInsightWithATaskOfTwoRows() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("insight"));
		this.utility = opened(mockStatic(Utility.class, CALLS_REAL_METHODS));
		this.utility.when(() -> Utility.getDIHelperProperty(any())).thenReturn(null);
		this.utility.when(Utility::getBaseFolder).thenReturn(this.tempDir.toString());
		this.chrome = opened(mockStatic(ChromeDriverUtility.class));
		this.projects = opened(mockStatic(SecurityProjectUtils.class));
		opened(mockStatic(AbstractSecurityUtils.class));

		this.user = mock(User.class);
		when(this.user.getZoneId()).thenReturn(ZoneId.of("UTC"));
		ChromeDriverUtility driver = mock(ChromeDriverUtility.class);
		this.insight = mock(Insight.class);
		when(this.insight.getUser()).thenReturn(this.user);
		when(this.insight.getInsightFolder()).thenReturn(this.folder.toString());
		when(this.insight.getChromeDriver()).thenReturn(driver);

		String[] headers = { "Name", "Age" };
		this.task = mock(ITask.class);
		when(this.task.hasNext()).thenReturn(true, true, false);
		when(this.task.next()).thenReturn(new HeadersDataRow(headers, new Object[] { "Ann", 41 }),
				new HeadersDataRow(headers, new Object[] { "Bob", 35 }));
		when(this.task.getHeaderInfo()).thenReturn(
				List.of(Map.of("header", "Name", "dataType", "STRING"), Map.of("header", "Age", "dataType", "INT")));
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
		store.makeNoun(PixelDataType.TASK.getKey()).add(new NounMetadata(this.task, PixelDataType.TASK));
		reactor.setInsight(this.insight);
		return reactor.execute().getValue();
	}

	/** Reads the path of the export the reactor registered for download. */
	private Path exported() {
		ArgumentCaptor<InsightFile> file = ArgumentCaptor.forClass(InsightFile.class);
		verify(this.insight, atLeastOnce()).addExportFile(any(), file.capture());
		return Path.of(file.getValue().getFilePath());
	}

	private static List<String> namesIn(Path folder) throws IOException {
		try (Stream<Path> files = Files.list(folder)) {
			return files.map(file -> file.getFileName().toString()).toList();
		}
	}

	private static void writeImage(Path path) throws IOException {
		ImageIO.write(new BufferedImage(4, 3, BufferedImage.TYPE_INT_RGB), "png", path.toFile());
	}

	static Stream<AbstractReactor> textExports() {
		return Stream.of(new ToCsvReactor(), new ToTsvReactor(), new ToTxtReactor(), new ToXmlReactor());
	}

	static Stream<AbstractReactor> rowExports() {
		return Stream.concat(textExports(), Stream.of(new ToExcelReactor()));
	}

	@ParameterizedTest
	@MethodSource("textExports")
	void everyRowIsWrittenAndTheTaskIsClosed(AbstractReactor reactor) throws IOException {
		run(reactor, Map.of(FILE_NAME, "people", ReactorKeysEnum.DELIMITER.getKey(), ";"));

		String content = Files.readString(exported());
		assertTrue(content.contains("Ann") && content.contains("41"), content);
		assertTrue(content.contains("Bob") && content.contains("35"), content);
		verify(this.task).close();
	}

	/** Reads the exported file with an XML parser and gives its root element. */
	private Element exportedXml() throws Exception {
		return Utility.getDocumentBuilderFactory().newDocumentBuilder().parse(exported().toFile()).getDocumentElement();
	}

	private void theTaskHasOneRow(List<Map<String, Object>> headerInfo, Object... values) {
		String[] headers = headerInfo.stream().map(info -> info.get("header").toString()).toArray(String[]::new);
		when(this.task.hasNext()).thenReturn(true, false);
		when(this.task.next()).thenReturn(new HeadersDataRow(headers, values));
		when(this.task.getHeaderInfo()).thenReturn(headerInfo);
	}

	@Test
	void eachRowIsALineOfXml() throws IOException {
		run(new ToXmlReactor(), Map.of(FILE_NAME, "people"));

		assertEquals("""
				<DataTable>
				<Name>"Ann"</Name><Age>41</Age>
				<Name>"Bob"</Name><Age>35</Age>
				</DataTable>""", Files.readString(exported()));
	}

	@Test
	void anyValueCanBeReadBackFromXml() throws Exception {
		theTaskHasOneRow(
				List.of(Map.of("header", "Note", "dataType", "STRING"), Map.of("header", "Range", "dataType", "INT"),
						Map.of("header", "Missing", "dataType", "STRING")),
				"R&D <b>\"caf\u00e9\"</b> ]]> \u0001\uD83D\uDE00", "<5 & >2", null);

		run(new ToXmlReactor(), Map.of(FILE_NAME, "notes"));

		NodeList columns = exportedXml().getElementsByTagName("*");
		assertEquals(3, columns.getLength());
		assertEquals("\"R&D <b>\"\"caf\u00e9\"\"</b> ]]> \uD83D\uDE00\"", columns.item(0).getTextContent());
		assertEquals("<5 & >2", columns.item(1).getTextContent());
		assertEquals("null", columns.item(2).getTextContent());
	}

	@Test
	void anyColumnNameIsAValidElementName() throws Exception {
		theTaskHasOneRow(List.of(Map.of("header", "My Movies__Total Sales"), Map.of("header", "My Movies__Total&Sales"),
				Map.of("header", "2024 (%)__a:b"), Map.of("header", "R\u00e9gion_1")), "a", "b", "c", "d");

		run(new ToXmlReactor(), Map.of(FILE_NAME, "sales"));

		NodeList elements = exportedXml().getElementsByTagName("*");
		List<String> names = new ArrayList<>();
		for (int i = 0; i < elements.getLength(); i++) {
			names.add(elements.item(i).getNodeName());
		}
		assertEquals(List.of("My_x0020_Movies", "Total_x0020_Sales", "Total_x0026_Sales",
				"_x0032_024_x0020__x0028__x0025__x0029_", "a_x003A_b", "R\u00e9gion_1"), names);
	}

	@Test
	void columnNamesThatDifferStayDifferent() throws Exception {
		theTaskHasOneRow(
				List.of(Map.of("header", "a b"), Map.of("header", "a_x0020_b"), Map.of("header", "a_x_b_x12_")), "1",
				"2", "3");

		run(new ToXmlReactor(), Map.of(FILE_NAME, "sales"));

		NodeList elements = exportedXml().getElementsByTagName("*");
		List<String> names = new ArrayList<>();
		for (int i = 0; i < elements.getLength(); i++) {
			names.add(elements.item(i).getNodeName());
		}
		assertEquals(List.of("a_x0020_b", "a_x005F_x0020_b", "a_x_b_x12_"), names);
	}

	@Test
	void aTaskWithoutRowsIsAnEmptyXmlDocument() throws Exception {
		when(this.task.hasNext()).thenReturn(false);

		run(new ToXmlReactor(), Map.of(FILE_NAME, "nobody"));

		Element root = exportedXml();
		assertEquals("DataTable", root.getTagName());
		assertEquals(0, root.getElementsByTagName("*").getLength());
	}

	@Test
	void everyRowIsWrittenToTheWorkbook() throws IOException {
		run(new ToExcelReactor(), Map.of(FILE_NAME, "people"));

		try (InputStream in = Files.newInputStream(exported()); XSSFWorkbook workbook = new XSSFWorkbook(in)) {
			assertEquals("Ann", workbook.getSheetAt(0).getRow(1).getCell(0).getStringCellValue());
			assertEquals("Bob", workbook.getSheetAt(0).getRow(2).getCell(0).getStringCellValue());
		}
		verify(this.task).close();
	}

	@ParameterizedTest
	@MethodSource("rowExports")
	void aTaskThatFailsToCloseDoesNotFailTheExport(AbstractReactor reactor) throws IOException {
		doThrow(new IOException("close")).when(this.task).close();

		run(reactor, Map.of(FILE_NAME, "people", ReactorKeysEnum.DELIMITER.getKey(), ";"));

		assertTrue(Files.size(exported()) > 0);
	}

	static Stream<AbstractReactor> exportsOfOneFile() {
		return Stream.concat(rowExports(),
				Stream.of(new ExportToExcelReactor(), new ExportToPPTReactor(), new ExportToPPTNNReactor()));
	}

	@ParameterizedTest
	@MethodSource("exportsOfOneFile")
	void aFileThatCannotBeWrittenFailsTheExport(AbstractReactor reactor) {
		Map<String, String> inputs = Map.of(FILE_NAME, NAME_THAT_CANNOT_BE_WRITTEN, ReactorKeysEnum.DELIMITER.getKey(),
				";");

		RuntimeException failed = assertThrows(RuntimeException.class, () -> run(reactor, inputs));

		assertTrue(failed.getMessage().toLowerCase().contains("file"), failed.getMessage());
		assertFalse(failed.getMessage().contains(this.folder.toString()), failed.getMessage());
		verify(this.insight, never()).addExportFile(any(), any());
	}

	@Test
	void anEncryptedFileThatCannotBeWrittenFailsTheExport() {
		Map<String, String> inputs = Map.of(FILE_NAME, NAME_THAT_CANNOT_BE_WRITTEN, ReactorKeysEnum.PASSWORD.getKey(),
				"password");

		IllegalStateException failed = assertThrows(IllegalStateException.class,
				() -> run(new ToExcelReactor(), inputs));

		assertEquals("Could not write the encrypted Excel file", failed.getMessage());
		verify(this.insight, never()).addExportFile(any(), any());
	}

	@ParameterizedTest
	@MethodSource("textExports")
	void aFileThatIsMissingRowsIsNotKept(AbstractReactor reactor) throws IOException {
		when(this.task.next())
				.thenReturn(new HeadersDataRow(new String[] { "Name", "Age" }, new Object[] { "Ann", 41 }))
				.thenThrow(new IllegalStateException("The query was cancelled"));
		Map<String, String> inputs = Map.of(FILE_NAME, "people", ReactorKeysEnum.DELIMITER.getKey(), ";");

		IllegalArgumentException failed = assertThrows(IllegalArgumentException.class, () -> run(reactor, inputs));

		assertEquals("The query was cancelled", failed.getMessage());
		assertEquals(List.of(), namesIn(this.folder));
		verify(this.task).close();
	}

	@Test
	void theTemplateOfTheServerIsNotChanged() throws IOException {
		Path template = this.tempDir.resolve("template.xlsx");
		try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(template)) {
			workbook.createSheet("Template");
			workbook.createSheet("Cover");
			workbook.write(out);
		}
		byte[] before = Files.readAllBytes(template);
		this.utility.when(() -> Utility.getDIHelperProperty("EXCEL_EXPORT_TEMPLATE")).thenReturn(template.toString());

		run(new ExportToExcelNNReactor(), Map.of(FILE_NAME, "first"));
		run(new ExportToExcelNNReactor(), Map.of(FILE_NAME, "second"));

		assertArrayEquals(before, Files.readAllBytes(template));
		try (InputStream in = Files.newInputStream(exported()); XSSFWorkbook workbook = new XSSFWorkbook(in)) {
			assertEquals(1, workbook.getNumberOfSheets());
			assertEquals("Cover", workbook.getSheetName(0));
		}
	}

	@Test
	void aTemplateThatCannotBeReadFailsTheExport() {
		String missing = this.tempDir.resolve("missing.xlsx").toString();
		this.projects.when(() -> SecurityProjectUtils.userCanViewProject(any(), eq(PROJECT_ID))).thenReturn(true);
		opened(mockStatic(TemplateUtility.class)).when(() -> TemplateUtility.getTemplateFile(PROJECT_ID, "sales"))
				.thenReturn(missing);
		Map<String, String> inputs = Map.of(ReactorKeysEnum.EXPORT_TEMPLATE.getKey(), "sales",
				ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID);

		IllegalStateException failed = assertThrows(IllegalStateException.class,
				() -> run(new ExportToExcelReactor(), inputs));

		assertEquals("Could not read the export template", failed.getMessage());
	}

	@Test
	void eachCapturedImageIsASlideAndIsThenDeleted() throws IOException {
		this.chrome.when(() -> ChromeDriverUtility.captureImage(any(), any(), anyString(), any(), any()))
				.thenAnswer(capture -> {
					writeImage(Path.of(capture.getArgument(2, String.class)));
					return null;
				});

		run(new ToPPTReactor(), Map.of(FILE_NAME, "slides", ReactorKeysEnum.URL.getKey(), "http://localhost"));

		Path file = exported();
		assertEquals(List.of(file.getFileName().toString()), namesIn(this.folder));
		try (InputStream in = Files.newInputStream(file); XMLSlideShow slideshow = new XMLSlideShow(in)) {
			assertEquals(1, slideshow.getSlides().size());
		}
	}

	@Test
	void theSlidesLeaveThePicturesOfTheUserAlone() throws IOException {
		Path picture = Files.writeString(this.folder.resolve("image1.png"), "the user's picture");
		this.chrome.when(() -> ChromeDriverUtility.captureImage(any(), any(), anyString(), any(), any()))
				.thenAnswer(capture -> {
					writeImage(Path.of(capture.getArgument(2, String.class)));
					return null;
				});

		run(new ToPPTReactor(), Map.of(FILE_NAME, "slides", ReactorKeysEnum.URL.getKey(), "http://localhost"));

		assertEquals("the user's picture", Files.readString(picture));
	}

	@Test
	void anImageThatWasNotCapturedFailsTheSlideshow() {
		Map<String, String> inputs = Map.of(FILE_NAME, "slides", ReactorKeysEnum.URL.getKey(), "http://localhost");

		IllegalStateException failed = assertThrows(IllegalStateException.class, () -> run(new ToPPTReactor(), inputs));

		assertEquals("Could not write the PowerPoint file", failed.getMessage());
		verify(this.insight, never()).addExportFile(any(), any());
	}

	@Test
	void theCapturedImageOfASheetIsPlacedInTheExports() throws IOException {
		InsightSheet sheet = mock(InsightSheet.class);
		when(sheet.getSheetLabel()).thenReturn("Sales");
		when(this.insight.getInsightSheets()).thenReturn(Map.of("0", sheet));
		this.chrome.when(
				() -> ChromeDriverUtility.captureImagePersistent(any(), any(), any(), anyString(), any(), anyInt()))
				.thenAnswer(capture -> {
					writeImage(Path.of(capture.getArgument(3, String.class)));
					return null;
				});

		run(new ExportToExcelNNReactor(), Map.of(FILE_NAME, "sheets"));
		try (InputStream in = Files.newInputStream(exported()); XSSFWorkbook workbook = new XSSFWorkbook(in)) {
			assertEquals("Sales", workbook.getSheetName(0));
			assertEquals(1, workbook.getAllPictures().size());
		}
		Files.delete(exported());

		run(new ExportToPPTNNReactor(), Map.of(FILE_NAME, "slides"));
		try (InputStream in = Files.newInputStream(exported()); XMLSlideShow slideshow = new XMLSlideShow(in)) {
			assertEquals(1, slideshow.getPictureData().size());
		}
		assertEquals(List.of(exported().getFileName().toString()), namesIn(this.folder));
	}

	static Stream<AbstractReactor> exportsOfSheetPictures() {
		return Stream.of(new ExportToExcelNNReactor(), new ExportToPPTNNReactor());
	}

	@ParameterizedTest
	@MethodSource("exportsOfSheetPictures")
	void anExportOfPicturesNeedsTheAddressOfTheInsight(AbstractReactor reactor) throws IOException {
		when(this.insight.getLiveURL()).thenCallRealMethod();

		IllegalStateException failed = assertThrows(IllegalStateException.class,
				() -> run(reactor, Map.of(FILE_NAME, "sheets")));

		assertEquals(Insight.NO_WEB_ADDRESS, failed.getMessage());
		assertEquals(List.of(), namesIn(this.folder));
		verify(this.insight, never()).addExportFile(any(), any());
	}

	/** Puts a panel in the insight with a chart that is exported as a picture. */
	private void theInsightHasAHeatmap() {
		TaskOptions options = mock(TaskOptions.class);
		when(options.getLayout("7")).thenReturn("HeatMap");
		BasicIteratorTask rows = mock(BasicIteratorTask.class);
		when(rows.hasNext()).thenReturn(true, false);
		when(rows.next()).thenReturn(new HeadersDataRow(new String[] { "Name" }, new Object[] { "Ann" }));
		when(rows.getHeaderInfo()).thenReturn(List.of(Map.of("alias", "Name", "type", "STRING")));
		when(rows.getTaskOptions()).thenReturn(options);
		SelectQueryStruct query = new SelectQueryStruct();
		query.addSelector(new QueryColumnSelector("People__Name"));
		InsightPanel panel = mock(InsightPanel.class);
		when(panel.getPanelId()).thenReturn("7");
		when(panel.getSheetId()).thenReturn("0");
		when(panel.getLastQs()).thenReturn(query);
		when(panel.getLastTaskOptions()).thenReturn(options);
		when(this.insight.getInsightPanels()).thenReturn(Map.of("7", panel));
		InsightSheet sheet = mock(InsightSheet.class);
		when(sheet.getSheetLabel()).thenReturn("Sales");
		when(this.insight.getInsightSheets()).thenReturn(Map.of("0", sheet));
		opened(mockStatic(InsightUtility.class)).when(() -> InsightUtility.constructTaskFromQs(any(), any()))
				.thenReturn(rows);
	}

	/** Runs an export, and gives the warnings it returns with the file. */
	private List<Object> warningsOf(AbstractReactor reactor) {
		reactor.In();
		reactor.getNounStore().makeNoun(FILE_NAME).addLiteral("charts");
		reactor.setInsight(this.insight);
		return reactor.execute().getAdditionalReturn().stream()
				.filter(message -> message.getOpType().contains(PixelOperationType.WARNING)).map(NounMetadata::getValue)
				.toList();
	}

	static Stream<AbstractReactor> exportsOfCharts() {
		return Stream.of(new ExportToExcelReactor(), new ExportToPPTReactor());
	}

	@ParameterizedTest
	@MethodSource("exportsOfCharts")
	void aChartThatNeedsAPictureIsNamedWhenTheInsightHasNoAddress(AbstractReactor reactor) throws IOException {
		theInsightHasAHeatmap();

		List<Object> warnings = warningsOf(reactor);

		assertEquals(List.of("The export does not show these panels: 7. " + Insight.NO_WEB_ADDRESS), warnings);
		assertTrue(Files.size(exported()) > 0);
		this.chrome.verify(
				() -> ChromeDriverUtility.captureImagePersistent(any(), any(), any(), any(), any(), anyInt()), never());
	}

	@ParameterizedTest
	@MethodSource("exportsOfCharts")
	void aChartThatNeedsAPictureIsTakenFromTheAddressOfTheInsight(AbstractReactor reactor) throws IOException {
		theInsightHasAHeatmap();
		String page = "http://localhost/#!/insight?insightId=1";
		when(this.insight.getBaseURL()).thenReturn("http://localhost/#!/");
		when(this.insight.getLiveURL()).thenReturn(page);
		this.chrome.when(
				() -> ChromeDriverUtility.captureImagePersistent(any(), any(), any(), anyString(), any(), anyInt()))
				.thenAnswer(capture -> {
					writeImage(Path.of(capture.getArgument(3, String.class)));
					return null;
				});

		assertEquals(List.of(), warningsOf(reactor));

		assertTrue(Files.size(exported()) > 0);
		this.chrome.verify(() -> ChromeDriverUtility.captureImagePersistent(any(), eq("http://localhost/#!/"),
				eq(page + "&sheet=0&panel=7"), any(), any(), anyInt()));
	}

	/** Converts HTML to a Word document and gives the text in it. */
	private String textOfDocument(ReactorKeysEnum input, String content) throws IOException {
		run(new ToDocxReactor(), Map.of(FILE_NAME, "report", input.getKey(), content));

		try (InputStream in = Files.newInputStream(exported());
				XWPFWordExtractor document = new XWPFWordExtractor(new XWPFDocument(in))) {
			return document.getText().strip();
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "<p>the report</p>", "<!DOCTYPE html><html><body><p>the report</p></body></html>",
			"<p>the<o:p> </o:p>report</p>", "<p>the report</p><svg xlink:href='#a'></svg>",
			"<!-- a -- b --><p>the report</p>", "<p @click='open'>the report</p>", "<p>the\u0001 rep&#2;ort</p>" })
	void aDocumentIsWrittenFromHtml(String html) throws IOException {
		assertEquals("the report", textOfDocument(ReactorKeysEnum.HTML, html));
	}

	@Test
	void textPastedFromWordKeepsItsParagraphs() throws IOException {
		String html = "<html xmlns:o='urn:schemas-microsoft-com:office:office'><body>"
				+ "<p>first<o:p></o:p></p><p>second<o:p>&nbsp;</o:p></p><p>third</p></body></html>";

		List<String> paragraphs = textOfDocument(ReactorKeysEnum.HTML, html).lines().map(String::strip).toList();

		assertEquals(List.of("first", "second\u00a0", "third"), paragraphs);
	}

	@Test
	void aDocumentIsWrittenFromMarkdown() throws IOException {
		assertEquals("R&D <b>\nthe report", textOfDocument(ReactorKeysEnum.MARKDOWN, "# R&D \\<b>\n\nthe **report**"));
	}

	@Test
	void aFileNamedInTheHtmlIsNotReadIntoTheDocument() throws IOException {
		Path secret = Files.writeString(this.tempDir.resolve("secret.txt"), "the secret");
		String html = "<!DOCTYPE html [<!ENTITY file SYSTEM \"" + secret.toUri() + "\">]><p>the report &file;</p>";

		String text = textOfDocument(ReactorKeysEnum.HTML, html);

		assertTrue(text.contains("the report"), text);
		assertFalse(text.contains("the secret"), text);
	}

	@Test
	void aRowCountClosesItsQuery() throws Exception {
		IRawSelectWrapper rows = mock(IRawSelectWrapper.class);
		when(rows.getNumRows()).thenReturn(12L);

		assertEquals(12L, countRows(rows));
		verify(rows).close();
	}

	@Test
	void aRowCountThatFailsClosesItsQuery() throws Exception {
		IRawSelectWrapper rows = mock(IRawSelectWrapper.class);
		when(rows.getNumRows()).thenThrow(new IllegalStateException("no count"));

		IllegalArgumentException failed = assertThrows(IllegalArgumentException.class, () -> countRows(rows));

		assertEquals("Error occurred retrieving the count of the query with message no count", failed.getMessage());
		verify(rows).close();
	}

	private Object countRows(IRawSelectWrapper rows) throws Exception {
		ITableDataFrame frame = mock(ITableDataFrame.class);
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.setQsType(QUERY_STRUCT_TYPE.FRAME);
		when(frame.getFrameType()).thenReturn(DataFrameTypeEnum.GRID);
		qs.setFrame(frame);
		when(frame.query(any(SelectQueryStruct.class))).thenReturn(rows);
		QueryRowCountReactor reactor = new QueryRowCountReactor();
		reactor.In();
		reactor.getNounStore().makeNoun(PixelDataType.QUERY_STRUCT.getKey())
				.add(new NounMetadata(qs, PixelDataType.QUERY_STRUCT));
		reactor.setInsight(this.insight);
		return reactor.execute().getValue();
	}

	@Test
	void aFileToUploadToDriveStaysInTheInsight() throws IOException {
		signedInTo(AuthProvider.GOOGLE);
		MockedStatic<HttpHelperUtility> http = opened(mockStatic(HttpHelperUtility.class));

		RuntimeException refused = assertThrows(RuntimeException.class,
				() -> upload(new GoogleUploaderReactor(), "../report"));

		assertTrue(refused.getMessage().contains("The file path does not name a file in the insight folder"),
				refused.getMessage());
		assertEquals(List.of("insight"), namesIn(this.tempDir));
		http.verifyNoInteractions();
	}

	@Test
	void theUploadedFileIsWrittenInTheInsight() throws IOException {
		signedInTo(AuthProvider.DROPBOX);
		MockedStatic<HttpHelperUtility> http = opened(mockStatic(HttpHelperUtility.class));

		upload(new DropBoxUploaderReactor(), "people.csv");

		String file = this.folder.resolve(namesIn(this.folder).get(0)).toString();
		http.verify(
				() -> HttpHelperUtility.makeBinaryFilePostCall(anyString(), eq("token"), eq("people.csv"), eq(file)));
		assertTrue(Files.readString(Path.of(file)).contains("\"Bob\",35"));
		verify(this.task).close();
	}

	private void signedInTo(AuthProvider provider) {
		AccessToken token = mock(AccessToken.class);
		when(token.getAccess_token()).thenReturn("token");
		when(this.user.getAccessToken(provider)).thenReturn(token);
		when(this.task.getHeaderInfo()).thenReturn(List.of(Map.of("type", "STRING"), Map.of("type", "INT")));
	}

	private void upload(AbstractReactor reactor, String fileName) {
		reactor.In();
		reactor.getCurRow().addLiteral(fileName);
		run(reactor, new HashMap<>());
	}

	static Stream<AbstractReactor> appExports() {
		return Stream.of(new ExportProjectAppReactor(), new AdminExportProjectAppReactor());
	}

	@ParameterizedTest
	@MethodSource("appExports")
	void anArchiveThatIsNotFinishedFailsTheExport(AbstractReactor reactor) throws Exception {
		SecurityAdminUtils admin = mock(SecurityAdminUtils.class);
		opened(mockStatic(SecurityAdminUtils.class)).when(() -> SecurityAdminUtils.getInstance(any()))
				.thenReturn(admin);
		this.projects.when(() -> SecurityProjectUtils.userIsOwner(any(), eq(PROJECT_ID))).thenReturn(true);
		this.projects.when(() -> SecurityProjectUtils.projectExists(PROJECT_ID)).thenReturn(true);
		IProject project = mock(IProject.class);
		when(project.getProjectName()).thenReturn("Sales");
		this.utility.when(() -> Utility.getProject(PROJECT_ID)).thenReturn(project);
		this.utility.when(() -> Utility.getDIHelperProperty(Constants.BASE_FOLDER)).thenReturn(this.tempDir.toString());
		opened(mockStatic(AssetUtility.class));
		opened(mockStatic(SecurityCatalogDependencyUtils.class));
		opened(mockStatic(AgentProjectArchiveUtils.class));
		opened(mockStatic(UserAuditTrailUtils.class));
		ZipOutputStream archive = mock(ZipOutputStream.class);
		doThrow(new IOException("disk is full")).when(archive).close();
		opened(mockStatic(ZipUtils.class)).when(() -> ZipUtils.zipFolder(any(), any(), any(), any()))
				.thenReturn(archive);

		RuntimeException failed = assertThrows(RuntimeException.class,
				() -> run(reactor, Map.of(ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID)));

		assertEquals("Error occurred generating zip file. Detailed message = disk is full", failed.getMessage());
		verify(this.insight, never()).addExportFile(any(), any());
	}
}
