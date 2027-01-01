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
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import javax.imageio.ImageIO;

import org.apache.pdfbox.Loader;
import org.apache.pdfbox.cos.COSName;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.graphics.image.PDImageXObject;
import org.apache.pdfbox.text.PDFTextStripper;
import org.apache.poi.xwpf.extractor.XWPFWordExtractor;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFPictureData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.Playwright;
import com.sun.net.httpserver.HttpServer;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.ChromeDriverUtility;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Checks what a page can bring into an export: files of the insight folder and
 * pictures of an insight, but no other file of the server.
 */
class ExportLocalFileUnitTests {

	/** Each way a page becomes a document. */
	enum Export {
		WORD, PDF_FROM_ITEXT, PDF_FROM_CHROME
	}

	/** The widths of the pictures, which tell them apart in a document. */
	private static final int BY_NAME = 31;
	private static final int BY_ADDRESS = 37;
	private static final int OF_INSIGHT = 41;
	private static final int OUTSIDE = 77;

	private static boolean chromeIsInstalled;

	@TempDir
	Path tempDir;

	private Path folder;
	private Path outside;
	private Insight insight;
	private HttpServer web;
	private MockedStatic<Utility> utility;
	private MockedStatic<ChromeDriverUtility> chrome;
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	/**
	 * Starts Chrome once to find out whether the exports that need it can run. A
	 * server that builds the project may not have the browser, or the system
	 * libraries that Playwright needs.
	 */
	@BeforeAll
	static void lookForChrome() {
		Playwright.CreateOptions options = new Playwright.CreateOptions()
				.setEnv(Map.of("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD", "1"));
		try (Playwright playwright = Playwright.create(options); Browser browser = playwright.chromium().launch()) {
			chromeIsInstalled = browser.isConnected();
		} catch (RuntimeException e) {
			chromeIsInstalled = false;
		}
	}

	/**
	 * Creates an insight folder with two pictures and a link that leads out of it,
	 * and a folder next to it with the files that no export may show. Starts a
	 * small web server with a page, and an address that redirects to one of those
	 * files.
	 */
	@BeforeEach
	void anInsightNextToOtherFiles() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("insight"));
		this.outside = Files.createDirectories(this.tempDir.resolve("outside"));
		writePicture(this.folder.resolve("name.png"), BY_NAME);
		writePicture(this.folder.resolve("address.png"), BY_ADDRESS);
		writePicture(this.outside.resolve("other.png"), OUTSIDE);
		Files.createSymbolicLink(this.folder.resolve("link.png"), this.outside.resolve("other.png"));
		Files.writeString(this.outside.resolve("secret.txt"), "the secret");
		Files.writeString(this.outside.resolve("secret.js"), "document.body.append('the secret')");

		this.web = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.web.createContext("/redirect", exchange -> {
			exchange.getResponseHeaders().set("Location", address(this.outside.resolve("other.png")));
			exchange.sendResponseHeaders(302, -1);
			exchange.close();
		});
		this.web.createContext("/insight", exchange -> {
			byte[] page = "<html><body>the insight</body></html>".getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().set("Content-Type", "text/html");
			exchange.sendResponseHeaders(200, page.length);
			exchange.getResponseBody().write(page);
			exchange.close();
		});
		this.web.start();

		this.utility = opened(mockStatic(Utility.class, CALLS_REAL_METHODS));
		this.utility.when(() -> Utility.getDIHelperProperty(any())).thenReturn(null);
		this.chrome = opened(mockStatic(ChromeDriverUtility.class));
		this.chrome.when(() -> ChromeDriverUtility.captureImage(any(), any(), anyString(), any(), any()))
				.thenAnswer(capture -> {
					writePicture(Path.of(capture.getArgument(2, String.class)), OF_INSIGHT);
					return null;
				});
		opened(mockStatic(AbstractSecurityUtils.class));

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

	/** Closes the static mocks, the last one first, and stops the web server. */
	@AfterEach
	void closeMocksAndWeb() {
		this.mocks.reversed().forEach(MockedStatic::close);
		this.web.stop(0);
	}

	/** Creates a picture whose width tells which one it is in a document. */
	private static void writePicture(Path path, int width) throws IOException {
		ImageIO.write(new BufferedImage(width, 9, BufferedImage.TYPE_INT_RGB), "png", path.toFile());
	}

	/** Gives the file: address of a file on the server. */
	private static String address(Path file) {
		return file.toUri().toString();
	}

	/** Gives the address of a path on the web server of the test. */
	private String webAddress(String path) {
		return "http://localhost:" + this.web.getAddress().getPort() + path;
	}

	/** Exports a page, and gives the text and the pictures of the document. */
	private Document export(Export export, String body, String frontend) throws IOException {
		return export(export, "", body, frontend);
	}

	/**
	 * Exports a page that also has content in its head, and gives the text and the
	 * pictures of the document.
	 */
	private Document export(Export export, String head, String body, String frontend) throws IOException {
		String page = "<!DOCTYPE html><html><head>" + head + "</head><body>" + body + "</body></html>";
		run(export, ReactorKeysEnum.HTML, page, frontend);
		return exported(export);
	}

	/** Skips the test of an export that needs Chrome where it is not installed. */
	private static void assumeItsBrowserIsInstalled(Export export) {
		assumeTrue(export != Export.PDF_FROM_CHROME || chromeIsInstalled, "Chrome is not installed");
	}

	/**
	 * Runs the reactor of an export on HTML or Markdown. The frontend is the
	 * address of the user interface, which a page with semoss tags needs.
	 */
	private void run(Export export, ReactorKeysEnum input, String content, String frontend) {
		assumeItsBrowserIsInstalled(export);
		this.utility.when(() -> Utility.getDIHelperProperty(Constants.PLAYWRIGHT_EXPORT))
				.thenReturn(String.valueOf(export == Export.PDF_FROM_CHROME));
		AbstractReactor reactor = export == Export.WORD ? new ToDocxReactor() : new ToPdfReactor();
		reactor.In();
		NounStore store = reactor.getNounStore();
		store.makeNoun(input.getKey()).addLiteral(content);
		store.makeNoun(ReactorKeysEnum.URL.getKey()).addLiteral(frontend);
		store.makeNoun(ReactorKeysEnum.IMAGE_WAIT_TIME.getKey()).addLiteral("1");
		reactor.setInsight(this.insight);
		reactor.execute();
	}

	/** Reads the text and the widths of the pictures from the exported file. */
	private Document exported(Export export) throws IOException {
		ArgumentCaptor<InsightFile> file = ArgumentCaptor.forClass(InsightFile.class);
		verify(this.insight).addExportFile(any(), file.capture());
		Path path = Path.of(file.getValue().getFilePath());
		List<Integer> pictures = new ArrayList<>();
		if (export == Export.WORD) {
			try (InputStream in = Files.newInputStream(path);
					XWPFWordExtractor word = new XWPFWordExtractor(new XWPFDocument(in))) {
				for (XWPFPictureData picture : ((XWPFDocument) word.getDocument()).getAllPictures()) {
					pictures.add(ImageIO.read(new ByteArrayInputStream(picture.getData())).getWidth());
				}
				return new Document(word.getText(), pictures);
			}
		}
		try (PDDocument pdf = Loader.loadPDF(path.toFile())) {
			for (PDPage page : pdf.getPages()) {
				for (COSName name : page.getResources().getXObjectNames()) {
					if (page.getResources().getXObject(name) instanceof PDImageXObject picture) {
						pictures.add(picture.getWidth());
					}
				}
			}
			return new Document(new PDFTextStripper().getText(pdf), pictures);
		}
	}

	/** The text of an exported document, and the widths of its pictures. */
	private record Document(String text, List<Integer> pictures) {
	}

	/** Gives the names of the files in a folder, in alphabetical order. */
	private static List<String> namesIn(Path folder) throws IOException {
		try (Stream<Path> files = Files.list(folder)) {
			return files.map(file -> file.getFileName().toString()).sorted().toList();
		}
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void picturesOfTheInsightFolderAreShown(Export export) throws IOException {
		String body = "<p>the report</p><img src='name.png'/><img src='" + address(this.folder.resolve("address.png"))
				+ "'/>";

		Document document = export(export, body, "http://localhost");

		assertTrue(document.text().contains("the report"), document.text());
		assertEquals(List.of(BY_NAME, BY_ADDRESS), document.pictures().stream().sorted().toList());
	}

	@Test
	void aPictureWithAnUnusualNameIsShownByChrome() throws IOException {
		writePicture(this.folder.resolve("chart[1] 10%.png"), BY_NAME);

		Document document = export(Export.PDF_FROM_CHROME, "<img src='chart[1] 10%.png'/>", "http://localhost");

		assertEquals(List.of(BY_NAME), document.pictures());
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void otherPicturesOfTheServerAreLeftOut(Export export) throws IOException {
		String other = address(this.outside.resolve("other.png"));
		Path archive = this.outside.resolve("other.jar");
		try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(archive))) {
			zip.putNextEntry(new ZipEntry("other.png"));
			zip.write(Files.readAllBytes(this.outside.resolve("other.png")));
		}
		String body = "<p>the report</p><img src='" + other + "'/><img src='../outside/other.png'/>"
				+ "<img src='link.png'/><img src='jar:" + address(archive) + "!/other.png'/>"
				+ "<div style=\"background-image:url('" + other + "');width:90px;height:20px\">box</div>";

		Document document = export(export, body, "http://localhost");

		assertTrue(document.text().contains("the report"), document.text());
		// Chrome shows a small icon in the place of a picture it cannot load
		assertFalse(document.pictures().contains(OUTSIDE), document.pictures().toString());
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void aWebAddressCannotLeadToAFileOfTheServer(Export export) throws IOException {
		String body = "<p>the report</p><img src='" + webAddress("/redirect") + "'/>";

		Document document = export(export, body, "http://localhost");

		assertTrue(document.text().contains("the report"), document.text());
		// Chrome shows a small icon in the place of a picture it cannot load
		assertFalse(document.pictures().contains(OUTSIDE), document.pictures().toString());
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void aStyleSheetIsOnlyReadFromTheInsightFolder(Export export) throws IOException {
		Files.writeString(this.folder.resolve("inside.css"), ".inside { display: none }");
		Files.writeString(this.outside.resolve("outside.css"), ".outside { display: none }");
		String head = "<link rel='stylesheet' type='text/css' href='inside.css'/>"
				+ "<link rel='stylesheet' type='text/css' href='" + address(this.outside.resolve("outside.css"))
				+ "'/>";
		String body = "<p class='inside'>hidden</p><p class='outside'>shown</p>";

		Document document = export(export, head, body, "http://localhost");

		assertFalse(document.text().contains("hidden"), document.text());
		assertTrue(document.text().contains("shown"), document.text());
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"<iframe src='FILE'></iframe><object data='FILE'></object><embed src='FILE'/><script src='SCRIPT'></script>",
			"<iframe srcdoc=\"<iframe src='FILE'></iframe>\"></iframe>", "<script>location.href = 'FILE'</script>" })
	void otherTextOfTheServerIsLeftOut(String trick) throws IOException {
		String body = trick.replace("FILE", address(this.outside.resolve("secret.txt"))).replace("SCRIPT",
				address(this.outside.resolve("secret.js")));

		Document document = export(Export.PDF_FROM_CHROME, body, "http://localhost");

		assertFalse(document.text().contains("the secret"), document.text());
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void aPictureIsTakenOfAnInsight(Export export) throws IOException {
		String page = webAddress("/insight?insightId=1");
		boolean inChrome = export == Export.PDF_FROM_CHROME;
		// Chrome is given the address of the frontend followed by the one of the tag
		String frontend = inChrome ? webAddress("/insight") : "http://localhost";
		String tag = "<p>the report</p><semoss url='" + (inChrome ? "?insightId=1" : page) + "'></semoss>";

		Document document = export(export, tag, frontend);

		assertTrue(document.text().contains("the report"), document.text());
		assertEquals(1, document.pictures().size());
		if (!inChrome) {
			assertEquals(List.of(OF_INSIGHT), document.pictures());
			this.chrome.verify(() -> ChromeDriverUtility.captureImage(eq(frontend), eq(page), any(), any(), eq(1)));
		}
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void aPictureIsNotTakenOfAFileOfTheServer(Export export) throws IOException {
		// assertThrows would take the skip for the error it expects
		assumeItsBrowserIsInstalled(export);
		List<String> before = namesIn(this.folder);
		String tags = "<semoss url='" + webAddress("/insight") + "'></semoss><semoss url='"
				+ address(this.outside.resolve("secret.txt")) + "'></semoss>";

		RuntimeException refused = assertThrows(RuntimeException.class,
				() -> run(export, ReactorKeysEnum.HTML, tags, "view-source:"));

		assertTrue(refused.getMessage().contains("needs a web address that starts with http:// or https://"),
				refused.getMessage());
		assertEquals(before, namesIn(this.folder));
		this.chrome.verify(() -> ChromeDriverUtility.captureImage(any(), any(), any(), any(), any()), never());
		verify(this.insight, never()).addExportFile(any(), any());
	}

	/** Gives a new reactor for each export that is made of screenshots. */
	static Stream<AbstractReactor> screenshotExports() {
		return Stream.of(new ExportImageReactor(), new ToPPTReactor());
	}

	/**
	 * Runs an export that is a picture, or slides with one picture for each page.
	 */
	private void runScreenshots(AbstractReactor reactor, String... pages) {
		reactor.In();
		NounStore store = reactor.getNounStore();
		store.makeNoun(ReactorKeysEnum.BASE_URL.getKey()).addLiteral("http://localhost");
		for (String page : pages) {
			store.makeNoun(ReactorKeysEnum.URL.getKey()).addLiteral(page);
		}
		reactor.setInsight(this.insight);
		reactor.execute();
	}

	@ParameterizedTest
	@MethodSource("screenshotExports")
	void aScreenshotIsTakenOfAnInsight(AbstractReactor reactor) throws IOException {
		String page = "http://localhost/SemossWeb/#!/insight?insightId=1";

		runScreenshots(reactor, page);

		this.chrome
				.verify(() -> ChromeDriverUtility.captureImage(eq("http://localhost"), eq(page), any(), any(), any()));
		ArgumentCaptor<InsightFile> file = ArgumentCaptor.forClass(InsightFile.class);
		verify(this.insight).addExportFile(any(), file.capture());
		assertTrue(Files.size(Path.of(file.getValue().getFilePath())) > 0);
	}

	@Test
	void aScreenshotIsNotTakenOfAFileOfTheServer() throws IOException {
		List<String> before = namesIn(this.folder);
		String file = address(this.outside.resolve("secret.txt"));

		for (String page : List.of(file, "view-source:" + file, address(this.folder.resolve("name.png")))) {
			// new reactors for each page, since a reactor keeps the pages it was given
			screenshotExports().forEach(reactor -> {
				RuntimeException refused = assertThrows(RuntimeException.class, () -> runScreenshots(reactor, page),
						page);
				assertTrue(refused.getMessage().contains("needs a web address that starts with http:// or https://"),
						refused.getMessage());
			});
		}

		assertEquals(before, namesIn(this.folder));
		this.chrome.verify(() -> ChromeDriverUtility.captureImage(any(), any(), any(), any(), any()), never());
		verify(this.insight, never()).addExportFile(any(), any());
	}

	@Test
	void noSlideIsMadeWhenOnePageIsAFileOfTheServer() throws IOException {
		List<String> before = namesIn(this.folder);
		String file = address(this.outside.resolve("secret.txt"));

		assertThrows(RuntimeException.class,
				() -> runScreenshots(new ToPPTReactor(), "http://localhost/#!/insight?insightId=1", file));

		assertEquals(before, namesIn(this.folder));
		this.chrome.verify(() -> ChromeDriverUtility.captureImage(any(), any(), any(), any(), any()), never());
	}

	@ParameterizedTest
	@EnumSource(Export.class)
	void aDocumentIsWrittenFromMarkdown(Export export) throws IOException {
		run(export, ReactorKeysEnum.MARKDOWN, "the **report**\n\n![chart](name.png)", "http://localhost");

		Document document = exported(export);
		assertTrue(document.text().contains("the report"), document.text());
		assertEquals(List.of(BY_NAME), document.pictures());
	}
}
