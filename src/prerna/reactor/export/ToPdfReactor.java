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

import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URLConnection;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.io.RandomAccessReadBufferedFile;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
import org.commonmark.Extension;
import org.commonmark.ext.gfm.tables.TablesExtension;
import org.commonmark.node.Node;
import org.commonmark.parser.Parser;
import org.commonmark.renderer.html.HtmlRenderer;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Attributes;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.xhtmlrenderer.css.sheet.StylesheetInfo;
import org.xhtmlrenderer.pdf.ITextOutputDevice;
import org.xhtmlrenderer.pdf.ITextRenderer;
import org.xhtmlrenderer.pdf.ITextUserAgent;
import org.xhtmlrenderer.simple.extend.XhtmlNamespaceHandler;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.om.InsightFile;
import prerna.om.ThreadStore;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.export.mustache.MustacheUtility;
import prerna.reactor.export.pdf.PDFUtility;
import prerna.reactor.export.pdf.PDFUtility.FormObject;
import prerna.reactor.export.pdf.PDFUtility.pageLocation;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

/**
 * Converts HTML or markdown to a PDF that the user can download. The HTML can
 * be a Mustache template, and each {@code <semoss>} tag in it becomes a picture
 * of the page that its {@code url} names. Page numbers and signature fields are
 * added to the finished PDF.
 * <p>
 * The PDF is made by the IText renderer, or by Chrome through Playwright when
 * the setting {@link Constants#PLAYWRIGHT_EXPORT} is true.
 */
public class ToPdfReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ToPdfReactor.class);
	private static final String CLASS_NAME = ToPdfReactor.class.getName();
	private static final Pattern LOCAL_FILE = Pattern.compile("^file:", Pattern.CASE_INSENSITIVE);

	/**
	 * What the PDF is missing, which the user reads with the answer. Several
	 * threads add to it.
	 */
	private final List<String> warnings = Collections.synchronizedList(new ArrayList<>());

	/**
	 * Loads what a page refers to for the IText renderer, and leaves out a local
	 * file that is not in the insight folder.
	 */
	private class InsightUserAgent extends ITextUserAgent {

		/** The style sheet every page starts from, which is part of the renderer. */
		private final String defaultStylesheet = new XhtmlNamespaceHandler().getDefaultStylesheet()
				.map(StylesheetInfo::getUri).orElse("");

		/**
		 * Creates the loader for one document.
		 *
		 * @param outputDevice the output of the renderer that asks for the addresses
		 */
		private InsightUserAgent(ITextOutputDevice outputDevice) {
			super(outputDevice, ITextRenderer.DEFAULT_DOTS_PER_PIXEL);
		}

		@Override
		protected URLConnection openConnection(String address) throws IOException {
			if (!this.defaultStylesheet.equals(address)) {
				requireLoadable(address);
			}
			return super.openConnection(address);
		}

		@Override
		protected URLConnection onHttpConnection(HttpURLConnection origin) throws IOException {
			// a web address can redirect to a local file
			URLConnection connection = super.onHttpConnection(origin);
			requireLoadable(connection.getURL().toString());
			return connection;
		}

		/**
		 * Refuses an address that {@link AbstractReactor#exportCanLoad} does not allow.
		 * The renderer then goes on without what the address names.
		 *
		 * @param address the address the page refers to
		 * @throws FileNotFoundException when the export cannot load the address
		 */
		private void requireLoadable(String address) throws FileNotFoundException {
			if (!exportCanLoad(address)) {
				throw new FileNotFoundException("The export cannot load this address");
			}
		}
	}

	@SuppressWarnings("deprecation")
	public ToPdfReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.HTML.getKey(), ReactorKeysEnum.MARKDOWN.getKey(),
				ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.OUTPUT_FILE_PATH.getKey(), ReactorKeysEnum.FILE_NAME.getKey(),
				ReactorKeysEnum.URL.getKey(), ReactorKeysEnum.MUSTACHE.getKey(),
				ReactorKeysEnum.MUSTACHE_VARMAP.getKey(), ReactorKeysEnum.PDF_SIGNATURE_BLOCK.getKey(),
				ReactorKeysEnum.PDF_SIGNATURE_LABEL.getKey(), ReactorKeysEnum.PDF_PAGE_NUMBERS.getKey(),
				ReactorKeysEnum.PDF_PAGE_NUMBERS_IGNORE_FIRST.getKey(), ReactorKeysEnum.PDF_START_PAGE_NUM.getKey(),
				ReactorKeysEnum.IMAGE_WAIT_TIME.getKey() };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		organizeKeys();
		User user = this.insight.getUser();

		// Validate user export permissions
		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}

		// Determine PDF generation approach
		boolean usePlaywright = false;

		String boolString = Utility.getDIHelperProperty(Constants.PLAYWRIGHT_EXPORT);
		if (boolString != null) {
			usePlaywright = Boolean.parseBoolean(boolString);
		}

		// Initialize common variables
		String insightFolder = this.insight.getInsightFolder();
		List<Path> tempPaths = new ArrayList<>();
		Integer waitTime = getWaitTime();
		String outputFileLocation = getOutputFilePath();

		// Get and process HTML content
		String htmlToParse;
		try {
			htmlToParse = getHtmlContent(logger);

			// Process Mustache templates if needed
			if (getBooleanValue(ReactorKeysEnum.MUSTACHE.getKey(), false)) {
				htmlToParse = processMustacheTemplate(htmlToParse);
			}
		} catch (IOException e) {
			classLogger.error("Failed to process input HTML content before PDF generation", e);
			throw new IllegalArgumentException(
					"Could not read the HTML file " + this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey()), e);
		}

		// Execute appropriate PDF generation approach
		NounMetadata retNoun;
		try {
			if (usePlaywright) {
				retNoun = executePlaywrightApproach(htmlToParse, insightFolder, outputFileLocation, tempPaths,
						waitTime);
			} else {
				retNoun = executeLegacyApproach(htmlToParse, insightFolder, outputFileLocation, tempPaths, waitTime,
						logger);
			}
		} finally {
			cleanupTempFiles(tempPaths);
		}
		for (String warning : this.warnings) {
			retNoun.addAdditionalReturn(NounMetadata.getWarningNounMessage(warning));
		}
		return retNoun;
	}

	// ==================== UTILITY METHODS ====================

	/**
	 * Reads an input as true or false.
	 *
	 * @param key          the key of the input
	 * @param defaultValue the value when the input is missing or blank
	 * @return the value of the input, where any text other than true is false
	 */
	private boolean getBooleanValue(String key, boolean defaultValue) {
		String value = this.keyValue.get(key);
		return (value != null && !value.trim().isEmpty()) ? Boolean.parseBoolean(value.trim()) : defaultValue;
	}

	/**
	 * Gets the texts that mark where the signature fields go.
	 *
	 * @return the texts, or null when there are none
	 */
	private List<String> getLabels() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.PDF_SIGNATURE_LABEL.getKey());
		if (grs != null && !grs.isEmpty()) {
			List<String> labels = grs.getAllStrValues();
			if (labels != null && !labels.isEmpty()) {
				return labels;
			}

		}
		return null;
	}

	// ==================== HTML CONTENT PROCESSING ====================

	/**
	 * Gets the HTML to convert: the markdown input as HTML, else the content of the
	 * file, else the HTML input.
	 *
	 * @param logger the log for the steps
	 * @return the HTML
	 * @throws IOException              when the file cannot be read
	 * @throws IllegalArgumentException when both HTML and markdown are given, when
	 *                                  there is no input at all, or when the file
	 *                                  does not exist
	 */
	private String getHtmlContent(Logger logger) throws IOException {
		String htmlContent = this.keyValue.get(ReactorKeysEnum.HTML.getKey());
		String markdownContent = this.keyValue.get(ReactorKeysEnum.MARKDOWN.getKey());
		String htmlFilePath = this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());

		boolean hasHtml = htmlContent != null && !htmlContent.trim().isEmpty();
		boolean hasMarkdown = markdownContent != null && !markdownContent.trim().isEmpty();

		if (hasHtml && hasMarkdown) {
			throw new IllegalArgumentException("Only one of 'html' or 'markdown' may be provided, not both");
		}

		if (hasMarkdown) {
			logger.info("Converting markdown to HTML");
			return convertMarkdownToHtml(markdownContent);
		}

		if (htmlFilePath != null && !htmlFilePath.trim().isEmpty()) {
			String htmlFileLocation = Utility.normalizePath(UploadInputUtility.getFilePath(this.store, this.insight));
			Path htmlFile = Paths.get(htmlFileLocation);

			if (!Files.exists(htmlFile) || !Files.isRegularFile(htmlFile)) {
				throw new IllegalArgumentException("HTML file not found: " + htmlFilePath);
			}

			htmlContent = Files.readString(htmlFile, StandardCharsets.UTF_8);
			logger.info("Loaded HTML from file: {}", Utility.cleanLogString(htmlFilePath));
		}
		if (htmlContent == null) {
			throw new IllegalArgumentException("Must pass html, markdown or the path of an HTML file");
		}
		return htmlContent;
	}

	/**
	 * Converts markdown, including its tables, to a full HTML document with borders
	 * around the cells of a table.
	 */
	private String convertMarkdownToHtml(String markdown) {
		List<Extension> extensions = Arrays.asList(TablesExtension.create());
		Parser parser = Parser.builder().extensions(extensions).build();
		HtmlRenderer renderer = HtmlRenderer.builder().extensions(extensions).build();
		Node document = parser.parse(markdown);
		String body = renderer.render(document);
		return "<!DOCTYPE html><html><head><meta charset=\"UTF-8\">"
				+ "<style>table { border-collapse: collapse; width: 100%; } "
				+ "th, td { border: 1px solid #ddd; padding: 8px; text-align: left; } "
				+ "th { background-color: #f2f2f2; font-weight: bold; }</style>" + "</head><body>" + body
				+ "</body></html>";
	}

	/**
	 * Fills in the Mustache template with the variables that were passed in.
	 *
	 * @param htmlContent the template
	 * @return the HTML
	 * @throws IllegalArgumentException when the template or the variables are not
	 *                                  valid
	 */
	private String processMustacheTemplate(String htmlContent) {
		Map<String, Object> variables = mustacheVariables();
		try {
			String compiled = MustacheUtility.compile(htmlContent, variables);
			classLogger.debug("Mustache template compiled successfully");
			return compiled;
		} catch (Exception e) {
			classLogger.error("Failed to compile mustache template for PDF export", e);
			throw new IllegalArgumentException("Invalid mustache template or variables", e);
		}
	}

	/**
	 * Gets how long to wait for a page to draw itself before its picture is taken.
	 *
	 * @return the time in milliseconds, which is 10 seconds when the input is
	 *         missing or not a whole number
	 */
	private Integer getWaitTime() {
		String waitTimeStr = this.keyValue.get(ReactorKeysEnum.IMAGE_WAIT_TIME.getKey());
		if (waitTimeStr != null && !waitTimeStr.trim().isEmpty()) {
			try {
				return Integer.parseInt(waitTimeStr.trim());
			} catch (NumberFormatException e) {
				classLogger.warn("Invalid wait time: {}, using default", Utility.cleanLogString(waitTimeStr));
			}
		}
		return 10000; // Default 10 seconds
	}

	/**
	 * Gets the variables of the Mustache template from their key, or from the first
	 * map that is passed without a key.
	 *
	 * @return the variables by name, or null when there are none
	 * @throws IllegalArgumentException when the value of the key is not a map
	 */
	private Map<String, Object> mustacheVariables() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.MUSTACHE_VARMAP.getKey());
		if (grs != null && !grs.isEmpty()) {
			Object obj = grs.get(0);
			if (!(obj instanceof Map)) {
				throw new IllegalArgumentException(ReactorKeysEnum.MUSTACHE_VARMAP.getKey() + " must be a map object");
			}
			@SuppressWarnings("unchecked")
			Map<String, Object> result = (Map<String, Object>) obj;
			return result;
		}

		List<Object> mapInput = this.curRow.getValuesOfType(PixelDataType.MAP);
		if (mapInput != null && !mapInput.isEmpty()) {
			@SuppressWarnings("unchecked")
			Map<String, Object> result = (Map<String, Object>) mapInput.get(0);
			return result;
		}

		return null;
	}

	/**
	 * Replaces each {@code <semoss>} tag with a picture of its page, taken with the
	 * Chrome driver in the session of the user, one after the other. The
	 * {@code url} of a tag is the full address of the page. This is the step for
	 * the IText renderer.
	 *
	 * @param htmlToParse   the HTML
	 * @param insightFolder the folder to save the pictures in
	 * @param tempPaths     the temporary files, which the pictures are added to
	 * @param waitTime      how long to wait for a page, in milliseconds
	 * @return the parsed HTML with an {@code <img>} in the place of each tag
	 * @throws IllegalArgumentException when there are tags but no URL input
	 */
	private org.jsoup.nodes.Document processSemossTagsLegacy(String htmlToParse, String insightFolder,
			List<Path> tempPaths, Integer waitTime) {
		// Find semoss tags
		org.jsoup.nodes.Document doc = Jsoup.parse(htmlToParse);
		Elements semossElements = doc.select("semoss");
		if (!semossElements.isEmpty()) {
			String feUrl = this.keyValue.get(ReactorKeysEnum.URL.getKey());
			if (feUrl == null || feUrl.isEmpty()) {
				throw new IllegalArgumentException("Must pass in the URL for the UI");
			}
			semossElements.forEach(element -> requireScreenshotAddress(element.attr("url")));
			String sessionId = ThreadStore.getSessionId();

			int imageNum = 1;
			for (Element element : semossElements) {
				String url = element.attr("url");

				// Run headless chrome with semossTagUrl
				String imagePath = Utility.fileInFolder(insightFolder, "image" + imageNum + ".png").getPath();
				while (new File(imagePath).exists()) {
					imageNum++;
					imagePath = Utility.fileInFolder(insightFolder, "image" + imageNum + ".png").getPath();
				}
				classLogger.info("Generating image for PDF...");
				tempPaths.add(Paths.get(imagePath));
				this.insight.getChromeDriver().captureImage(feUrl, url, imagePath, sessionId, waitTime);
				classLogger.info("Done generating image for PDF...");

				// Replace semoss tag with img tag
				element.tagName("img");
				// Replace url attribute with src attribute
				element.removeAttr("url");
				element.attr("src", "image" + imageNum + ".png");
				imageNum++;
			}
		}
		return doc;
	}

	/**
	 * Replaces each {@code <semoss>} tag with a picture of its page, taken with
	 * Playwright, several at a time. The {@code url} of a tag is what follows the
	 * URL input. A tag whose picture fails stays as it is, and the user gets a
	 * warning.
	 *
	 * @param htmlContent   the HTML
	 * @param insightFolder the folder to save the pictures in
	 * @param tempPaths     the temporary files, which the pictures are added to
	 * @param waitTime      how long to wait for a page, in milliseconds
	 * @return the HTML with an {@code <img>} in the place of each tag
	 * @throws IllegalArgumentException when there are tags but no URL input
	 */
	private String processSemossTags(String htmlContent, String insightFolder, List<Path> tempPaths, Integer waitTime) {
		Document doc = Jsoup.parse(htmlContent);
		Elements semossElements = doc.select("semoss");

		if (semossElements.isEmpty()) {
			return htmlContent;
		}

		String feUrl = this.keyValue.get(ReactorKeysEnum.URL.getKey());
		if (feUrl == null || feUrl.isEmpty()) {
			throw new IllegalArgumentException("URL required for processing <semoss> tags");
		}

		semossElements.forEach(element -> requireScreenshotAddress(feUrl + element.attr("url")));

		// Process semoss tags in parallel for better performance
		List<CompletableFuture<Void>> futures = new ArrayList<>();

		for (Element element : semossElements) {
			String url = element.attr("url");
			String imagePath = Utility.fileInFolder(insightFolder, "image_" + UUID.randomUUID() + ".png").getPath();
			tempPaths.add(Paths.get(imagePath));

			CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
				try {
					captureScreenshot(feUrl + url, imagePath, waitTime);

					// Replace semoss tag with img tag
					synchronized (element) {
						element.tagName("img");
						element.removeAttr("url");
						element.attr("src", "file:///" + imagePath);
						element.attr("style", "max-width: 100%; height: auto;");
					}
				} catch (Exception e) {
					classLogger.error("Failed to process semoss tag for URL '{}'", Utility.cleanLogString(url), e);
					this.warnings.add("The PDF has no picture of the page " + url);
				}
			});

			futures.add(future);
		}

		// Wait for all images to be generated
		CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

		return doc.html();
	}

	/**
	 * Adds a form field at each place where a label text is found, in a PDF that
	 * IText made. When no label texts were passed in, or no field has a place, the
	 * PDF stays as it is and the user gets a warning.
	 *
	 * @param document          the PDF, which is changed
	 * @param elementAttributes the attributes of the HTML elements with a
	 *                          {@code pdfobject} attribute, which describe the
	 *                          fields
	 * @throws IOException when the PDF cannot be read or changed
	 */
	private void addLegacySignatureFields(PDDocument document, List<Attributes> elementAttributes) throws IOException {
		List<String> searchLabels = getLabels();
		if (searchLabels == null || searchLabels.isEmpty()) {
			this.warnings.add("The PDF has no signature fields, because " + ReactorKeysEnum.PDF_SIGNATURE_LABEL.getKey()
					+ " was not passed in");
			return;
		}

		List<pageLocation> pageLocationList = new ArrayList<>();
		ArrayList<FormObject> formObjectList = new ArrayList<>();

		pageLocationList.addAll(PDFUtility.findWordLocation(document, searchLabels));
		formObjectList.addAll(PDFUtility.setFormObjectLocation(elementAttributes, pageLocationList));
		if (formObjectList.isEmpty()) {
			this.warnings.add("The PDF has no signature fields, because there was no place found for them");
		}
		PDFUtility.addPDFObjects(document, formObjectList);
	}

	/**
	 * Writes the page number at the bottom of each page of a PDF that Playwright
	 * made. Numbering starts at the number that was passed in, or at 1, on the
	 * first page that gets one. After a failure the remaining pages stay without a
	 * number, and the user gets a warning.
	 *
	 * @param document the PDF, which is changed
	 */
	private void addPageNumbering(PDDocument document) {
		boolean ignoreFirstPage = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.PDF_PAGE_NUMBERS_IGNORE_FIRST.getKey()) + "");

		int startingNumber = 1;
		String startPageInput = this.keyValue.get(ReactorKeysEnum.PDF_START_PAGE_NUM.getKey());
		if (startPageInput != null && !(startPageInput = startPageInput.trim()).isEmpty()) {
			try {
				startingNumber = Integer.parseInt(startPageInput);
			} catch (NumberFormatException e) {
				classLogger.warn("Invalid starting page number {}, so numbering starts at 1",
						Utility.cleanLogString(startPageInput));
			}
		}

		try {
			int pageCount = document.getNumberOfPages();
			int currentPageNum = startingNumber;

			for (int i = 0; i < pageCount; i++) {
				if (ignoreFirstPage && i == 0) {
					continue;
				}

				PDPage page = document.getPage(i);

				// Add page number at bottom center
				PDRectangle mediaBox = page.getMediaBox();
				float x = mediaBox.getWidth() / 2;
				float y = 20; // 20 points from bottom

				try (PDPageContentStream contentStream = new PDPageContentStream(document, page,
						PDPageContentStream.AppendMode.APPEND, true, true)) {
					contentStream.beginText();
					contentStream.setFont(new PDType1Font(Standard14Fonts.FontName.HELVETICA), 10);
					contentStream.newLineAtOffset(x - 10, y); // Adjust for text width
					contentStream.showText(String.valueOf(currentPageNum));
					contentStream.endText();
				}

				currentPageNum++;
			}
		} catch (IOException e) {
			classLogger.error("Failed to add page numbers to PDF", e);
			this.warnings.add("The page numbers could not be added to all pages of the PDF");
		}
	}

	/**
	 * Writes the page number at the bottom of each page of a PDF that IText made.
	 * Numbering starts at the number that was passed in, or at 1, on the first page
	 * that gets one.
	 *
	 * @param document the PDF, which is changed
	 * @throws IOException when a page cannot be changed
	 */
	private void addLegacyPageNumbers(PDDocument document) throws IOException {
		boolean ignoreFirstPage = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.PDF_PAGE_NUMBERS_IGNORE_FIRST.getKey()) + "");

		int startingNumber = 1;
		String startPageInput = this.keyValue.get(ReactorKeysEnum.PDF_START_PAGE_NUM.getKey());
		if (startPageInput != null && !(startPageInput = startPageInput.trim()).isEmpty()) {
			try {
				startingNumber = Integer.parseInt(startPageInput);
			} catch (NumberFormatException e) {
				classLogger.warn("Invalid starting page number {}, so numbering starts at 1",
						Utility.cleanLogString(startPageInput));
			}
		}

		PDFUtility.addPageNumbers(document, startingNumber, ignoreFirstPage);
	}

	/**
	 * Gives the full path to save the PDF at: in the folder that was passed in, or
	 * directly in the insight folder, with the time in the name.
	 */
	@SuppressWarnings("deprecation")
	private String getOutputFilePath() {
		String prefixName = Utility.normalizePath(this.keyValue.get(ReactorKeysEnum.FILE_NAME.getKey()));
		String exportName = AbstractExportTxtReactor.getExportFileName(this.insight.getUser(), prefixName, "pdf");

		return getExportFile(this.keyValue.get(ReactorKeysEnum.OUTPUT_FILE_PATH.getKey()), exportName).getPath();
	}

	/**
	 * Takes a picture of a whole page in a browser of its own.
	 *
	 * @param url        the address of the page
	 * @param outputPath the full path of the PNG file to write
	 * @param waitTime   how long to wait after the page has loaded, in
	 *                   milliseconds, or null for not at all
	 */
	private void captureScreenshot(String url, String outputPath, Integer waitTime) {
		try (Playwright pw = Playwright.create();
				Browser browser = pw.chromium().launch(new BrowserType.LaunchOptions().setHeadless(true));
				Page page = browser.newPage()) {
			page.navigate(url);
			page.waitForLoadState();

			if (waitTime != null && waitTime > 0) {
				page.waitForTimeout(waitTime);
			}

			Page.ScreenshotOptions options = new Page.ScreenshotOptions().setPath(Paths.get(outputPath))
					.setFullPage(true);

			page.screenshot(options);
			classLogger.info("Screenshot captured: {}", outputPath);
		}
	}

	// ==================== PDF GENERATION APPROACHES ====================

	/**
	 * Makes the PDF with Playwright.
	 *
	 * @param htmlToParse        the HTML
	 * @param insightFolder      the folder for the temporary files
	 * @param outputFileLocation the full path to save the PDF at
	 * @param tempPaths          the temporary files, which the files of this step
	 *                           are added to
	 * @param waitTime           how long to wait for the page of a {@code <semoss>}
	 *                           tag, in milliseconds
	 * @return the download key
	 * @throws IllegalStateException when the PDF cannot be made
	 */
	private NounMetadata executePlaywrightApproach(String htmlToParse, String insightFolder, String outputFileLocation,
			List<Path> tempPaths, Integer waitTime) {

		try {
			// Process custom semoss tags
			htmlToParse = processSemossTags(htmlToParse, insightFolder, tempPaths, waitTime);

			// Generate PDF using Playwright
			String pdfPath = generatePdfWithPlaywright(htmlToParse, insightFolder, tempPaths);

			// Post-process PDF (signatures, page numbers)
			String finalPdfPath = postProcessPdf(pdfPath, outputFileLocation);

			// Prepare download response
			return prepareDownloadResponse(finalPdfPath);
		} catch (IllegalArgumentException | SemossPixelException e) {
			// the input is not valid, which the message tells the user
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to generate PDF using Playwright workflow", e);
			throw new IllegalStateException("Failed to generate the PDF", e);
		}
	}

	/**
	 * Prints HTML to an A4 PDF with margins of one inch in Chrome.
	 *
	 * @param htmlContent   the HTML
	 * @param insightFolder the folder for the temporary HTML file and the PDF
	 * @param tempPaths     the temporary files, which the two files are added to
	 * @return the full path of the PDF, which has a random name
	 * @throws IOException when the temporary HTML file cannot be written
	 */
	private String generatePdfWithPlaywright(String htmlContent, String insightFolder, List<Path> tempPaths)
			throws IOException {
		String tempHtmlPath = insightFolder + DIR_SEPARATOR + UUID.randomUUID() + ".html";
		tempPaths.add(Paths.get(tempHtmlPath));
		Files.writeString(Paths.get(tempHtmlPath), htmlContent, StandardCharsets.UTF_8);

		String pdfPath = insightFolder + DIR_SEPARATOR + UUID.randomUUID() + ".pdf";
		tempPaths.add(Paths.get(pdfPath));

		try (Playwright pw = Playwright.create();
				Browser browser = pw.chromium().launch(new BrowserType.LaunchOptions().setHeadless(true));
				BrowserContext context = browser.newContext();
				Page page = context.newPage()) {

			// the page and everything in it, such as a frame or a script, can only
			// open local files of the insight folder
			context.route(LOCAL_FILE, route -> {
				if (exportCanLoad(route.request().url())) {
					route.resume();
				} else {
					route.abort();
				}
			});

			// Navigate to HTML file
			page.navigate("file:///" + tempHtmlPath);

			// Wait for page to be fully loaded
			page.waitForLoadState();

			// Generate PDF with options and standard margins
			Page.PdfOptions pdfOptions = new Page.PdfOptions().setPath(Paths.get(pdfPath)).setFormat("A4")
					.setPrintBackground(true).setPreferCSSPageSize(false);

			// Set standard 1 inch margins
			pdfOptions.setMargin(new com.microsoft.playwright.options.Margin().setTop("1in").setRight("1in")
					.setBottom("1in").setLeft("1in"));

			page.pdf(pdfOptions);
		}

		classLogger.info("PDF generated successfully: {}", pdfPath);
		return pdfPath;
	}

	/**
	 * Saves the PDF that Playwright made under its final name, with page numbers
	 * when they were asked for. The user gets a warning that the PDF has no
	 * signature fields when those were asked for.
	 *
	 * @param inputPdfPath  the full path of the PDF
	 * @param outputPdfPath the full path to save the result at
	 * @return the path of the result
	 * @throws Exception when the PDF cannot be read or saved
	 */
	private String postProcessPdf(String inputPdfPath, String outputPdfPath) throws Exception {
		boolean addSignatureBlock = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.PDF_SIGNATURE_BLOCK.getKey()) + "");
		boolean addPageNumbers = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.PDF_PAGE_NUMBERS.getKey()) + "");

		if (addSignatureBlock) {
			// TODO: add the signature fields where PDFUtility.findWordLocation finds the
			// label texts
			this.warnings.add("The signature fields were not added to the PDF");
		}

		if (!addPageNumbers) {
			// Even if no post-processing, copy to proper filename
			Files.copy(Paths.get(inputPdfPath), Paths.get(outputPdfPath));
			classLogger.info("PDF copied to proper filename: {}", Utility.cleanLogString(outputPdfPath));
			return outputPdfPath;
		}

		try (PDDocument document = Loader.loadPDF(new RandomAccessReadBufferedFile(inputPdfPath))) {
			addPageNumbering(document);
			document.save(outputPdfPath);
		}

		classLogger.info("PDF post-processing completed: {}", Utility.cleanLogString(outputPdfPath));
		return outputPdfPath;
	}

	/**
	 * Registers the PDF as an export of the insight and builds the answer with its
	 * download key.
	 *
	 * @param pdfPath the full path of the PDF
	 * @return the download key
	 */
	private NounMetadata prepareDownloadResponse(String pdfPath) {
		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setFilePath(pdfPath);
		insightFile.setDeleteOnInsightClose(false);

		this.insight.addExportFile(downloadKey, insightFile);

		classLogger.info("Generated PDF at path: {}", Utility.cleanLogString(pdfPath));

		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the PDF file"));

		return retNoun;
	}

	/**
	 * Makes the PDF with the IText renderer. When the signature fields or page
	 * numbers cannot be added, the PDF is kept without them and the user gets a
	 * warning.
	 *
	 * @param htmlToParse        the HTML
	 * @param insightFolder      the folder for the temporary files, where pictures
	 *                           given by their name are looked up too
	 * @param outputFileLocation the full path to save the PDF at
	 * @param tempPaths          the temporary files, which the files of this step
	 *                           are added to
	 * @param waitTime           how long to wait for the page of a {@code <semoss>}
	 *                           tag, in milliseconds
	 * @param logger             the progress log of the export
	 * @return the download key
	 * @throws IllegalArgumentException when the HTML cannot be converted
	 */
	@SuppressWarnings("deprecation")
	private NounMetadata executeLegacyApproach(String htmlToParse, String insightFolder, String outputFileLocation,
			List<Path> tempPaths, Integer waitTime, Logger logger) {

		// Process semoss tags using the Chrome driver
		org.jsoup.nodes.Document doc = processSemossTagsLegacy(htmlToParse, insightFolder, tempPaths, waitTime);
		Elements allElements = doc.getAllElements();

		// Create array list of dimensions for each signature element
		List<Attributes> elementAttributes = new ArrayList<Attributes>();

		// Add style for each element to list
		for (Element element : allElements) {
			if (element.hasAttr("pdfobject")) {
				Attributes elementAttrs = element.attributes();
				elementAttributes.add(elementAttrs);
			}
		}

		// Convert from html to xhtml, which is read without a document type
		if (doc.documentType() != null) {
			doc.documentType().remove();
		}
		doc.outputSettings().syntax(org.jsoup.nodes.Document.OutputSettings.Syntax.xml);

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);

		insightFile.setDeleteOnInsightClose(false);
		insightFile.setFilePath(outputFileLocation);

		// Flush xhtml to disk
		String random = Utility.getRandomString(5);
		String tempXhtmlPath = insightFolder + DIR_SEPARATOR + random + ".html";
		File tempXhtml = new File(tempXhtmlPath);
		tempPaths.add(Paths.get(tempXhtmlPath));
		try {
			FileUtils.writeStringToFile(tempXhtml, doc.html(), Charset.forName("UTF-8"));
		} catch (IOException e1) {
			classLogger.error("Failed to write the temporary XHTML file {} for PDF conversion", tempXhtmlPath, e1);
		}

		// Convert from xhtml to pdf using IText
		try (FileOutputStream fos = new FileOutputStream(outputFileLocation)) {
			DocumentBuilderFactory factory = Utility.getDocumentBuilderFactory();
			DocumentBuilder builder = factory.newDocumentBuilder();
			org.w3c.dom.Document document = builder.parse(tempXhtml);

			logger.info("Converting html to PDF...");
			ITextOutputDevice outputDevice = new ITextOutputDevice(ITextRenderer.DEFAULT_DOTS_PER_POINT);
			ITextRenderer renderer = new ITextRenderer(outputDevice, new InsightUserAgent(outputDevice));
			// a picture given by its name, such as the one of an insight, is in the insight
			// folder
			renderer.setDocument(document, Path.of(insightFolder).toUri().toString());
			renderer.layout();
			renderer.createPDF(fos);
			logger.info("Done converting html to PDF...");
		} catch (Exception ex) {
			classLogger.error("Failed to convert the html to the pdf {}", Utility.cleanLogString(outputFileLocation),
					ex);
			// the file is empty or not complete
			tempPaths.add(Paths.get(outputFileLocation));
			throw new IllegalArgumentException("Error converting the HTML to PDF", ex);
		}

		boolean addSignatureBlock = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.PDF_SIGNATURE_BLOCK.getKey()) + "");
		boolean addPageNumbers = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.PDF_PAGE_NUMBERS.getKey()) + "");
		if (addSignatureBlock || addPageNumbers) {
			// the pdf is read while the new one is saved, so the new one is a file of its
			// own until the document is closed
			Path finishedPdf = Paths.get(insightFolder + DIR_SEPARATOR + random + ".pdf");
			tempPaths.add(finishedPdf);
			try {
				try (PDDocument document = PDFUtility.createDocument(outputFileLocation)) {
					if (addSignatureBlock) {
						logger.info("Creating signature field...");
						addLegacySignatureFields(document, elementAttributes);
						logger.info("Done creating signature field...");
					}

					if (addPageNumbers) {
						logger.info("Adding page numbers...");
						addLegacyPageNumbers(document);
						logger.info("Done adding page numbers...");
					}
					document.save(finishedPdf.toFile());
				}
				Files.move(finishedPdf, Paths.get(outputFileLocation), StandardCopyOption.REPLACE_EXISTING);
				logger.info("PDF post-processing completed");
			} catch (IOException e) {
				classLogger.error("Failed to add the signature fields or page numbers to the pdf {}",
						Utility.cleanLogString(outputFileLocation), e);
				this.warnings.add("The signature fields or page numbers could not be added to the PDF");
			}
		}

		// Store the insight file
		this.insight.addExportFile(downloadKey, insightFile);

		classLogger.info("Generated PDF at path: {}", Utility.cleanLogString(outputFileLocation));
		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the pdf file"));
		return retNoun;
	}

	/**
	 * Deletes the temporary files of an export. A file that cannot be deleted is
	 * logged and left.
	 */
	private void cleanupTempFiles(List<Path> tempPaths) {
		for (Path path : tempPaths) {
			try {
				Files.deleteIfExists(path);
				classLogger.debug("Deleted temp file: {}", path);
			} catch (IOException e) {
				classLogger.warn("Failed to delete temp file: {}", path, e);
			}
		}
	}

	// ==================== REACTOR DESCRIPTION METHODS ====================

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Converts HTML content to PDF format. Returns a download key for the generated PDF file.")
				.key(ReactorKeysEnum.PDF_SIGNATURE_LABEL, key -> key.list(String.class).description(
						"The label texts to look for in the generated PDF; with pdfSignatureBlock true, form fields are placed where these labels appear."))
				.key(ReactorKeysEnum.HTML,
						"The HTML content to convert to PDF format - Only use if there is no html file")
				.key(ReactorKeysEnum.MARKDOWN,
						"The markdown content to convert to PDF format - Only use if there is no html input")
				.key(ReactorKeysEnum.FILE_PATH, "Path to an HTML file to convert to PDF")
				.key(ReactorKeysEnum.OUTPUT_FILE_PATH,
						"Folder in the insight folder to save the PDF in - should be empty by default, which saves it directly in the insight folder")
				.key(ReactorKeysEnum.FILE_NAME, "Custom filename for the generated PDF (without extension)")
				.key(ReactorKeysEnum.URL, "Frontend URL required for processing <semoss> tags")
				.key(ReactorKeysEnum.MUSTACHE,
						key -> key.type(Boolean.class)
								.description("Boolean flag to enable Mustache template processing"))
				.key(ReactorKeysEnum.MUSTACHE_VARMAP,
						key -> key.type(Map.class)
								.description("Map containing variables for Mustache template substitution"))
				.key(ReactorKeysEnum.PDF_SIGNATURE_BLOCK,
						key -> key.type(Boolean.class)
								.description("Boolean flag to add interactive signature fields to the PDF"))
				.key(ReactorKeysEnum.PDF_PAGE_NUMBERS,
						key -> key.type(Boolean.class).description("Boolean flag to add page numbers to the PDF"))
				.key(ReactorKeysEnum.PDF_PAGE_NUMBERS_IGNORE_FIRST,
						key -> key.type(Boolean.class)
								.description("Boolean flag to skip page numbering on the first page"))
				.key(ReactorKeysEnum.PDF_START_PAGE_NUM,
						key -> key.type(Integer.class).description("Starting page number for PDF page numbering"))
				.key(ReactorKeysEnum.IMAGE_WAIT_TIME, key -> key.type(Integer.class)
						.description("Wait time in milliseconds for image generation from <semoss> tags"));
	}
}
