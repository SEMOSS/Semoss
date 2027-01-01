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

import java.awt.image.BufferedImage;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.net.URLConnection;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import javax.imageio.ImageIO;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.xmlbeans.impl.common.XMLChar;
import org.commonmark.Extension;
import org.commonmark.ext.gfm.tables.TablesExtension;
import org.commonmark.node.Node;
import org.commonmark.parser.Parser;
import org.commonmark.renderer.html.HtmlRenderer;
import org.docx4j.Docx4J;
import org.docx4j.convert.in.xhtml.XHTMLImporterImpl;
import org.docx4j.convert.in.xhtml.renderer.DocxRenderer;
import org.docx4j.openpackaging.exceptions.CyclicStylesException;
import org.docx4j.openpackaging.packages.WordprocessingMLPackage;
import org.docx4j.openpackaging.parts.WordprocessingML.NumberingDefinitionsPart;
import org.docx4j.openpackaging.parts.WordprocessingML.StyleDefinitionsPart;
import org.jsoup.Jsoup;
import org.jsoup.helper.W3CDom;
import org.jsoup.nodes.Attribute;
import org.jsoup.nodes.Element;
import org.jsoup.nodes.TextNode;
import org.jsoup.select.Elements;

import com.google.gson.reflect.TypeToken;
import com.openhtmltopdf.outputdevice.helper.ExternalResourceControlPriority;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.om.InsightFile;
import prerna.om.ThreadStore;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.export.mustache.MustacheUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ChromeDriverUtility;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

/**
 * Converts HTML to Word documents using Docx4j's HTML import capabilities.
 */
public class ToDocxReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ToDocxReactor.class);

	private static final String CLASS_NAME = ToDocxReactor.class.getName();

	/** How long to wait for the server of an external image. */
	private static final int IMAGE_TIMEOUT_MILLIS = 30_000;

	public ToDocxReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.HTML.getKey(), ReactorKeysEnum.MARKDOWN.getKey(),
				ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.FILE_NAME.getKey(),
				ReactorKeysEnum.OUTPUT_FILE_PATH.getKey(), ReactorKeysEnum.URL.getKey(),
				ReactorKeysEnum.MUSTACHE.getKey(), ReactorKeysEnum.MUSTACHE_VARMAP.getKey(),
				ReactorKeysEnum.IMAGE_WAIT_TIME.getKey() };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	/**
	 * Executes the HTML to DOCX conversion process. Reads HTML content from input
	 * or file, processes Mustache templates if enabled, converts semoss tags to
	 * images via headless Chrome, downloads external images, and generates the
	 * final DOCX file using Docx4j.
	 * 
	 * @return NounMetadata containing the download key for the generated DOCX file
	 */
	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		organizeKeys();
		User user = this.insight.getUser();

		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}

		String insightFolder = this.insight.getInsightFolder();
		String htmlToParse = this.keyValue.get(ReactorKeysEnum.HTML.getKey());
		String markdownToParse = this.keyValue.get(ReactorKeysEnum.MARKDOWN.getKey());

		boolean hasHtml = htmlToParse != null && !htmlToParse.trim().isEmpty();
		boolean hasMarkdown = markdownToParse != null && !markdownToParse.trim().isEmpty();

		if (hasHtml && hasMarkdown) {
			throw new IllegalArgumentException("Only one of 'html' or 'markdown' may be provided, not both");
		}

		if (hasMarkdown) {
			logger.info("Converting markdown to HTML");
			htmlToParse = convertMarkdownToHtml(markdownToParse);
		} else if (!hasHtml) {
			String htmlFileLocation = Utility.normalizePath(UploadInputUtility.getFilePath(this.store, this.insight));
			File htmlFile = new File(htmlFileLocation);
			if (!htmlFile.exists() || !htmlFile.isFile()) {
				throw new IllegalArgumentException("No html passed in directly and could not find input file");
			}
			try {
				htmlToParse = FileUtils.readFileToString(htmlFile, "UTF-8");
			} catch (IOException e) {
				classLogger.error("Failed to read the html file {}", Utility.cleanLogString(htmlFileLocation), e);
				throw new IllegalArgumentException("Error reading html. See logs for details", e);
			}
		} else {
			htmlToParse = htmlToParse.replace("\\\"", "\"");
		}

		if (Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.MUSTACHE.getKey()) + "")) {
			Map<String, Object> variables = mustacheVariables();
			try {
				htmlToParse = MustacheUtility.compile(htmlToParse, variables);
			} catch (Exception e) {
				classLogger.error("Invalid mustache template or variables", e);
				throw new IllegalArgumentException("Invalid mustache template or variables. See logs for details", e);
			}
		}

		Integer waitTime = null;
		String waitTimeStr = this.keyValue.get(ReactorKeysEnum.IMAGE_WAIT_TIME.getKey());
		if (waitTimeStr != null && !(waitTimeStr = waitTimeStr.trim()).isEmpty()) {
			try {
				waitTime = Integer.parseInt(waitTimeStr);
			} catch (NumberFormatException e) {
				classLogger.error("Invalid wait time option '{}'", Utility.cleanLogString(waitTimeStr), e);
				throw new IllegalArgumentException(
						"Invalid wait time option = '" + waitTimeStr + "'. See logs for details.", e);
			}
		}

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);

		// Get file name and location
		String prefixName = Utility.normalizePath(this.keyValue.get(ReactorKeysEnum.FILE_NAME.getKey()));
		String exportName = AbstractExportTxtReactor.getExportFileName(user, prefixName, "docx");
		String outputFileLocation = getExportFile(this.keyValue.get(ReactorKeysEnum.OUTPUT_FILE_PATH.getKey()),
				exportName).getPath();
		insightFile.setDeleteOnInsightClose(false);
		insightFile.setFilePath(outputFileLocation);

		List<String> tempPaths = new ArrayList<>();
		try {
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
					String imagePath = Utility.fileInFolder(insightFolder, "image" + imageNum + ".png").getPath();
					while (new File(imagePath).exists()) {
						imageNum++;
						imagePath = Utility.fileInFolder(insightFolder, "image" + imageNum + ".png").getPath();
					}
					logger.info("Generating image for DOCX...");
					tempPaths.add(imagePath);
					ChromeDriverUtility.captureImage(feUrl, url, imagePath, sessionId, waitTime);
					logger.info("Done generating image for DOCX...");

					element.tagName("img");
					element.removeAttr("url");
					String fileUri = new File(imagePath).toURI().toString();
					element.attr("src", fileUri);
					imageNum++;
				}
			}

			Elements imgElements = doc.select("img[src]");
			for (Element img : imgElements) {
				String src = img.attr("src");
				if (src != null && (src.startsWith("http://") || src.startsWith("https://"))) {
					try {
						logger.info("Downloading external image: {}", Utility.cleanLogString(src));
						String localPath = downloadAndConvertImage(src, insightFolder);
						if (localPath != null) {
							String fileUri = new File(localPath).toURI().toString();
							img.attr("src", fileUri);
							tempPaths.add(localPath);
						} else {
							logger.warn("Failed to download image, removing from document: {}",
									Utility.cleanLogString(src));
							img.remove();
						}
					} catch (Exception e) {
						classLogger.error("Failed to add the external image {}, so it is left out of the document",
								Utility.cleanLogString(src), e);
						img.remove();
					}
				}
			}

			try {
				logger.info("Converting HTML to DOCX using Docx4j...");
				String finalHtml = doc.html();
				convertHtmlToDocxWithDocx4j(finalHtml, outputFileLocation, insightFolder);

				logger.info("Done converting HTML to DOCX...");

			} catch (Exception ex) {
				classLogger.error("Failed to convert the HTML to the document {}",
						Utility.cleanLogString(outputFileLocation), ex);
				throw new IllegalArgumentException("Error processing HTML to DOCX with Docx4j. See logs for details",
						ex);
			}
		} finally {
			// the images are in the document by now, or the export failed
			for (String path : tempPaths) {
				try {
					File f = new File(Utility.normalizePath(path));
					if (f.exists()) {
						FileUtils.forceDelete(f);
					}
				} catch (IOException e) {
					classLogger.warn("Failed to delete the temporary image {}", path, e);
				}
			}
		}

		this.insight.addExportFile(downloadKey, insightFile);

		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the docx file"));
		return retNoun;
	}

	/**
	 * Converts markdown content to an HTML string.
	 *
	 * @param markdown The markdown content to convert
	 * @return A full HTML document string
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
	 * Converts HTML to DOCX format using Docx4j library. Creates a Word package,
	 * configures styles and numbering, imports HTML content, and saves the result
	 * to the specified output path.
	 * 
	 * @param html          The HTML content to convert
	 * @param outputPath    The file path where the DOCX will be saved
	 * @param insightFolder The folder that relative image paths are read in and
	 *                      that local files have to be in
	 * @throws Exception if conversion or file operations fail
	 */
	private void convertHtmlToDocxWithDocx4j(String html, String outputPath, String insightFolder) throws Exception {
		WordprocessingMLPackage wordMLPackage = WordprocessingMLPackage.createPackage();

		StyleDefinitionsPart stylesPart = new StyleDefinitionsPart();
		wordMLPackage.getMainDocumentPart().addTargetPart(stylesPart);
		stylesPart.unmarshalDefaultStyles();

		NumberingDefinitionsPart ndp = new NumberingDefinitionsPart();
		wordMLPackage.getMainDocumentPart().addTargetPart(ndp);
		ndp.unmarshalDefaultNumbering();

		XHTMLImporterImpl xHTMLImporter = new XHTMLImporterImpl(wordMLPackage) {
			@Override
			protected DocxRenderer getRenderer() throws CyclicStylesException {
				DocxRenderer renderer = super.getRenderer();
				renderer.getDocx4jUserAgent().setAccessController(
						ExternalResourceControlPriority.RUN_AFTER_RESOLVING_URI,
						(address, type) -> exportCanLoad(address));
				return renderer;
			}
		};
		xHTMLImporter.setHyperlinkStyle("Hyperlink");

		// a picture given by its name is one in the insight folder
		String baseUrl = Path.of(insightFolder).toUri().toString();
		List<Object> convertedContent = xHTMLImporter.convert(toXhtmlDocument(html), baseUrl);
		wordMLPackage.getMainDocumentPart().getContent().addAll(convertedContent);

		File outputFile = new File(outputPath);
		Docx4J.save(wordMLPackage, outputFile);
	}

	/**
	 * Builds the document that Docx4j converts. It is built from the parsed HTML
	 * and never read as XML text, so an entity or a document type in the HTML
	 * cannot make the server open a file or an address, and HTML that is not valid
	 * XML, such as text pasted from Word, is accepted.
	 *
	 * @param html the HTML content
	 * @return the same content as an XHTML document
	 */
	private static org.w3c.dom.Document toXhtmlDocument(String html) {
		org.jsoup.nodes.Document doc = Jsoup.parse(html);
		doc.traverse((node, depth) -> {
			// Word cannot open a document with characters that XML does not allow
			if (node instanceof TextNode text) {
				text.text(removeInvalidXmlCharacters(text.getWholeText()));
			} else if (node instanceof Element element) {
				// Docx4j looks at the name after the prefix, so the o:p of Word would start a
				// new paragraph
				element.tagName(element.tagName().replace(':', '-'));
				for (Attribute attribute : element.attributes()) {
					attribute.setValue(removeInvalidXmlCharacters(attribute.getValue()));
				}
			}
		});
		return new W3CDom().fromJsoup(doc);
	}

	/**
	 * Removes the characters that XML does not allow, such as control characters.
	 *
	 * @param value the text
	 * @return the text without those characters
	 */
	private static String removeInvalidXmlCharacters(String value) {
		StringBuilder valid = new StringBuilder(value.length());
		value.codePoints().filter(XMLChar::isValid).forEach(valid::appendCodePoint);
		return valid.toString();
	}

	/**
	 * Downloads an external image from a URL and converts it to PNG format. All
	 * images are converted to PNG to ensure compatibility with Docx4j. Handles
	 * format conversion for unsupported formats like WebP.
	 * 
	 * @param imageUrl      The URL of the image to download
	 * @param insightFolder The folder where the temporary image file will be stored
	 * @return The local file path of the downloaded and converted image, or null if
	 *         download fails
	 */
	private String downloadAndConvertImage(String imageUrl, String insightFolder) {
		BufferedImage image;
		try {
			URL url = URI.create(imageUrl).toURL();
			URLConnection connection = url.openConnection();
			connection.setConnectTimeout(IMAGE_TIMEOUT_MILLIS);
			connection.setReadTimeout(IMAGE_TIMEOUT_MILLIS);
			try (InputStream in = connection.getInputStream()) {
				image = ImageIO.read(in);
			}

			if (image == null) {
				classLogger.warn("Could not read image from URL (possibly unsupported format): {}",
						Utility.cleanLogString(imageUrl));
				return null;
			}

			String tempFileName = "external_image_" + UUID.randomUUID().toString() + ".png";
			String tempFilePath = insightFolder + DIR_SEPARATOR + tempFileName;
			File tempFile = new File(tempFilePath);

			boolean written = ImageIO.write(image, "PNG", tempFile);

			if (!written) {
				classLogger.warn("Failed to write PNG file: {}", tempFilePath);
				return null;
			}

			classLogger.info("Downloaded image {} and converted it to {}", Utility.cleanLogString(imageUrl),
					tempFilePath);
			return tempFilePath;

		} catch (Exception e) {
			classLogger.warn("Failed to download and convert the image {}", Utility.cleanLogString(imageUrl), e);
			return null;
		}
	}

	/**
	 * Retrieves Mustache template variables from reactor input. Parses the
	 * JSON-encoded variable map provided via MUSTACHE_VARMAP key.
	 * 
	 * @return Map of variable names to values for Mustache template substitution,
	 *         or null if not provided
	 * @throws IllegalArgumentException if the variable map JSON is invalid
	 */
	private Map<String, Object> mustacheVariables() {
		Map<String, Object> variables = null;
		String varMapStr = this.keyValue.get(ReactorKeysEnum.MUSTACHE_VARMAP.getKey());
		if (varMapStr != null && !varMapStr.trim().isEmpty()) {
			try {
				variables = GSON.fromJson(varMapStr, new TypeToken<Map<String, Object>>() {
				}.getType());
			} catch (Exception e) {
				classLogger.error("Invalid mustache variable map", e);
				throw new IllegalArgumentException("Invalid mustache variable map. See logs for details", e);
			}
		}
		return variables;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Converts HTML to DOCX using Docx4j. Supports HTML elements, CSS, tables, lists, images. "
						+ "Processes <semoss> tags via headless Chrome. Supports Mustache templating.")
				.key(ReactorKeysEnum.HTML, "HTML content to convert to DOCX - only use if there is no markdown input")
				.key(ReactorKeysEnum.MARKDOWN,
						"Markdown content to convert to DOCX - only use if there is no html input")
				.key(ReactorKeysEnum.FILE_PATH, "Path to HTML file to convert")
				.key(ReactorKeysEnum.OUTPUT_FILE_PATH,
						"Folder in the insight folder to save the document in. Leave it out to save the document directly in the insight folder")
				.key(ReactorKeysEnum.URL, "Frontend URL for processing <semoss> tags")
				.key(ReactorKeysEnum.MUSTACHE, "Enable Mustache template processing")
				.key(ReactorKeysEnum.MUSTACHE_VARMAP, "Variables for Mustache template substitution")
				.key(ReactorKeysEnum.IMAGE_WAIT_TIME, "Wait time in milliseconds for <semoss> image generation");
	}
}
