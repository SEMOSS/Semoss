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
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.sl.usermodel.PictureData.PictureType;
import org.apache.poi.xddf.usermodel.chart.XDDFChartData;
import org.apache.poi.xddf.usermodel.chart.XDDFDataSource;
import org.apache.poi.xddf.usermodel.chart.XDDFDataSourcesFactory;
import org.apache.poi.xddf.usermodel.chart.XDDFNumericalDataSource;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xslf.usermodel.XSLFChart;
import org.apache.poi.xslf.usermodel.XSLFGraphicFrame;
import org.apache.poi.xslf.usermodel.XSLFPictureData;
import org.apache.poi.xslf.usermodel.XSLFPictureShape;
import org.apache.poi.xslf.usermodel.XSLFShape;
import org.apache.poi.xslf.usermodel.XSLFSlide;
import org.apache.poi.xslf.usermodel.XSLFTextShape;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.om.InsightFile;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Opens a .pptx template and replaces named shapes with text, images, or chart
 * data supplied in a JSON payload.
 *
 * Pixel usage:
 *
 * <pre>
 * TemplatePPTX(template_file = "<path>", payload = "<json>", fileName = "<name>")
 * </pre>
 *
 * Payload format - keys are PowerPoint shape names (set via Selection Pane):
 *
 * <pre>
 * {
 *   "slide_title": { "type": "text", "value": "Q3 Results" },
 *   "company_logo": { "type": "image", "path": "images/logo.png" },
 *   "sales_chart": { "type": "chart",
 *     "categories": ["Jan","Feb","Mar"],
 *     "series": [{"name":"Revenue","values":[100,200,150]}] }
 * }
 * </pre>
 *
 * The template and every image are looked up in the insight folder first, then
 * in the project assets folder, and only files in those two folders are opened.
 * The deck is always written to the insight folder. A replacement that cannot
 * be applied fails the call.
 */
public class TemplatePPTXReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(TemplatePPTXReactor.class);

	static final String PAYLOAD_KEY = "payload";

	public TemplatePPTXReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.TEMPLATE_FILE.getKey(), PAYLOAD_KEY,
				ReactorKeysEnum.FILE_NAME.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();
		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}

		String rawTemplatePath = keyValue.get(ReactorKeysEnum.TEMPLATE_FILE.getKey());
		if (rawTemplatePath == null || rawTemplatePath.isBlank()) {
			throw new IllegalArgumentException("'template_file' is required.");
		}

		String payloadJson = keyValue.get(PAYLOAD_KEY);
		Map<String, JsonObject> replacements = parsePayload(payloadJson);

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);

		String prefixName = keyValue.get(ReactorKeysEnum.FILE_NAME.getKey());
		String exportName = AbstractExportTxtReactor.getExportFileName(user, prefixName, "pptx");
		// the deck is always saved in the insight folder
		String fileLocation = getExportFile(exportName).getPath();
		insightFile.setDeleteOnInsightClose(true);
		insightFile.setFilePath(fileLocation);

		File templateFile = resolveInputFile(rawTemplatePath, "Template file");

		try (FileInputStream fis = new FileInputStream(templateFile); XMLSlideShow ppt = new XMLSlideShow(fis)) {

			applyReplacements(ppt, replacements);

			try (FileOutputStream fos = new FileOutputStream(fileLocation)) {
				ppt.write(fos);
			}
		} catch (IOException e) {
			classLogger.error("Failed to fill the template {} and write it to {}",
					Utility.cleanLogString(templateFile.getPath()), Utility.cleanLogString(fileLocation), e);
			throw new IllegalStateException("Could not fill the PowerPoint template " + rawTemplatePath, e);
		}

		this.insight.addExportFile(downloadKey, insightFile);
		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the pptx file"));
		return retNoun;
	}

	/**
	 * Finds the template or an image in the insight folder, or else in the assets
	 * folder of the insight's project. A user who can only view the project gets
	 * the files of its public folder.
	 *
	 * @param rawValue the path of the file, relative to one of the two folders
	 * @param label    what the file is, which starts the error
	 * @return the file
	 * @throws IllegalArgumentException when neither folder holds the file
	 */
	File resolveInputFile(String rawValue, String label) {
		String normalized = Utility.normalizePath(rawValue);

		// Insight-relative file path
		File insightFolder = new File(this.insight.getInsightFolder());
		File insightRelative = new File(insightFolder, normalized);
		if (insightRelative.exists() && isWithin(insightFolder, insightRelative)) {
			return insightRelative;
		}

		// OR the project assets folder, so a file uploaded there can be used directly
		String projectId = this.insight.getProjectId();
		if (projectId != null && !projectId.isEmpty()) {
			User user = this.insight.getUser();
			boolean canEdit = SecurityProjectUtils.userCanEditProject(user, projectId);
			if (canEdit || SecurityProjectUtils.userCanViewProject(user, projectId)) {
				File assetsFolder = new File(Utility.normalizePath(AssetUtility.getProjectAssetsFolder(projectId)));
				// view-only users read only the public folder, as in the other asset reactors
				File readableFolder = canEdit ? assetsFolder : new File(assetsFolder, Constants.PUBLIC_ASSETS_FOLDER);
				File assetFile = new File(assetsFolder, normalized);
				if (assetFile.isFile() && isWithin(readableFolder, assetFile)) {
					return assetFile;
				}
			}
		}

		throw new IllegalArgumentException(label + " not found. Looked in the insight folder and in the project "
				+ "assets folder for: '" + rawValue + "'.");
	}

	/**
	 * Whether a file is in a folder once links are followed. A path that cannot be
	 * resolved is logged and counts as outside.
	 */
	private static boolean isWithin(File folder, File file) {
		try {
			return file.getCanonicalFile().toPath().startsWith(folder.getCanonicalFile().toPath());
		} catch (IOException e) {
			classLogger.error("Failed to check whether {} is in the folder {}", Utility.cleanLogString(file.getPath()),
					folder, e);
			return false;
		}
	}

	/**
	 * Reads the payload into the replacement of each shape.
	 *
	 * @param payloadJson a JSON object with the name of a shape as each key
	 * @return the replacements by the name of their shape, in the order given
	 * @throws IllegalArgumentException when the payload is empty
	 */
	Map<String, JsonObject> parsePayload(String payloadJson) {
		if (payloadJson == null || payloadJson.isBlank()) {
			throw new IllegalArgumentException("'payload' is required and must not be empty.");
		}
		JsonObject root = JsonParser.parseString(payloadJson).getAsJsonObject();
		Map<String, JsonObject> map = new LinkedHashMap<>();
		for (Map.Entry<String, JsonElement> entry : root.entrySet()) {
			map.put(entry.getKey(), entry.getValue().getAsJsonObject());
		}
		return map;
	}

	/**
	 * Applies each replacement to every shape with its name. All shapes are tried
	 * before the call fails, so the error lists every problem. A replacement that
	 * cannot be applied is an error, since a deck that still shows a placeholder
	 * would look finished.
	 *
	 * @param ppt          the slides, which are changed
	 * @param replacements the replacements by the name of their shape
	 * @throws IllegalArgumentException when a replacement fails or no shape has its
	 *                                  name
	 */
	void applyReplacements(XMLSlideShow ppt, Map<String, JsonObject> replacements) {
		Set<String> matched = new HashSet<>();
		List<String> problems = new ArrayList<>();
		for (XSLFSlide slide : ppt.getSlides()) {
			for (XSLFShape shape : slide.getShapes()) {
				String name = shape.getShapeName();
				if (name != null && replacements.containsKey(name)) {
					matched.add(name);
					JsonObject op = replacements.get(name);
					String type = op.has("type") ? op.get("type").getAsString() : "";
					try {
						dispatch(slide, ppt, shape, type, op);
					} catch (Exception e) {
						classLogger.warn("Could not replace shape '{}'", Utility.cleanLogString(name), e);
						problems.add("'" + name + "': " + e.getMessage());
					}
				}
			}
		}
		for (String key : replacements.keySet()) {
			if (!matched.contains(key)) {
				problems.add("'" + key + "': no shape with this name in the template");
			}
		}
		if (!problems.isEmpty()) {
			throw new IllegalArgumentException(
					"Could not replace " + problems.size() + " shape(s). " + String.join("; ", problems));
		}
	}

	/**
	 * Gets a text value of a replacement, and fails when it is missing or not a
	 * plain value.
	 */
	private static String requiredString(JsonObject op, String key) {
		if (!op.has(key) || !op.get(key).isJsonPrimitive()) {
			throw new IllegalArgumentException("'" + key + "' is required.");
		}
		return op.get(key).getAsString();
	}

	/**
	 * Applies one replacement to one shape, by the type of the replacement.
	 *
	 * @param slide the slide that holds the shape
	 * @param ppt   the slides
	 * @param shape the shape to change
	 * @param type  {@code text}, {@code image} or {@code chart}
	 * @param op    the replacement
	 * @throws IOException              when an image cannot be read
	 * @throws ClassCastException       when the shape cannot hold that type
	 * @throws IllegalArgumentException when the type is unknown or the replacement
	 *                                  is incomplete
	 */
	private void dispatch(XSLFSlide slide, XMLSlideShow ppt, XSLFShape shape, String type, JsonObject op)
			throws IOException {
		switch (type) {
		case "text":
			if (!(shape instanceof XSLFTextShape)) {
				throw new ClassCastException("Shape '" + shape.getShapeName() + "' is not a text shape.");
			}
			replaceText((XSLFTextShape) shape, requiredString(op, "value"));
			break;
		case "image":
			if (!(shape instanceof XSLFPictureShape)) {
				throw new ClassCastException("Shape '" + shape.getShapeName() + "' is not a picture shape.");
			}
			replaceImage(ppt, (XSLFPictureShape) shape, requiredString(op, "path"));
			break;
		case "chart":
			if (!(shape instanceof XSLFGraphicFrame)) {
				throw new ClassCastException("Shape '" + shape.getShapeName() + "' is not a graphic frame.");
			}
			replaceChart((XSLFGraphicFrame) shape, op);
			break;
		default:
			throw new IllegalArgumentException("Unknown type '" + type + "' for shape '" + shape.getShapeName() + "'.");
		}
	}

	/**
	 * Replaces the text of a shape. The new text takes the format of the first
	 * piece of text in the shape.
	 *
	 * @param shape    the shape
	 * @param newValue the new text
	 */
	void replaceText(XSLFTextShape shape, String newValue) {
		// Work entirely on the underlying XML bean to avoid stale list snapshots.
		org.openxmlformats.schemas.drawingml.x2006.main.CTTextBody txBody = shape.getTextBody().getXmlObject();

		// Ensure at least one paragraph exists
		if (txBody.sizeOfPArray() == 0) {
			shape.setText(newValue);
			return;
		}

		// Remove all paragraphs except index 0
		for (int i = txBody.sizeOfPArray() - 1; i >= 1; i--) {
			txBody.removeP(i);
		}

		org.openxmlformats.schemas.drawingml.x2006.main.CTTextParagraph ctPara = txBody.getPArray(0);

		// Remove all runs except index 0; if none exist, add one
		if (ctPara.sizeOfRArray() == 0) {
			ctPara.addNewR().setT(newValue);
			return;
		}
		for (int i = ctPara.sizeOfRArray() - 1; i >= 1; i--) {
			ctPara.removeR(i);
		}

		// Set value on the surviving run (index 0), preserving its rPr formatting
		ctPara.getRArray(0).setT(newValue);
	}

	/**
	 * Replaces the picture of a shape, which keeps its place and size.
	 *
	 * @param ppt       the slides, which the picture is added to
	 * @param shape     the shape
	 * @param imagePath the path of the image, as {@link #resolveInputFile} takes it
	 * @throws IOException when the image cannot be read
	 */
	void replaceImage(XMLSlideShow ppt, XSLFPictureShape shape, String imagePath) throws IOException {
		// the image comes from the insight folder or the project assets folder
		File imgFile = resolveInputFile(imagePath, "Image");

		byte[] imgBytes = FileUtils.readFileToByteArray(imgFile);
		PictureType ptype = detectPictureType(imgFile.getName());
		XSLFPictureData newData = ppt.addPicture(imgBytes, ptype);

		// Swap the blip reference in-place - anchor is unchanged to keep shape
		// position
		org.openxmlformats.schemas.presentationml.x2006.main.CTPicture ctPic = (org.openxmlformats.schemas.presentationml.x2006.main.CTPicture) shape
				.getXmlObject();
		org.openxmlformats.schemas.drawingml.x2006.main.CTBlip blip = ctPic.getBlipFill().getBlip();

		// Find the relationship ID for the new picture data on the slide that owns this
		// shape
		XSLFSlide ownerSlide = findOwnerSlide(ppt, shape);
		if (ownerSlide == null) {
			throw new IllegalStateException("Could not find owning slide for shape: " + shape.getShapeName());
		}
		String relId = ownerSlide.addRelation(null, org.apache.poi.xslf.usermodel.XSLFRelation.IMAGE_PNG, newData)
				.getRelationship().getId();
		blip.setEmbed(relId);
	}

	/**
	 * Finds the slide that holds a shape directly.
	 *
	 * @param ppt    the slides
	 * @param target the shape
	 * @return the slide, or null when no slide holds the shape
	 */
	private XSLFSlide findOwnerSlide(XMLSlideShow ppt, XSLFShape target) {
		for (XSLFSlide slide : ppt.getSlides()) {
			for (XSLFShape shape : slide.getShapes()) {
				if (shape == target) {
					return slide;
				}
			}
		}
		return null;
	}

	/**
	 * Gives the type of a picture from the extension of its file name. Any other
	 * extension counts as PNG.
	 */
	PictureType detectPictureType(String path) {
		String lower = path.toLowerCase();
		if (lower.endsWith(".png"))
			return PictureType.PNG;
		if (lower.endsWith(".jpg") || lower.endsWith(".jpeg"))
			return PictureType.JPEG;
		if (lower.endsWith(".gif"))
			return PictureType.GIF;
		if (lower.endsWith(".emf"))
			return PictureType.EMF;
		if (lower.endsWith(".wmf"))
			return PictureType.WMF;
		if (lower.endsWith(".svg"))
			return PictureType.SVG;
		return PictureType.PNG;
	}

	/**
	 * Puts new categories and values in the first chart of a shape. The series are
	 * matched by position, and a series that the chart does not have yet is added.
	 * A series with a name also gets a new title.
	 *
	 * @param frame the shape that holds the chart
	 * @param op    the replacement, with {@code categories} and {@code series}
	 * @throws IllegalStateException    when the shape holds no chart, or a chart
	 *                                  without data
	 * @throws IllegalArgumentException when the categories, the series or the
	 *                                  values of a series are missing
	 */
	void replaceChart(XSLFGraphicFrame frame, JsonObject op) {
		XSLFChart chart = frame.getChart();
		if (chart == null) {
			throw new IllegalStateException(
					"Shape '" + frame.getShapeName() + "' is a graphic frame but contains no chart.");
		}

		JsonArray catArr = op.getAsJsonArray("categories");
		JsonArray seriesArr = op.getAsJsonArray("series");
		if (catArr == null || seriesArr == null) {
			throw new IllegalArgumentException("'categories' and 'series' are required.");
		}
		String[] categories = new String[catArr.size()];
		for (int i = 0; i < catArr.size(); i++) {
			categories[i] = catArr.get(i).getAsString();
		}
		XDDFDataSource<String> catSource = XDDFDataSourcesFactory.fromArray(categories);

		List<XDDFChartData> chartDataList = chart.getChartSeries();
		if (chartDataList.isEmpty()) {
			throw new IllegalStateException("Chart '" + frame.getShapeName() + "' has no data series to update.");
		}
		XDDFChartData chartData = chartDataList.get(0);

		for (int s = 0; s < seriesArr.size(); s++) {
			JsonObject seriesObj = seriesArr.get(s).getAsJsonObject();
			JsonArray valArr = seriesObj.getAsJsonArray("values");
			if (valArr == null) {
				throw new IllegalArgumentException("'values' is required for every series.");
			}
			Double[] values = new Double[valArr.size()];
			for (int i = 0; i < valArr.size(); i++) {
				values[i] = valArr.get(i).getAsDouble();
			}
			XDDFNumericalDataSource<Double> valSource = XDDFDataSourcesFactory.fromArray(values);

			XDDFChartData.Series series;
			if (s < chartData.getSeriesCount()) {
				series = chartData.getSeries(s);
				series.replaceData(catSource, valSource);
			} else {
				series = chartData.addSeries(catSource, valSource);
			}
			// The legend shows the series title, so it has to follow the new data.
			if (seriesObj.has("name") && seriesObj.get("name").isJsonPrimitive()) {
				series.setTitle(seriesObj.get("name").getAsString(), null);
			}
		}

		if (chartData.getSeriesCount() > seriesArr.size()) {
			classLogger.warn("Chart '{}' has more series than payload - extra series left unchanged.",
					Utility.cleanLogString(frame.getShapeName()));
		}

		chart.plot(chartData);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Fills a PowerPoint template: replaces named shapes with text, images or chart data"
						+ " and returns the generated .pptx file as a download.")
				.key(ReactorKeysEnum.TEMPLATE_FILE, key -> key.required(true).description(
						"The .pptx template, as a path relative to the insight folder or the project assets folder"))
				.key(PAYLOAD_KEY, key -> key.type(String.class).required(true).description(
						"A JSON object keyed by shape name. Each value is {type: text, value}, {type: image, path}"
								+ " or {type: chart, categories, series: [{name, values}]}"))
				.key(ReactorKeysEnum.FILE_NAME,
						"The name of the generated file, without its extension. A timestamp and .pptx are added")
				.output(String.class, "The key to download the generated .pptx file with");
	}
}
