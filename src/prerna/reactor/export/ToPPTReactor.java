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

import java.awt.Rectangle;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.sl.usermodel.PictureData.PictureType;
import org.apache.poi.util.Units;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xslf.usermodel.XSLFPictureData;
import org.apache.poi.xslf.usermodel.XSLFPictureShape;
import org.apache.poi.xslf.usermodel.XSLFSlide;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.om.InsightFile;
import prerna.om.ThreadStore;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public class ToPPTReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ToPPTReactor.class);

	private static final String CLASS_NAME = ToPPTReactor.class.getName();

	public ToPPTReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.BASE_URL.getKey(), ReactorKeysEnum.URL.getKey(),
				ReactorKeysEnum.FILE_NAME.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.IMAGE_WAIT_TIME.getKey() };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		organizeKeys();
		User user = this.insight.getUser();
		// throw error is user doesn't have rights to export data
		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}
		String insightFolder = this.insight.getInsightFolder();
		String baseUrl = this.keyValue.get(this.keysToGet[0]);
		Integer waitTime = null;
		String waitTimeStr = this.keyValue.get(this.keysToGet[4]);
		if (waitTimeStr != null && !(waitTimeStr = waitTimeStr.trim()).isEmpty()) {
			try {
				waitTime = Integer.parseInt(waitTimeStr);
			} catch (NumberFormatException e) {
				throw new IllegalArgumentException(
						"Invalid wait time option = '" + waitTimeStr + "'. Error is: " + e.getMessage());
			}
		}

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);

		// build the export file name from the requested file name
		String prefixName = Utility.normalizePath(this.keyValue.get(ReactorKeysEnum.FILE_NAME.getKey()));
		String exportName = AbstractExportTxtReactor.getExportFileName(user, prefixName, "pptx");
		// a file saved in a folder the caller asked for is kept when the insight closes
		String folder = this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());
		String fileLocation = getExportFile(folder, exportName).getPath();
		insightFile.setDeleteOnInsightClose(ValueUtils.isBlank(folder));
		insightFile.setFilePath(fileLocation);

		List<String> urls = getUrls();
		// every page is checked before the first picture is taken
		urls.forEach(AbstractReactor::requireScreenshotAddress);

		String sessionId = ThreadStore.getSessionId();
		// keep list of paths to clean up and delete once the pdf is created
		List<String> tempPaths = new ArrayList<>();
		try {
			// Process all urls
			int imageNum = 1;
			for (String url : urls) {
				// Run headless chrome with semossTagUrl
				// a name of its own, so no file of the user is replaced and then deleted
				String imagePath = insightFolder + DIR_SEPARATOR + UUID.randomUUID() + ".png";
				logger.info("Generating image {} of {} for PPT...", imageNum, urls.size());
				tempPaths.add(imagePath);
				this.insight.getChromeDriver().captureImage(baseUrl, url, imagePath, sessionId, waitTime);
				imageNum += 1;
			}
			logger.info("Done generating images for PPT");

			writeSlideshow(tempPaths, fileLocation);
		} finally {
			// the images are in the slideshow by now, or the export failed
			deleteTempFiles(tempPaths);
		}

		// store the insight file
		// in the insight so the FE can download it
		// only from the given insight
		this.insight.addExportFile(downloadKey, insightFile);
		return new NounMetadata(downloadKey, PixelDataType.CONST_STRING, PixelOperationType.FILE_DOWNLOAD);
	}

	private List<String> getUrls() {
		GenRowStruct colGrs = this.store.getGenRowStruct(keysToGet[1]);
		int size = colGrs.size();
		List<String> columns = new ArrayList<>();
		for (int i = 0; i < size; i++) {
			columns.add(colGrs.get(i).toString());
		}
		return columns;
	}

	private Rectangle createStandardPowerPointImageBounds() {
		// Point DPI = 72 = 1 inch
		// Maintain 1920 x 1080 aspect ratio - let's fit to the width of the
		// slide
		double dpiPerInch = Units.POINT_DPI;
		double slideWidth = 10;
		double slideHeight = 7.5;
		double widthOffsetInches = 0.1;
		double widthOffsetDPI = widthOffsetInches * dpiPerInch;
		double heightWidthAspectRatio = 1080.0 / 1920.0;

		double imageWidthDPI = ((slideWidth * dpiPerInch) - (2 * widthOffsetDPI));
		double imageHeightDPI = (imageWidthDPI * heightWidthAspectRatio);

		// Figure out height offset so that the image is in the middle of the
		// slide
		double slideHeightDPI = slideHeight * dpiPerInch;
		double heightOffsetDPI = ((slideHeightDPI - imageHeightDPI) / 2);

		// Cast coordinates to int so that they can be ingested by Rectangle
		int widthOffsetDPIInt = (int) widthOffsetDPI;
		int heightOffsetDPIInt = (int) heightOffsetDPI;
		int imageWidthDPIInt = (int) imageWidthDPI;
		int imageHeightDPIInt = (int) imageHeightDPI;

		return new java.awt.Rectangle(widthOffsetDPIInt, heightOffsetDPIInt, imageWidthDPIInt, imageHeightDPIInt);
	}

	/**
	 * Write a slideshow with one slide for each image.
	 *
	 * @param imagePaths the images, in the order of the slides
	 * @param path       the file to write
	 */
	private void writeSlideshow(List<String> imagePaths, String path) {
		try (XMLSlideShow slideshow = new XMLSlideShow()) {
			for (String imagePath : imagePaths) {
				byte[] pic = Files.readAllBytes(Path.of(Utility.normalizePath(imagePath)));
				XSLFPictureData picData = slideshow.addPicture(pic, PictureType.PNG);
				Rectangle picBounds = createStandardPowerPointImageBounds();

				XSLFSlide slide = slideshow.createSlide();
				XSLFPictureShape pictureShape = slide.createPicture(picData);
				pictureShape.setAnchor(picBounds);
			}

			try (OutputStream out = new FileOutputStream(path)) {
				slideshow.write(out);
			}
		} catch (IOException e) {
			classLogger.error("Failed to write the slideshow {}", path, e);
			throw new IllegalStateException("Could not write the PowerPoint file", e);
		}
	}

	/**
	 * Delete the images captured for the slides. A file that cannot be deleted is
	 * logged and left behind.
	 *
	 * @param paths the images
	 */
	private void deleteTempFiles(List<String> paths) {
		for (String path : paths) {
			try {
				Files.deleteIfExists(Path.of(Utility.normalizePath(path)));
			} catch (IOException e) {
				classLogger.warn("Failed to delete the temporary image {}", path, e);
			}
		}
	}
}
