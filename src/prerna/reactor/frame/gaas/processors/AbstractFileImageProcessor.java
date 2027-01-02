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
package prerna.reactor.frame.gaas.processors;

import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import javax.imageio.ImageIO;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads the text and the images of one file for a vector database. The images
 * are kept as PNG, in Base64 text.
 */
public abstract class AbstractFileImageProcessor extends AbstractFileProcessor implements IFileImageProcessor {

	private static final Logger classLogger = LogManager.getLogger(AbstractFileImageProcessor.class);

	/** Smaller images, such as logos and icons, are left out. In pixels. */
	protected static final int MIN_IMAGE_WIDTH = 300;
	protected static final int MIN_IMAGE_HEIGHT = 300;

	/** Each image as Base64 text, by its placeholder id. */
	protected Map<String, String> imageMap;

	/**
	 * Creates a processor for one file.
	 *
	 * @param filePath the absolute path of the file
	 * @param writer   the writer that receives the text, which the processor does
	 *                 not close
	 */
	public AbstractFileImageProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
		this.imageMap = new HashMap<>();
	}

	@Override
	public Map<String, String> getImageMap() {
		return imageMap;
	}

	/**
	 * Makes a new placeholder id, which marks the place of an image in the text.
	 *
	 * @return the placeholder id
	 */
	protected String generateUniqueImageId() {
		return "[[IMG:" + UUID.randomUUID().toString() + "]]";
	}

	/**
	 * Writes an image as a PNG in Base64 text.
	 *
	 * @param image the image
	 * @return the text, or an empty text when the image cannot be written
	 */
	protected String convertToBase64(BufferedImage image) {
		try {
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			ImageIO.write(image, "png", baos);
			byte[] imageBytes = baos.toByteArray();
			return Base64.getEncoder().encodeToString(imageBytes);
		} catch (IOException e) {
			classLogger.error("Failed to write an image as a PNG", e);
			return "";
		}
	}

	/**
	 * Gets the processor that reads the text and the images of a file. There is
	 * none for the Word and PowerPoint formats of Office 97 to 2003, whose text
	 * {@link AbstractFileProcessor#getFileProcessor(File, VectorDatabaseCSVWriter)}
	 * can read.
	 *
	 * @param file   the file
	 * @param writer the writer that receives the text
	 * @return the processor, or null when the images of this file cannot be read
	 */
	public static IFileImageProcessor getFileProcessor(File file, VectorDatabaseCSVWriter writer) {
		FILE_PROCESSOR_TYPE fileProcessorType = getFileProcessorType(file);
		if (fileProcessorType == null) {
			return null;
		}

		if ((fileProcessorType == FILE_PROCESSOR_TYPE.DOC || fileProcessorType == FILE_PROCESSOR_TYPE.PPT)
				&& isOldOfficeFile(file)) {
			classLogger.info("The images of file {} cannot be read, because it has an old Office format",
					Utility.cleanLogString(file.getName()));
			return null;
		}

		switch (fileProcessorType) {
		case DOC:
			return new ImageDocProcessor(file.getAbsolutePath(), writer);
		case PPT:
			return new ImagePPTProcessor(file.getAbsolutePath(), writer);
		case PDF:
			return new ImagePDFProcessor(file.getAbsolutePath(), writer);
		default:
			classLogger.warn("No image extraction support exists for file {}", Utility.cleanLogString(file.getName()));
			return null;
		}
	}

	/**
	 * Checks whether a file has the format of Office 97 to 2003. A file that cannot
	 * be read does not count as one, so reading its content gives the error.
	 *
	 * @param file the Word or PowerPoint file
	 * @return true if it has
	 */
	private static boolean isOldOfficeFile(File file) {
		try {
			return hasOldOfficeFormat(file);
		} catch (IOException e) {
			classLogger.error("Failed to read the format of file {}", Utility.cleanLogString(file.getName()), e);
			return false;
		}
	}

}
