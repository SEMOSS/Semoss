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
import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.List;

import javax.imageio.ImageIO;

import org.apache.commons.imaging.Imaging;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.xwpf.usermodel.ICell;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFPicture;
import org.apache.poi.xwpf.usermodel.XWPFPictureData;
import org.apache.poi.xwpf.usermodel.XWPFRun;
import org.apache.poi.xwpf.usermodel.XWPFSDTCell;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.apache.poi.xwpf.usermodel.XWPFTableCell;
import org.apache.poi.xwpf.usermodel.XWPFTableRow;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads the text and the pictures of a Word document (.docx) for a vector
 * database. The text goes to the CSV writer, with a placeholder id at the place
 * of each picture. Each picture is kept under the same id, and
 * {@link #getImageMap()} returns the pictures. Pictures below the smallest size
 * are left out.
 */
public class ImageDocProcessor extends AbstractFileImageProcessor {

	private static final Logger classLogger = LogManager.getLogger(ImageDocProcessor.class);

	/**
	 * Creates a processor for one document.
	 *
	 * @param filePath the absolute path of the Word document
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public ImageDocProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	/**
	 * Writes the text of all paragraphs first, and the text of all tables after it.
	 * An {@link IOException} is logged and not thrown, so the rows that were
	 * written until then are kept.
	 */
	@Override
	public void process() {
		try (FileInputStream is = new FileInputStream(this.filePath); XWPFDocument document = new XWPFDocument(is)) {
			WordPageNumbers pageNumbers = new WordPageNumbers(document);
			// The document keeps its paragraphs and its tables in separate lists
			processParagraphs(document, pageNumbers);
			processTables(document, pageNumbers);
		} catch (IOException e) {
			classLogger.error("Failed to read document {}", Utility.cleanLogString(this.filePath), e);
		}
	}

	/**
	 * Writes one row for each paragraph that has text or a picture.
	 *
	 * @param document    the open Word document
	 * @param pageNumbers the pages of the document
	 */
	private void processParagraphs(XWPFDocument document, WordPageNumbers pageNumbers) {
		String source = getSource(this.filePath);
		for (XWPFParagraph paragraph : document.getParagraphs()) {
			StringBuilder paragraphText = new StringBuilder();
			// A run is a part of a paragraph whose text has the same format
			for (XWPFRun run : paragraph.getRuns()) {
				paragraphText.append(run.text());
				appendPictureIds(run, paragraphText);
			}

			String text = paragraphText.toString().trim();
			if (!text.isEmpty()) {
				this.writer.writeRow(source, String.valueOf(pageNumbers.getPage(paragraph)), text);
			}
		}
	}

	/**
	 * Writes one row for each table row below the header row, as
	 * {@code header=value} pairs. The first row of each table has the headers.
	 *
	 * @param document    the open Word document
	 * @param pageNumbers the pages of the document
	 */
	private void processTables(XWPFDocument document, WordPageNumbers pageNumbers) {
		String source = getSource(this.filePath);
		for (XWPFTable table : document.getTables()) {
			String[] headers = null;
			for (XWPFTableRow row : table.getRows()) {
				List<ICell> cells = row.getTableICells();
				String[] values = new String[cells.size()];
				for (int i = 0; i < values.length; i++) {
					values[i] = getCellText(cells.get(i));
				}

				if (headers == null) {
					headers = values;
				} else {
					this.writer.writeRow(source, String.valueOf(pageNumbers.getPage(row)),
							getTableRowText(headers, values));
				}
			}
		}
	}

	/**
	 * Gets the text of a table cell, followed by the placeholder ids of its
	 * pictures.
	 *
	 * @param cell the table cell, which can be inside a content control, such as a
	 *             drop-down list
	 * @return the text of the cell with the placeholder ids
	 */
	private String getCellText(ICell cell) {
		if (cell instanceof XWPFTableCell tableCell) {
			StringBuilder cellText = new StringBuilder(tableCell.getText());
			for (XWPFParagraph paragraph : tableCell.getParagraphs()) {
				for (XWPFRun run : paragraph.getRuns()) {
					appendPictureIds(run, cellText);
				}
			}
			return cellText.toString();
		}
		if (cell instanceof XWPFSDTCell controlCell) {
			return controlCell.getContent().getText();
		}
		return "";
	}

	/**
	 * Keeps the pictures of a run that are large enough, and adds their placeholder
	 * ids to the text.
	 *
	 * @param run  the run
	 * @param text the text to add the placeholder ids to
	 */
	private void appendPictureIds(XWPFRun run, StringBuilder text) {
		for (XWPFPicture picture : run.getEmbeddedPictures()) {
			BufferedImage image = readPicture(picture);
			if (image != null && image.getWidth() >= MIN_IMAGE_WIDTH && image.getHeight() >= MIN_IMAGE_HEIGHT) {
				String imageId = generateUniqueImageId();
				this.imageMap.put(imageId, convertToBase64(image));
				text.append(" ").append(imageId).append(" ");
			}
		}
	}

	/**
	 * Reads a picture. An error is logged and not thrown, so the document keeps its
	 * text and its other pictures.
	 *
	 * @param picture the picture in the document
	 * @return the image, or null when it cannot be read
	 */
	private BufferedImage readPicture(XWPFPicture picture) {
		try {
			XWPFPictureData pictureData = picture.getPictureData();
			if (pictureData == null) {
				classLogger.warn("A picture of document {} is a link and not part of the document",
						Utility.cleanLogString(this.filePath));
				return null;
			}

			byte[] imageData = pictureData.getData();
			String format = pictureData.suggestFileExtension();
			BufferedImage image = null;
			if (isSupportedFormat(format)) {
				image = ImageIO.read(new ByteArrayInputStream(imageData));
			} else {
				// ImageIO has no reader for this format, so Commons Imaging reads it
				image = readUnsupportedFormat(imageData, format);
			}
			if (image == null) {
				classLogger.warn("A {} picture of document {} cannot be read", format,
						Utility.cleanLogString(this.filePath));
			}
			return image;
		} catch (Exception e) {
			classLogger.error("Failed to read a picture of document {}", Utility.cleanLogString(this.filePath), e);
			return null;
		}
	}

	/**
	 * Checks whether ImageIO, the image library of Java, has a reader for a format.
	 *
	 * @param format the file extension of the image, such as {@code png}
	 * @return true when ImageIO can read the format
	 */
	private boolean isSupportedFormat(String format) {
		String[] supportedFormats = ImageIO.getReaderFormatNames();
		for (String supported : supportedFormats) {
			if (supported.equalsIgnoreCase(format)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Reads an image in a format that ImageIO does not support, with the Commons
	 * Imaging library. An error is logged and not thrown.
	 *
	 * @param imageData the bytes of the image
	 * @param format    the file extension of the image, for the log message
	 * @return the image, or null when Commons Imaging cannot read it either, such
	 *         as an EMF or WMF drawing
	 */
	private BufferedImage readUnsupportedFormat(byte[] imageData, String format) {
		try {
			return Imaging.getBufferedImage(imageData);
		} catch (Exception e) {
			// Commons Imaging throws an IllegalArgumentException for a format it does not
			// know, and an ImagingException or IOException for damaged data
			classLogger.error("Failed to read an image in the format {}", format, e);
			return null;
		}
	}

}
