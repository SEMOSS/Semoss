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
import java.util.Base64;
import java.util.List;

import javax.imageio.ImageIO;

import org.apache.commons.imaging.Imaging;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.xwpf.usermodel.ICell;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFPicture;
import org.apache.poi.xwpf.usermodel.XWPFRun;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.apache.poi.xwpf.usermodel.XWPFTableCell;
import org.apache.poi.xwpf.usermodel.XWPFTableRow;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads the text and the pictures of a Word document (.docx) for a vector
 * database. The text goes to the CSV writer, with a placeholder id at the place
 * of each picture. Each picture is kept as Base64 text under the same id, and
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
		FileInputStream is = null;
		XWPFDocument document = null;

		try {
			is = new FileInputStream(this.filePath);
			document = new XWPFDocument(is);

			// The document keeps its paragraphs and its tables in separate lists
			processParagraphs(document);
			processTables(document);
		} catch (IOException e) {
			classLogger.error("Failed to read document {}", Utility.cleanLogString(this.filePath), e);
		} finally {
			if (document != null) {
				try {
					document.close();
				} catch (IOException e) {
					classLogger.error("Failed to close document {}", Utility.cleanLogString(this.filePath), e);
				}
			}
			if (is != null) {
				try {
					is.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the file of document {}", Utility.cleanLogString(this.filePath),
							e);
				}
			}
		}
	}

	/**
	 * Writes one row for each paragraph that has text or a picture. The page number
	 * starts at 1 and goes up after each paragraph with a page break.
	 *
	 * @param document the open Word document
	 */
	private void processParagraphs(XWPFDocument document) {
		int count = 1;
		int pageNo = 1;
		String source = getSource(filePath);

		for (XWPFParagraph paragraph : document.getParagraphs()) {
			StringBuilder paragraphText = new StringBuilder();

			// check if paragraph or its runs are null
			if (paragraph == null || paragraph.getRuns() == null) {
				continue; // Skip this paragraph as well
			}

			// A run is a part of a paragraph whose text has the same format
			for (XWPFRun run : paragraph.getRuns()) {
				paragraphText.append(run.getText(0));

				// Safely handle embedded images
				List<XWPFPicture> pictures = run.getEmbeddedPictures();
				if (pictures != null) {
					for (XWPFPicture picture : pictures) {
						// The placeholder id marks the place of the picture in the text
						if (picture != null && isImageSizeAcceptable(picture)) {
							String imageId = processImage(picture);
							if (imageId != null) {
								paragraphText.append(" ").append(imageId).append(" ");
							}
						}
					}
				}
			}

			String text = paragraphText.toString().trim();
			if (!text.isEmpty()) {
				writer.writeRow(source, String.valueOf(pageNo), text);
			}

			if (paragraph.isPageBreak()) {
				pageNo++;
			}
			count++;
		}
	}

	/**
	 * Writes one row for each table row below the header row, as
	 * {@code header=value} pairs. The first row of each table has the headers. The
	 * document does not say on which page a table is, so every row gets page number
	 * 1.
	 *
	 * @param document the open Word document
	 */
	private void processTables(XWPFDocument document) {
		int count = 1;
		int pageNo = 1;
		String source = getSource(filePath);

		String[] headers = null;
		String[] values = null;
		boolean headerProcessed = false;

		for (XWPFTable table : document.getTables()) {
			List<XWPFTableRow> rows = table.getRows();
			for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
				XWPFTableRow row = table.getRow(rowIndex);
				List<ICell> cells = row.getTableICells();
				String[] processor = new String[cells.size()];
				for (int cellIndex = 0; cellIndex < cells.size(); cellIndex++) {
					ICell thisCell = cells.get(cellIndex);
					// Only a normal cell is read. Any other kind of cell, such as a content
					// control, stays null
					if (thisCell instanceof XWPFTableCell) {
						processor[cellIndex] = processTableCell((XWPFTableCell) thisCell);
					}
				}
				if (!headerProcessed) {
					headers = processor;
					headerProcessed = true;
				} else {
					values = processor;
					StringBuilder rowOut = getRow(headers, values);
					writer.writeRow(source, String.valueOf(pageNo), rowOut.toString());
				}
			}
			// The next table has its own header row
			headerProcessed = false;
			count++;
		}
	}

	/**
	 * Gets the text of a table cell, followed by the placeholder ids of its
	 * pictures.
	 *
	 * @param cell the table cell
	 * @return the text of the cell with the placeholder ids
	 */
	private String processTableCell(XWPFTableCell cell) {
		StringBuilder cellContent = new StringBuilder(cell.getText());
		for (XWPFParagraph paragraph : cell.getParagraphs()) {
			for (XWPFRun run : paragraph.getRuns()) {
				List<XWPFPicture> pictures = run.getEmbeddedPictures();
				for (XWPFPicture picture : pictures) {
					if (isImageSizeAcceptable(picture)) {
						String imageId = processImage(picture);
						cellContent.append(" ").append(imageId).append(" ");
					}
				}
			}
		}
		return cellContent.toString();
	}

	/**
	 * Joins the headers and the values of a table row into {@code header=value}
	 * pairs, with a space after each pair. A row with more cells than the header
	 * row uses the last header for the extra cells.
	 *
	 * @param headers the text of the header row
	 * @param values  the text of the cells in the row
	 * @return the pairs
	 */
	private StringBuilder getRow(String[] headers, String[] values) {
		StringBuilder builder = new StringBuilder();
		for (int valIndex = 0; valIndex < values.length; valIndex++) {
			String header = null;
			if (valIndex < headers.length) {
				header = headers[valIndex];
			} else {
				header = headers[headers.length - 1];
			}
			builder.append(header).append("=").append(values[valIndex]).append(" ");
		}
		return builder;
	}

	/**
	 * Checks whether a picture can be read and is at least {@link #MIN_IMAGE_WIDTH}
	 * wide and {@link #MIN_IMAGE_HEIGHT} high, in pixels. This leaves out small
	 * pictures, such as icons. An error is logged and not thrown.
	 *
	 * @param picture the picture in the document
	 * @return true when the picture is large enough, false when it is too small or
	 *         cannot be read
	 */
	private boolean isImageSizeAcceptable(XWPFPicture picture) {
		try {
			byte[] imageData = picture.getPictureData().getData();

			// Check if image data is null or empty
			if (imageData == null || imageData.length == 0) {
				classLogger.error("Image data is null or empty.");
				return false;
			}

			String format = picture.getPictureData().suggestFileExtension();

			BufferedImage image;
			if (isSupportedFormat(format)) {
				image = ImageIO.read(new ByteArrayInputStream(imageData));
			} else {
				// ImageIO has no reader for this format, so Commons Imaging reads it
				image = readUnsupportedFormat(imageData, format);
			}

			if (image == null) {
				classLogger.error("Failed to read the image. Unsupported format or corrupted data.");
				return false;
			}

			// Validate image size
			return image.getWidth() >= MIN_IMAGE_WIDTH && image.getHeight() >= MIN_IMAGE_HEIGHT;

		} catch (IOException e) {
			classLogger.error("Error reading image dimensions", e);
			return false;

		} catch (Exception e) {
			classLogger.error("Unexpected error while processing image", e);
			return false;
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

	/**
	 * Stores a picture as Base64 text in the image map, under a new placeholder id.
	 *
	 * @param picture the picture in the document
	 * @return the placeholder id of the picture
	 */
	private String processImage(XWPFPicture picture) {
		String imageId = generateUniqueImageId();
		String base64Image = Base64.getEncoder().encodeToString(picture.getPictureData().getData());
		imageMap.put(imageId, base64Image);
		return imageId;
	}

}
