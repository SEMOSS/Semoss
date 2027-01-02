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

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.cos.COSName;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDResources;
import org.apache.pdfbox.pdmodel.graphics.PDXObject;
import org.apache.pdfbox.pdmodel.graphics.image.PDImageXObject;
import org.apache.pdfbox.text.PDFTextStripper;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Writes the text of a PDF file to a CSV file, with one row for each page. Each
 * large enough image is kept apart, and a placeholder id in the text marks it.
 */
public class ImagePDFProcessor extends AbstractFileImageProcessor {

	private static final Logger classLogger = LogManager.getLogger(ImagePDFProcessor.class);

	/**
	 * Creates a processor for one PDF file.
	 *
	 * @param filePath the absolute path of the PDF file
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public ImagePDFProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	/**
	 * Writes a row with the page number, the text and the image placeholders of
	 * each page. An {@link IOException} is logged and not thrown, so the rows that
	 * were written until then are kept.
	 */
	@Override
	public void process() {
		try (PDDocument document = Loader.loadPDF(new File(this.filePath))) {
			PDFTextStripper stripper = new PDFTextStripper();
			String source = getSource(this.filePath);

			for (int pageNumber = 1; pageNumber <= document.getNumberOfPages(); pageNumber++) {
				stripper.setStartPage(pageNumber);
				stripper.setEndPage(pageNumber);
				String text = stripper.getText(document);

				// the text is read by page number, and the page by its index
				PDPage page = document.getPage(pageNumber - 1);
				List<String> imageIds = extractImages(page);
				classLogger.debug("Found {} images in {} on page {}", imageIds.size(), source, pageNumber);
				String combinedContent = combineTextAndImages(text, imageIds);

				writer.writeRow(source, String.valueOf(pageNumber), combinedContent);
			}
		} catch (IOException e) {
			classLogger.error("Failed to read the text and images of PDF {}", Utility.cleanLogString(this.filePath), e);
		}
	}

	/**
	 * Keeps the images of a page that are large enough, each under its placeholder
	 * id.
	 *
	 * @param page the page
	 * @return the placeholder ids, in the order of the images
	 */
	private List<String> extractImages(PDPage page) {
		List<String> imageIds = new ArrayList<>();
		PDResources resources = page.getResources();
		if (resources == null) {
			// a blank page can have no resources, and then it has no images
			return imageIds;
		}

		for (COSName name : resources.getXObjectNames()) {
			try {
				PDXObject xobject = resources.getXObject(name);
				if (xobject instanceof PDImageXObject) {
					PDImageXObject image = (PDImageXObject) xobject;
					if (isImageSizeAcceptable(image)) {
						String imageId = generateUniqueImageId();
						String base64Image = convertToBase64(image.getImage());
						this.imageMap.put(imageId, base64Image);
						imageIds.add(imageId);
					}
				}
			} catch (Exception e) {
				// the page keeps its text and its other images
				classLogger.error("Failed to read image {} of PDF {}", Utility.cleanLogString(name.getName()),
						Utility.cleanLogString(this.filePath), e);
			}
		}
		return imageIds;
	}

	/**
	 * Puts one placeholder id after each paragraph of a page, and the ones that are
	 * left at the end.
	 *
	 * @param text     the text of the page
	 * @param imageIds the placeholder ids of its images
	 * @return the text with the placeholder ids
	 */
	private String combineTextAndImages(String text, List<String> imageIds) {
		StringBuilder combined = new StringBuilder();
		String[] paragraphs = text.split("\n\n");
		int imageIndex = 0;

		for (String paragraph : paragraphs) {
			combined.append(paragraph).append("\n\n");
			if (imageIndex < imageIds.size()) {
				combined.append(imageIds.get(imageIndex)).append("\n\n");
				imageIndex++;
			}
		}
		while (imageIndex < imageIds.size()) {
			combined.append(imageIds.get(imageIndex)).append("\n\n");
			imageIndex++;
		}
		return combined.toString().trim();
	}

	/**
	 * Checks whether an image is large enough to be kept, which leaves out logos
	 * and icons.
	 *
	 * @param image the image
	 * @return true if it is
	 */
	private boolean isImageSizeAcceptable(PDImageXObject image) {
		return image.getWidth() >= MIN_IMAGE_WIDTH && image.getHeight() >= MIN_IMAGE_HEIGHT;
	}

}
