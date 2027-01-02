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

import java.awt.Color;
import java.awt.Dimension;
import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.io.FileInputStream;
import java.io.IOException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xslf.usermodel.XSLFBackground;
import org.apache.poi.xslf.usermodel.XSLFShape;
import org.apache.poi.xslf.usermodel.XSLFSlide;
import org.apache.poi.xslf.usermodel.XSLFTextShape;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Draws each slide of a PowerPoint file (.pptx) as an image. The row of a slide
 * only has the placeholder id of its image.
 */
public class ImagePPTProcessor extends AbstractFileImageProcessor {

	private static final Logger classLogger = LogManager.getLogger(ImagePPTProcessor.class);

	/**
	 * Creates a processor for one PowerPoint file.
	 *
	 * @param filePath the absolute path of the PowerPoint file
	 * @param writer   the writer that receives the rows, which this class does not
	 *                 close
	 */
	public ImagePPTProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	/**
	 * Writes a row for each slide. An {@link IOException} is logged and not thrown,
	 * so the rows that were written until then are kept.
	 */
	@Override
	public void process() {
		try (FileInputStream is = new FileInputStream(this.filePath); XMLSlideShow ppt = new XMLSlideShow(is)) {
			processSlides(ppt);
		} catch (IOException e) {
			classLogger.error("Failed to read the slides of PowerPoint file {}", Utility.cleanLogString(this.filePath),
					e);
		}
	}

	/**
	 * Draws each slide, and writes a row with its number and the placeholder id of
	 * its image.
	 *
	 * @param ppt the open PowerPoint file
	 */
	private void processSlides(XMLSlideShow ppt) {
		String source = getSource(this.filePath);
		Dimension size = ppt.getPageSize();
		int slideNumber = 1;

		for (XSLFSlide slide : ppt.getSlides()) {
			BufferedImage image = new BufferedImage(size.width, size.height, BufferedImage.TYPE_INT_RGB);
			Graphics2D graphics = image.createGraphics();
			try {
				drawBackground(slide, graphics, size);
				slide.draw(graphics);
			} catch (Exception | NoClassDefFoundError e) {
				// a shape can have a format or font that cannot be drawn, and the other slides
				// do not depend on it
				classLogger.warn("Slide {} of PowerPoint file {} is drawn in a simple way, because it cannot be drawn",
						slideNumber, Utility.cleanLogString(this.filePath), e);
				drawSimpleSlide(slide, graphics, size);
			} finally {
				graphics.dispose();
			}

			String imageId = generateUniqueImageId();
			this.imageMap.put(imageId, convertToBase64(image));
			this.writer.writeRow(source, String.valueOf(slideNumber), imageId);
			slideNumber++;
		}
	}

	/**
	 * Fills the image with the background color of the slide, or with white when it
	 * has none.
	 *
	 * @param slide    the slide
	 * @param graphics draws on the image
	 * @param size     the size of the image
	 */
	private static void drawBackground(XSLFSlide slide, Graphics2D graphics, Dimension size) {
		XSLFBackground background = slide.getBackground();
		Color color = background == null ? null : background.getFillColor();
		graphics.setPaint(color == null ? Color.WHITE : color);
		graphics.fillRect(0, 0, size.width, size.height);
	}

	/**
	 * Draws the text of a slide, and a box for each shape without text.
	 *
	 * @param slide    the slide
	 * @param graphics draws on the image
	 * @param size     the size of the image
	 */
	private static void drawSimpleSlide(XSLFSlide slide, Graphics2D graphics, Dimension size) {
		drawBackground(slide, graphics, size);

		graphics.setPaint(Color.BLACK);
		int yOffset = 50;
		for (XSLFShape shape : slide.getShapes()) {
			if (shape instanceof XSLFTextShape textShape) {
				graphics.drawString(textShape.getText(), 50, yOffset);
				yOffset += 30;
			} else {
				graphics.drawRect(50, yOffset, 100, 50);
				yOffset += 70;
			}
		}
		graphics.drawString("Slide content may be incomplete due to rendering limitations", 50, size.height - 50);
	}

}
