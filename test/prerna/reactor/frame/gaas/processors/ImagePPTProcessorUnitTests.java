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

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.awt.Color;
import java.awt.Dimension;
import java.awt.Rectangle;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;

import javax.imageio.ImageIO;

import org.apache.poi.sl.usermodel.ShapeType;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xslf.usermodel.XSLFAutoShape;
import org.apache.poi.xslf.usermodel.XSLFSlide;
import org.apache.poi.xslf.usermodel.XSLFTextBox;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ImagePPTProcessorUnitTests {

	@TempDir
	Path folder;

	private final XMLSlideShow ppt = new XMLSlideShow();
	private ImagePPTProcessor processor;

	@AfterEach
	void closeSlideShow() throws IOException {
		ppt.close();
	}

	@Test
	void everyRowHasTheImageOfItsSlide() throws Exception {
		ppt.setPageSize(new Dimension(640, 480));
		addSlide(Color.RED);
		addSlide(Color.BLUE);

		List<String> rows = read();

		assertEquals(2, rows.size());
		assertEquals(2, processor.getImageMap().size());
		BufferedImage first = getImage(rows.get(0), "1: ");
		assertEquals(640, first.getWidth());
		assertEquals(480, first.getHeight());
		assertEquals(Color.RED.getRGB(), first.getRGB(100, 100));
		assertEquals(Color.BLUE.getRGB(), getImage(rows.get(1), "2: ").getRGB(100, 100));
	}

	@Test
	void aSlideThatCannotBeDrawnStillHasAnImage() throws Exception {
		XSLFSlide slide = ppt.createSlide();
		XSLFTextBox title = slide.createTextBox();
		title.setAnchor(new Rectangle(20, 20, 300, 40));
		title.setText("Sales");
		// a table without a position cannot be drawn
		slide.createTable(1, 1).getCell(0, 0).setText("12");
		addSlide(Color.BLUE);

		List<String> rows = read();

		assertEquals(2, rows.size());
		assertEquals(Color.WHITE.getRGB(), getImage(rows.get(0), "1: ").getRGB(100, 100));
		assertEquals(Color.BLUE.getRGB(), getImage(rows.get(1), "2: ").getRGB(100, 100));
	}

	/**
	 * Adds a slide that has one color.
	 */
	private void addSlide(Color color) {
		XSLFAutoShape shape = ppt.createSlide().createAutoShape();
		shape.setShapeType(ShapeType.RECT);
		shape.setAnchor(new Rectangle(ppt.getPageSize()));
		shape.setFillColor(color);
	}

	private List<String> read() throws Exception {
		Path file = folder.resolve("slides.pptx");
		try (OutputStream out = Files.newOutputStream(file)) {
			ppt.write(out);
		}
		return ProcessorRows.read(folder.resolve("slides.csv"),
				writer -> this.processor = new ImagePPTProcessor(file.toString(), writer));
	}

	/**
	 * Gets the image whose placeholder id comes after the number of a row.
	 */
	private BufferedImage getImage(String row, String number) throws IOException {
		assertEquals(number, row.substring(0, number.length()));
		String image = processor.getImageMap().get(row.substring(number.length()));
		return ImageIO.read(new ByteArrayInputStream(Base64.getDecoder().decode(image)));
	}

}
