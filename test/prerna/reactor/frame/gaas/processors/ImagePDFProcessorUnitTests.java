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

import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;

import javax.imageio.ImageIO;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ImagePDFProcessorUnitTests {

	@TempDir
	Path folder;

	private final PdfFile pdf = new PdfFile();
	private ImagePDFProcessor processor;

	@AfterEach
	void closePdf() throws IOException {
		pdf.close();
	}

	@Test
	void everyRowHasTheNumberOfItsPage() throws Exception {
		pdf.addPage("first page").addPage("second page").addPage("third page");

		assertEquals(List.of("1: first page", "2: second page", "3: third page"), read());
	}

	@Test
	void aPageWithoutResourcesDoesNotStopTheFile() throws Exception {
		pdf.addBlankPage().addPage("second page");

		assertEquals(List.of("1: ", "2: second page"), read());
	}

	@Test
	void everyPictureIsInTheRowOfItsPage() throws Exception {
		pdf.addPage("a chart", new BufferedImage(400, 300, BufferedImage.TYPE_INT_RGB));
		pdf.addPage("only text");
		pdf.addPage("a map", new BufferedImage(500, 600, BufferedImage.TYPE_INT_RGB));

		List<String> rows = read();

		assertEquals(3, rows.size());
		assertEquals(2, processor.getImageMap().size());
		assertEquals(400, getPicture(rows.get(0), "1: a chart ").getWidth());
		assertEquals("2: only text", rows.get(1));
		assertEquals(500, getPicture(rows.get(2), "3: a map ").getWidth());
	}

	@Test
	void aSmallPictureIsLeftOut() throws Exception {
		pdf.addPage("a logo", new BufferedImage(50, 50, BufferedImage.TYPE_INT_RGB));

		assertEquals(List.of("1: a logo"), read());
		assertEquals(0, processor.getImageMap().size());
	}

	private List<String> read() throws Exception {
		String file = pdf.save(folder);
		return ProcessorRows.read(folder.resolve("report.csv"),
				writer -> this.processor = new ImagePDFProcessor(file, writer));
	}

	/**
	 * Gets the picture whose placeholder id comes after the text of a row.
	 */
	private BufferedImage getPicture(String row, String text) throws IOException {
		assertEquals(text, row.substring(0, text.length()));
		String picture = processor.getImageMap().get(row.substring(text.length()).trim());
		return ImageIO.read(new ByteArrayInputStream(Base64.getDecoder().decode(picture)));
	}

}
