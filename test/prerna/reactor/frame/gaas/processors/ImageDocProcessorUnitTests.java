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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;

import javax.imageio.ImageIO;

import org.apache.poi.common.usermodel.PictureType;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFRun;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ImageDocProcessorUnitTests {

	private static final byte[] PNG_START = { (byte) 0x89, 'P', 'N', 'G' };

	@TempDir
	Path folder;

	private ImageDocProcessor processor;

	@Test
	void aJpegPictureIsKeptAsAPng() throws Exception {
		ByteArrayOutputStream jpeg = new ByteArrayOutputStream();
		ImageIO.write(new BufferedImage(400, 300, BufferedImage.TYPE_INT_RGB), "jpg", jpeg);

		List<String> rows = read(run -> {
			run.setText("a chart");
			run.addPicture(new ByteArrayInputStream(jpeg.toByteArray()), PictureType.JPEG, "chart.jpg", 400, 300);
		});

		assertEquals(1, processor.getImageMap().size());
		String id = processor.getImageMap().keySet().iterator().next();
		assertEquals(List.of("1: a chart " + id), rows);
		byte[] image = Base64.getDecoder().decode(processor.getImageMap().get(id));
		assertArrayEquals(PNG_START, Arrays.copyOf(image, PNG_START.length));
	}

	@Test
	void textOnSeveralLinesIsReadInFull() throws Exception {
		assertEquals(List.of("1: one two"), read(run -> {
			run.setText("one");
			run.addBreak();
			run.setText("two", 1);
		}));
	}

	@Test
	void aRunWithoutTextAddsNothing() throws Exception {
		assertEquals(List.of(), read(XWPFRun::addBreak));
	}

	private interface RunContent {
		void addTo(XWPFRun run) throws Exception;
	}

	private List<String> read(RunContent content) throws Exception {
		Path file = folder.resolve("report.docx");
		try (XWPFDocument document = new XWPFDocument(); OutputStream out = Files.newOutputStream(file)) {
			content.addTo(document.createParagraph().createRun());
			document.write(out);
		}
		return ProcessorRows.read(folder.resolve("report.csv"),
				writer -> this.processor = new ImageDocProcessor(file.toString(), writer));
	}

}
