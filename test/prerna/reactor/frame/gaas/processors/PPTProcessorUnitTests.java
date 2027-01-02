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

import java.awt.Rectangle;
import java.io.File;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.poi.hslf.usermodel.HSLFSlideShow;
import org.apache.poi.sl.usermodel.GroupShape;
import org.apache.poi.sl.usermodel.Shape;
import org.apache.poi.sl.usermodel.Slide;
import org.apache.poi.sl.usermodel.SlideShow;
import org.apache.poi.sl.usermodel.TableShape;
import org.apache.poi.sl.usermodel.TextParagraph;
import org.apache.poi.sl.usermodel.TextRun;
import org.apache.poi.sl.usermodel.TextShape;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PPTProcessorUnitTests {

	private static final List<String> SLIDES = List.of("1: Sales Up this year Name | Total North | 12 in a group",
			"2: Thanks");

	@TempDir
	Path folder;

	@Test
	void everySlideOfAPptxFileHasAllItsText() throws Exception {
		File file = writeSlides(new XMLSlideShow(), "sales.pptx");

		assertEquals(SLIDES, read(file));
	}

	@Test
	void everySlideOfAPptFileHasAllItsText() throws Exception {
		File file = writeSlides(new HSLFSlideShow(), "sales.ppt");

		assertEquals(SLIDES, read(file));
	}

	@Test
	void theContentOfAFileDecidesHowItIsRead() throws Exception {
		File file = writeSlides(new XMLSlideShow(), "sales.ppt");

		assertEquals(SLIDES, read(file));
	}

	private List<String> read(File file) throws Exception {
		return ProcessorRows.read(folder.resolve("text.csv"), writer -> new PPTProcessor(file.getPath(), writer));
	}

	private <S extends Shape<S, P>, P extends TextParagraph<S, P, ? extends TextRun>> File writeSlides(
			SlideShow<S, P> ppt, String name) throws Exception {
		try (ppt; OutputStream out = Files.newOutputStream(folder.resolve(name))) {
			Slide<S, P> slide = ppt.createSlide();
			addText(slide.createTextBox(), "Sales", 20);
			addText(slide.createTextBox(), "Up this year", 80);
			TableShape<S, P> table = slide.createTable(2, 2);
			table.setAnchor(new Rectangle(20, 140, 300, 80));
			String[][] cells = { { "Name", "Total" }, { "North", "12" } };
			for (int row = 0; row < 2; row++) {
				for (int column = 0; column < 2; column++) {
					table.getCell(row, column).setText(cells[row][column]);
				}
			}
			GroupShape<S, P> group = slide.createGroup();
			group.setAnchor(new Rectangle(20, 260, 300, 60));
			addText(group.createTextBox(), "in a group", 260);
			addText(ppt.createSlide().createTextBox(), "Thanks", 20);
			ppt.write(out);
		}
		return folder.resolve(name).toFile();
	}

	private static void addText(TextShape<?, ?> shape, String text, int top) {
		((org.apache.poi.sl.usermodel.SimpleShape<?, ?>) shape).setAnchor(new Rectangle(20, top, 300, 40));
		shape.setText(text);
	}

}
