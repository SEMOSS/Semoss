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
import java.io.FileInputStream;
import java.io.IOException;
import java.util.List;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.hslf.usermodel.HSLFSlideShow;
import org.apache.poi.sl.usermodel.GroupShape;
import org.apache.poi.sl.usermodel.Notes;
import org.apache.poi.sl.usermodel.Shape;
import org.apache.poi.sl.usermodel.Slide;
import org.apache.poi.sl.usermodel.SlideShow;
import org.apache.poi.sl.usermodel.TableCell;
import org.apache.poi.sl.usermodel.TableShape;
import org.apache.poi.sl.usermodel.TextParagraph;
import org.apache.poi.sl.usermodel.TextRun;
import org.apache.poi.sl.usermodel.TextShape;
import org.apache.poi.xslf.usermodel.XMLSlideShow;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads the text of a PowerPoint file (.pptx or .ppt), with one row for each
 * slide. The row has the text of the slide, and then the text of its notes.
 */
public class PPTProcessor extends AbstractFileProcessor {

	private static final Logger classLogger = LogManager.getLogger(PPTProcessor.class);

	/**
	 * Creates a processor for one PowerPoint file.
	 *
	 * @param filePath the absolute path of the PowerPoint file
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public PPTProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	@Override
	public void process() throws IOException {
		File file = new File(this.filePath);
		try (FileInputStream is = new FileInputStream(file);
				SlideShow<?, ?> ppt = hasOldOfficeFormat(file) ? new HSLFSlideShow(is) : new XMLSlideShow(is)) {
			processSlides(ppt);
		} catch (IOException e) {
			classLogger.error("Failed to read the text of PowerPoint file {}", Utility.cleanLogString(this.filePath),
					e);
			throw e;
		}
	}

	/**
	 * Writes a row for each slide.
	 *
	 * @param <S> the type of the shapes
	 * @param <P> the type of the paragraphs
	 * @param ppt the open PowerPoint file
	 */
	private <S extends Shape<S, P>, P extends TextParagraph<S, P, ? extends TextRun>> void processSlides(
			SlideShow<S, P> ppt) {
		String source = getSource(this.filePath);
		int slideNumber = 1;
		for (Slide<S, P> slide : ppt.getSlides()) {
			StringBuilder slideText = new StringBuilder();
			appendText(slide.getShapes(), slideText);
			Notes<S, P> notes = slide.getNotes();
			if (notes != null) {
				appendText(notes.getShapes(), slideText);
			}
			this.writer.writeRow(source, String.valueOf(slideNumber), slideText.toString());
			slideNumber++;
		}
	}

	/**
	 * Adds the text of shapes, with each shape and each table row on a line of its
	 * own.
	 *
	 * @param shapes the shapes, which can be tables and groups of shapes
	 * @param text   the text to add to
	 */
	private static void appendText(List<? extends Shape<?, ?>> shapes, StringBuilder text) {
		for (Shape<?, ?> shape : shapes) {
			// a table of a .ppt file is a group of cells too, so this comes first
			if (shape instanceof TableShape<?, ?> table) {
				appendTable(table, text);
			} else if (shape instanceof GroupShape<?, ?> group) {
				appendText(group.getShapes(), text);
			} else if (shape instanceof TextShape<?, ?> textShape) {
				appendLine(textShape.getText(), text);
			}
		}
	}

	/**
	 * Adds the text of a table, with one line for each row.
	 *
	 * @param table the table
	 * @param text  the text to add to
	 */
	private static void appendTable(TableShape<?, ?> table, StringBuilder text) {
		for (int row = 0; row < table.getNumberOfRows(); row++) {
			StringBuilder rowText = new StringBuilder();
			for (int column = 0; column < table.getNumberOfColumns(); column++) {
				// a cell that is merged into another one can be missing
				TableCell<?, ?> cell = table.getCell(row, column);
				if (cell != null && !StringUtils.isBlank(cell.getText())) {
					rowText.append(rowText.isEmpty() ? "" : " | ").append(cell.getText());
				}
			}
			appendLine(rowText.toString(), text);
		}
	}

	/**
	 * Adds a line of text, unless it is blank.
	 *
	 * @param line the line
	 * @param text the text to add to
	 */
	private static void appendLine(String line, StringBuilder text) {
		if (!StringUtils.isBlank(line)) {
			text.append(line).append("\n");
		}
	}

}
