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
import org.apache.poi.hwpf.HWPFDocument;
import org.apache.poi.hwpf.extractor.WordExtractor;
import org.apache.poi.hwpf.usermodel.Range;
import org.apache.poi.hwpf.usermodel.Table;
import org.apache.poi.hwpf.usermodel.TableIterator;
import org.apache.poi.hwpf.usermodel.TableRow;
import org.apache.poi.xwpf.usermodel.ICell;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFSDTCell;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.apache.poi.xwpf.usermodel.XWPFTableCell;
import org.apache.poi.xwpf.usermodel.XWPFTableRow;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads the text of a Word document (.docx or .doc). Each paragraph with text
 * is a row. The table rows come after the paragraphs, as {@code header=value}
 * pairs, where the first row of each table has the headers.
 */
public class DocProcessor extends AbstractFileProcessor {

	private static final Logger classLogger = LogManager.getLogger(DocProcessor.class);

	/** A page break in the text of a .doc file. */
	private static final char PAGE_BREAK = '\f';

	/**
	 * Creates a processor for one document.
	 *
	 * @param filePath the absolute path of the Word document
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public DocProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	@Override
	public void process() throws IOException {
		File file = new File(this.filePath);
		try (FileInputStream is = new FileInputStream(file)) {
			if (hasOldOfficeFormat(file)) {
				try (HWPFDocument document = new HWPFDocument(is)) {
					processParagraphs(document);
					processTables(document);
				}
			} else {
				try (XWPFDocument document = new XWPFDocument(is)) {
					WordPageNumbers pageNumbers = new WordPageNumbers(document);
					processParagraphs(document, pageNumbers);
					processTables(document, pageNumbers);
				}
			}
		} catch (IOException e) {
			classLogger.error("Failed to read document {}", Utility.cleanLogString(this.filePath), e);
			throw e;
		}
	}

	/**
	 * Writes a row for each paragraph of a .docx file that has text.
	 *
	 * @param document    the open document
	 * @param pageNumbers the pages of the document
	 */
	private void processParagraphs(XWPFDocument document, WordPageNumbers pageNumbers) {
		String source = getSource(this.filePath);
		for (XWPFParagraph paragraph : document.getParagraphs()) {
			String text = paragraph.getText();
			if (!StringUtils.isBlank(text)) {
				this.writer.writeRow(source, String.valueOf(pageNumbers.getPage(paragraph)), text);
			}
		}
	}

	/**
	 * Writes a row for each table row of a .docx file, below the header row.
	 *
	 * @param document    the open document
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
	 * Gets the text of a table cell of a .docx file.
	 *
	 * @param cell the cell, which can be inside a content control, such as a
	 *             drop-down list
	 * @return the text
	 */
	private static String getCellText(ICell cell) {
		if (cell instanceof XWPFTableCell tableCell) {
			return tableCell.getText();
		}
		if (cell instanceof XWPFSDTCell controlCell) {
			return controlCell.getContent().getText();
		}
		return "";
	}

	/**
	 * Writes a row for each paragraph of a .doc file that has text. The text only
	 * has the page breaks that the author added.
	 *
	 * @param document the open document
	 * @throws IOException if the text cannot be read
	 */
	private void processParagraphs(HWPFDocument document) throws IOException {
		String source = getSource(this.filePath);
		int pageNumber = 1;
		try (WordExtractor extractor = new WordExtractor(document)) {
			for (String paragraph : extractor.getParagraphText()) {
				int textStart = 0;
				while (textStart < paragraph.length() && paragraph.charAt(textStart) <= ' ') {
					textStart++;
				}
				if (textStart < paragraph.length()) {
					// only the breaks before its text move a paragraph to a later page
					int textPage = pageNumber + StringUtils.countMatches(paragraph.substring(0, textStart), PAGE_BREAK);
					this.writer.writeRow(source, String.valueOf(textPage), paragraph);
				}
				pageNumber += StringUtils.countMatches(paragraph, PAGE_BREAK);
			}
		}
	}

	/**
	 * Writes a row for each table row of a .doc file, below the header row. All
	 * rows of a table have the page that the table starts on.
	 *
	 * @param document the open document
	 */
	private void processTables(HWPFDocument document) {
		String source = getSource(this.filePath);
		TableIterator tables = new TableIterator(document.getRange());
		while (tables.hasNext()) {
			Table table = tables.next();
			String textBefore = new Range(0, table.getStartOffset(), document).text();
			int pageNumber = 1 + StringUtils.countMatches(textBefore, PAGE_BREAK);

			String[] headers = null;
			for (int rowIndex = 0; rowIndex < table.numRows(); rowIndex++) {
				TableRow row = table.getRow(rowIndex);
				String[] values = new String[row.numCells()];
				for (int cellIndex = 0; cellIndex < values.length; cellIndex++) {
					// the text of a cell ends with a mark
					values[cellIndex] = row.getCell(cellIndex).text().trim();
				}

				if (headers == null) {
					headers = values;
				} else {
					this.writer.writeRow(source, String.valueOf(pageNumber), getTableRowText(headers, values));
				}
			}
		}
	}

}
