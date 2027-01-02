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

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.poi.xwpf.usermodel.BreakType;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFRun;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.apache.poi.xwpf.usermodel.XWPFTableCell;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Covers the page numbers that both Word processors give the text of a
 * document.
 */
class WordProcessorPagesUnitTests {

	@TempDir
	Path folder;

	private final XWPFDocument document = new XWPFDocument();

	@AfterEach
	void closeDocument() throws IOException {
		document.close();
	}

	@Test
	void aBreakOfTheAuthorThatWordMarksTooIsOnePage() throws Exception {
		addText("first");
		document.createParagraph().createRun().addBreak(BreakType.PAGE);
		addTextAfterWordBreak("second");
		addText("also second");

		assertPages("1: first", "2: second", "2: also second");
	}

	@Test
	void aParagraphThatWordPutsOnANewPageHasTheNumberOfThatPage() throws Exception {
		addText("first");
		addTextAfterWordBreak("second");
		addTextAfterWordBreak("third");

		assertPages("1: first", "2: second", "3: third");
	}

	@Test
	void aBlankPageOfTheAuthorIsCounted() throws Exception {
		addText("first");
		document.createParagraph().createRun().addBreak(BreakType.PAGE);
		XWPFRun blankPage = document.createParagraph().createRun();
		blankPage.getCTR().addNewLastRenderedPageBreak();
		blankPage.addBreak(BreakType.PAGE);
		addTextAfterWordBreak("third");

		assertPages("1: first", "3: third");
	}

	@Test
	void aDocumentWithoutTheMarksOfWordHasTheBreaksOfTheAuthor() throws Exception {
		addText("first");
		XWPFRun run = document.createParagraph().createRun();
		run.addBreak(BreakType.PAGE);
		run.setText("second");
		XWPFParagraph third = document.createParagraph();
		third.setPageBreak(true);
		third.createRun().setText("third");
		addText("also third");

		assertPages("1: first", "2: second", "3: third", "3: also third");
	}

	@Test
	void aParagraphThatStartsAPageAndIsFirstInTheDocumentIsOnPageOne() throws Exception {
		XWPFParagraph title = document.createParagraph();
		title.setPageBreak(true);
		title.createRun().setText("title");

		assertPages("1: title");
	}

	@Test
	void theRowsOfATableHaveTheirOwnPages() throws Exception {
		addText("first");
		addTextAfterWordBreak("second");
		XWPFTable table = document.createTable(3, 2);
		setRow(table, 0, "Name", "Age");
		setRow(table, 1, "Ann", "30");
		setRow(table, 2, "", "41");
		XWPFRun nextPage = table.getRow(2).getCell(0).getParagraphs().get(0).createRun();
		nextPage.getCTR().addNewLastRenderedPageBreak();
		nextPage.setText("Ben");
		addText("after the table");

		assertPages("1: first", "2: second", "3: after the table", "2: Name=Ann Age=30", "3: Name=Ben Age=41");
	}

	@Test
	void aTableRowThatGoesOnToTheNextPageIsCountedOnce() throws Exception {
		XWPFTable table = document.createTable(2, 2);
		setRow(table, 0, "Left", "Right");
		for (int i = 0; i < 2; i++) {
			XWPFTableCell cell = table.getRow(1).getCell(i);
			cell.getParagraphs().get(0).createRun().setText("begins ");
			XWPFRun nextPage = cell.getParagraphs().get(0).createRun();
			nextPage.getCTR().addNewLastRenderedPageBreak();
			nextPage.setText("ends");
		}
		addText("after the table");

		assertPages("2: after the table", "1: Left=begins ends Right=begins ends");
	}

	private void addText(String text) {
		document.createParagraph().createRun().setText(text);
	}

	private void addTextAfterWordBreak(String text) {
		XWPFRun run = document.createParagraph().createRun();
		run.getCTR().addNewLastRenderedPageBreak();
		run.setText(text);
	}

	private static void setRow(XWPFTable table, int row, String... values) {
		for (int i = 0; i < values.length; i++) {
			if (!values[i].isEmpty()) {
				table.getRow(row).getCell(i).setText(values[i]);
			}
		}
	}

	private void assertPages(String... rows) throws Exception {
		Path file = folder.resolve("report.docx");
		try (OutputStream out = Files.newOutputStream(file)) {
			document.write(out);
		}
		assertEquals(List.of(rows),
				ProcessorRows.read(folder.resolve("text.csv"), writer -> new DocProcessor(file.toString(), writer)));
		assertEquals(List.of(rows), ProcessorRows.read(folder.resolve("images.csv"),
				writer -> new ImageDocProcessor(file.toString(), writer)));
	}

}
