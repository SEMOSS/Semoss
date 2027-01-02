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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.openxmlformats.schemas.wordprocessingml.x2006.main.CTRow;

class DocProcessorUnitTests {

	@TempDir
	Path folder;

	@Test
	void aDocFileHasThePagesOfItsAuthor() throws Exception {
		Path file = OldWordFile.save(folder, "report.doc");

		assertEquals(List.of("1: first page", "2: second page", "2: also second", "3: third page"), read(file));
	}

	@Test
	void theContentOfAFileDecidesHowItIsRead() throws Exception {
		Path file = OldWordFile.save(folder, "report.docx");

		assertEquals(4, read(file).size());
	}

	@Test
	void paragraphsWithoutTextAreLeftOut() throws Exception {
		try (XWPFDocument document = new XWPFDocument()) {
			document.createParagraph().createRun().setText("one");
			document.createParagraph();
			document.createParagraph().createRun().setText("  ");
			document.createParagraph().createRun().setText("two");

			assertEquals(List.of("1: one", "1: two"), read(save(document)));
		}
	}

	@Test
	void everyTableRowHasTheHeadersOfItsTable() throws Exception {
		try (XWPFDocument document = new XWPFDocument()) {
			setRows(document.createTable(2, 2), new String[][] { { "Name", "Age" }, { "Ann", "30" } });
			setRows(document.createTable(2, 1), new String[][] { { "City" }, { "Cairo" } });

			assertEquals(List.of("1: Name=Ann Age=30", "1: City=Cairo"), read(save(document)));
		}
	}

	@Test
	void aTableCellInAContentControlIsRead() throws Exception {
		try (XWPFDocument document = new XWPFDocument()) {
			XWPFTable table = document.createTable(2, 2);
			setRows(table, new String[][] { { "Task", "Status" }, { "", "" } });
			table.getRow(1).getCtRow().set(CTRow.Factory.parse("""
					<xml-fragment xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
					<w:tc><w:p><w:r><w:t>Review</w:t></w:r></w:p></w:tc>
					<w:sdt><w:sdtContent><w:tc><w:p><w:r><w:t>Done</w:t></w:r></w:p></w:tc></w:sdtContent></w:sdt>
					</xml-fragment>"""));
			Path file = save(document);

			assertEquals(List.of("1: Task=Review Status=Done"), read(file));
			assertEquals(List.of("1: Task=Review Status=Done"), ProcessorRows.read(folder.resolve("images.csv"),
					writer -> new ImageDocProcessor(file.toString(), writer)));
		}
	}

	@Test
	void aFileThatIsMissingGivesAnError() {
		assertThrows(IOException.class, () -> read(folder.resolve("missing.docx")));
	}

	private static void setRows(XWPFTable table, String[][] rows) {
		for (int row = 0; row < rows.length; row++) {
			for (int column = 0; column < rows[row].length; column++) {
				table.getRow(row).getCell(column).setText(rows[row][column]);
			}
		}
	}

	private Path save(XWPFDocument document) throws IOException {
		Path file = folder.resolve("report.docx");
		try (OutputStream out = Files.newOutputStream(file)) {
			document.write(out);
		}
		return file;
	}

	private List<String> read(Path file) throws Exception {
		return ProcessorRows.read(folder.resolve("report.csv"), writer -> new DocProcessor(file.toString(), writer));
	}

}
