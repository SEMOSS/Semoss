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
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.poi.hslf.usermodel.HSLFSlideShow;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Covers which processor reads each kind of file.
 */
class FileProcessorTypesUnitTests {

	@TempDir
	Path folder;

	@Test
	void wordFiles() throws Exception {
		assertProcessors(writeDocx("report.docx"), DocProcessor.class, ImageDocProcessor.class);
		assertProcessors(OldWordFile.save(folder, "report.doc"), DocProcessor.class, null);
	}

	@Test
	void powerPointFiles() throws Exception {
		Path pptx = folder.resolve("slides.pptx");
		try (XMLSlideShow slides = new XMLSlideShow(); OutputStream out = Files.newOutputStream(pptx)) {
			slides.write(out);
		}
		Path ppt = folder.resolve("slides.ppt");
		try (HSLFSlideShow slides = new HSLFSlideShow(); OutputStream out = Files.newOutputStream(ppt)) {
			slides.write(out);
		}

		assertProcessors(pptx, PPTProcessor.class, ImagePPTProcessor.class);
		assertProcessors(ppt, PPTProcessor.class, null);
	}

	@Test
	void pdfFiles() throws Exception {
		try (PdfFile pdf = new PdfFile()) {
			assertProcessors(Path.of(pdf.addPage("page").save(folder)), PDFProcessor.class, ImagePDFProcessor.class);
		}
	}

	@Test
	void emails() throws Exception {
		assertProcessors(write("mail.eml", "Subject: Hi\r\n\r\nHello"), EMLProcessor.class, null);
		assertProcessors(write("mail.msg", "x"), MSGProcessor.class, null);
	}

	@Test
	void textFiles() throws Exception {
		assertProcessors(write("notes.txt", "hello"), TextFileProcessor.class, null);
		assertProcessors(write("data.json", "{}"), TextFileProcessor.class, null);
		assertProcessors(write("data.xml", "<?xml version=\"1.0\"?><a/>"), TextFileProcessor.class, null);
		assertProcessors(write("notes.md", "# Title"), MarkdownFileProcessor.class, null);
	}

	@Test
	void anExtensionInCapitalsIsTheSameKindOfFile() throws Exception {
		assertProcessors(writeDocx("REPORT.DOCX"), DocProcessor.class, ImageDocProcessor.class);
		assertProcessors(OldWordFile.save(folder, "OLD.DOC"), DocProcessor.class, null);
		assertProcessors(write("MAIL.MSG", "x"), MSGProcessor.class, null);
	}

	@Test
	void otherFilesHaveNoProcessor() throws Exception {
		assertProcessors(write("song.mp3", "ID3"), null, null);
	}

	private Path writeDocx(String name) throws IOException {
		Path file = folder.resolve(name);
		try (XWPFDocument document = new XWPFDocument(); OutputStream out = Files.newOutputStream(file)) {
			document.write(out);
		}
		return file;
	}

	private Path write(String name, String content) throws IOException {
		return Files.writeString(folder.resolve(name), content);
	}

	/**
	 * Checks the processors of a file.
	 *
	 * @param path      the file
	 * @param forText   the class that reads its text, or null for none
	 * @param forImages the class that reads its images too, or null for none
	 */
	private static void assertProcessors(Path path, Class<?> forText, Class<?> forImages) {
		File file = path.toFile();
		assertProcessor(forText, AbstractFileProcessor.getFileProcessor(file, null));
		assertProcessor(forImages, AbstractFileImageProcessor.getFileProcessor(file, null));
	}

	private static void assertProcessor(Class<?> expected, IFileProcessor processor) {
		if (expected == null) {
			assertNull(processor);
		} else {
			assertEquals(expected, processor == null ? null : processor.getClass());
		}
	}

}
