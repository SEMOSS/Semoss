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
package prerna.reactor.export.pdf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.interactive.form.PDAcroForm;
import org.apache.pdfbox.text.PDFTextStripper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.reactor.export.pdf.PDFUtility.FormObject;

/** Checks that what is added to a pdf is still there once it is saved. */
class PDFUtilityUnitTests {

	@TempDir
	Path tempDir;

	private String pdf;

	@BeforeEach
	void aPdfWithTwoPages() throws IOException {
		this.pdf = this.tempDir.resolve("report.pdf").toString();
		try (PDDocument document = new PDDocument()) {
			document.addPage(new PDPage());
			document.addPage(new PDPage());
			document.save(this.pdf);
		}
	}

	private String saveAndRead(PDDocument document) throws IOException {
		String saved = this.tempDir.resolve("saved.pdf").toString();
		document.save(saved);
		return textOf(saved);
	}

	private static String textOf(String path) throws IOException {
		try (PDDocument document = PDFUtility.createDocument(path)) {
			return new PDFTextStripper().getText(document);
		}
	}

	@Test
	void pagesAreNumberedAfterTheFirst() throws IOException {
		try (PDDocument document = PDFUtility.createDocument(this.pdf)) {
			PDFUtility.addPageNumbers(document, 7, true);

			assertEquals("7", saveAndRead(document).trim());
		}
	}

	@Test
	void aSignatureLabelAndBlockAreAddedToTheFile() throws IOException {
		PDFUtility.createSignatureLabel(this.pdf, "Sign here");
		PDFUtility.createSignatureBlock(this.pdf);

		assertEquals("Sign here", textOf(this.pdf).trim());
		try (PDDocument document = PDFUtility.createDocument(this.pdf)) {
			PDAcroForm form = document.getDocumentCatalog().getAcroForm();
			assertEquals("Signature", form.getFields().get(0).getPartialName());
		}
	}

	@Test
	void aTextFieldAndACheckboxAreAdded() throws IOException {
		try (PDDocument document = PDFUtility.createDocument(this.pdf)) {
			PDFUtility.addTextField(document, new FormObject(new PDRectangle(10, 10, 100, 20), 1, "name"));
			PDFUtility.addCheckbox(document, new FormObject(new PDRectangle(10, 10, 20, 20), 2, "agree"));

			PDAcroForm form = document.getDocumentCatalog().getAcroForm();
			assertEquals("name", form.getFields().get(0).getPartialName());
			assertEquals("agree", form.getFields().get(1).getPartialName());
		}
	}

	@Test
	void theFilesOfAFolderAreAttached() throws IOException {
		Path attachments = Files.createDirectories(this.tempDir.resolve("attachments"));
		Files.writeString(attachments.resolve("data.csv"), "a,b");
		try (PDDocument document = PDFUtility.createDocument(this.pdf)) {
			PDFUtility.attachFiles(document, attachments.toFile());

			assertEquals("a,b", new String(document.getDocumentCatalog().getNames().getEmbeddedFiles().getNames()
					.get("data.csv").getEmbeddedFile().toByteArray()));
		}
	}

	@Test
	void aFileThatIsNotAPdfHasNoImages() throws IOException {
		Path text = Files.writeString(this.tempDir.resolve("notes.pdf"), "not a pdf");

		assertFalse(PDFUtility.pdfContainsImages(text.toString()));
		assertTrue(Files.exists(text));
	}
}
