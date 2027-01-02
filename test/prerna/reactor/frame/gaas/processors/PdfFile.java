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

import java.awt.image.BufferedImage;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts.FontName;
import org.apache.pdfbox.pdmodel.graphics.image.LosslessFactory;

/**
 * Makes a PDF file for a test.
 */
final class PdfFile implements Closeable {

	private final PDDocument document = new PDDocument();

	/**
	 * Adds a page with a line of text, and pictures below it.
	 */
	PdfFile addPage(String text, BufferedImage... pictures) throws IOException {
		PDPage page = new PDPage();
		document.addPage(page);
		try (PDPageContentStream content = new PDPageContentStream(document, page)) {
			content.beginText();
			content.setFont(new PDType1Font(FontName.HELVETICA), 12);
			content.newLineAtOffset(72, 700);
			content.showText(text);
			content.endText();
			for (BufferedImage picture : pictures) {
				content.drawImage(LosslessFactory.createFromImage(document, picture), 72, 200, 300, 300);
			}
		}
		return this;
	}

	/**
	 * Adds a page that has no content and no resources at all.
	 */
	PdfFile addBlankPage() {
		document.addPage(new PDPage());
		return this;
	}

	/**
	 * Saves the file in a folder.
	 *
	 * @return the path of the file
	 */
	String save(Path folder) throws IOException {
		Path file = folder.resolve("report.pdf");
		document.save(file.toFile());
		return file.toString();
	}

	@Override
	public void close() throws IOException {
		document.close();
	}

}
