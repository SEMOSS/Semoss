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

import java.util.IdentityHashMap;
import java.util.Map;

import javax.xml.namespace.QName;

import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFTableRow;
import org.apache.xmlbeans.XmlCursor;
import org.apache.xmlbeans.XmlObject;

import prerna.util.ValueUtils;

/**
 * Finds the page of each paragraph and table row of a Word document (.docx).
 * <p>
 * A document has no page numbers, but it has two kinds of page breaks. The
 * author adds the first kind, and Word adds the second kind when it saves the
 * document, at the place where each page began. Word does that for the breaks
 * of the author too, so two breaks without any text between them are one. A
 * document from another program often has only the breaks of the author.
 */
final class WordPageNumbers {

	private static final String WORD_NAMESPACE = "http://schemas.openxmlformats.org/wordprocessingml/2006/main";
	private static final QName BREAK_TYPE = new QName(WORD_NAMESPACE, "type");
	private static final QName VALUE = new QName(WORD_NAMESPACE, "val");

	/** The page that each paragraph and table row starts on, by its XML. */
	private final Map<XmlObject, Integer> pages = new IdentityHashMap<>();

	private int page = 1;
	private boolean pageHasContent = false;
	/** Whether a break of the author began the page, and Word can still mark it. */
	private boolean awaitsWordBreak = false;
	/** The page of the first content in the current paragraph or table row. */
	private Integer firstContentPage = null;

	/**
	 * Reads the page breaks of a document.
	 *
	 * @param document the open Word document
	 */
	WordPageNumbers(XWPFDocument document) {
		try (XmlCursor cursor = document.getDocument().getBody().newCursor()) {
			readChildren(cursor);
		}
	}

	/**
	 * Gets the page that the text of a paragraph starts on.
	 *
	 * @param paragraph a paragraph of the document
	 * @return the page number, where the first page is 1
	 */
	int getPage(XWPFParagraph paragraph) {
		return this.pages.getOrDefault(paragraph.getCTP(), 1);
	}

	/**
	 * Gets the page that the text of a table row starts on.
	 *
	 * @param row a table row of the document
	 * @return the page number, where the first page is 1
	 */
	int getPage(XWPFTableRow row) {
		return this.pages.getOrDefault(row.getCtRow(), 1);
	}

	/**
	 * Reads the elements inside the current one, in the order of the document.
	 *
	 * @param cursor the cursor on the current element, where it is again afterwards
	 */
	private void readChildren(XmlCursor cursor) {
		if (cursor.toFirstChild()) {
			do {
				readElement(cursor);
			} while (cursor.toNextSibling());
			cursor.toParent();
		}
	}

	/**
	 * Reads one element, and what is inside it.
	 *
	 * @param cursor the cursor on the element
	 */
	private void readElement(XmlCursor cursor) {
		switch (cursor.getName().getLocalPart()) {
		case "p" -> readPart(cursor);
		case "tr" -> readRow(cursor);
		case "pageBreakBefore" -> {
			// a paragraph that is first on its page already needs no new page
			if (isOn(cursor.getAttributeText(VALUE)) && this.pageHasContent) {
				startPage(true);
			}
		}
		case "br" -> {
			if ("page".equals(cursor.getAttributeText(BREAK_TYPE))) {
				startPage(true);
			}
		}
		case "lastRenderedPageBreak" -> {
			if (this.awaitsWordBreak) {
				this.awaitsWordBreak = false;
			} else {
				startPage(false);
			}
		}
		case "t" -> {
			if (!ValueUtils.isBlank(cursor.getTextValue())) {
				addContent();
			}
		}
		// a picture or shape is on one page, also when it has text of its own
		case "drawing", "pict", "object", "AlternateContent" -> addContent();
		// these hold what tracked changes removed, which is not in the document anymore
		case "del", "moveFrom", "pPrChange" -> {
		}
		default -> readChildren(cursor);
		}
	}

	/**
	 * Reads a paragraph or table row, and keeps the page that its content starts
	 * on. One without content gets the page that it is on.
	 *
	 * @param cursor the cursor on the paragraph or table row
	 */
	private void readPart(XmlCursor cursor) {
		XmlObject part = cursor.getObject();
		Integer outerContentPage = this.firstContentPage;
		int startPage = this.page;

		this.firstContentPage = null;
		readChildren(cursor);
		this.pages.put(part, this.firstContentPage == null ? startPage : this.firstContentPage);

		// the content of a paragraph in a table row is content of the row too
		if (outerContentPage != null) {
			this.firstContentPage = outerContentPage;
		}
	}

	/**
	 * Reads a table row. Its cells are next to each other, so each one begins on
	 * the page of the row, and the row ends with the cell that goes on for the most
	 * pages.
	 *
	 * @param cursor the cursor on the table row
	 */
	private void readRow(XmlCursor cursor) {
		XmlObject row = cursor.getObject();
		Integer outerContentPage = this.firstContentPage;
		int startPage = this.page;
		boolean startAwaitsWordBreak = this.awaitsWordBreak;
		int endPage = startPage;
		Integer rowContentPage = null;

		if (cursor.toFirstChild()) {
			do {
				this.page = startPage;
				this.awaitsWordBreak = startAwaitsWordBreak;
				this.firstContentPage = null;
				readElement(cursor);
				endPage = Math.max(endPage, this.page);
				if (rowContentPage == null) {
					rowContentPage = this.firstContentPage;
				}
			} while (cursor.toNextSibling());
			cursor.toParent();
		}

		this.page = endPage;
		this.pages.put(row, rowContentPage == null ? startPage : rowContentPage);
		// a table in a cell is content of the row around it, after what came before it
		this.firstContentPage = outerContentPage == null ? rowContentPage : outerContentPage;
	}

	/**
	 * Starts a page.
	 *
	 * @param fromAuthor whether the author added the break, which Word marks once
	 *                   more when it saves the document
	 */
	private void startPage(boolean fromAuthor) {
		this.page++;
		this.pageHasContent = false;
		this.awaitsWordBreak = fromAuthor;
	}

	/**
	 * Notes that the current page has text or a picture.
	 */
	private void addContent() {
		this.pageHasContent = true;
		this.awaitsWordBreak = false;
		if (this.firstContentPage == null) {
			this.firstContentPage = this.page;
		}
	}

	/**
	 * Checks whether a setting is on. One without a value is.
	 *
	 * @param value the value, or null
	 * @return true if it is on
	 */
	private static boolean isOn(String value) {
		return value == null || !(value.equals("0") || value.equals("false") || value.equals("off"));
	}

}
