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
import java.io.IOException;
import java.util.Locale;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.poifs.filesystem.FileMagic;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.MimeTypeUtility;
import prerna.util.Utility;

/**
 * Reads the text of one file for a vector database, and writes it to a CSV file
 * with the number of the page or slide that it is on.
 */
public abstract class AbstractFileProcessor implements IFileProcessor {

	private static final Logger classLogger = LogManager.getLogger(AbstractFileProcessor.class);

	/** The kinds of files that can be read. */
	public enum FILE_PROCESSOR_TYPE {
		DOC, PPT, PDF, EML, MSG, MARKDOWN, TEXT
	}

	/** The page number of a file that has no pages. */
	protected static final String ONLY_PAGE = "1";

	/** The absolute path of the file. */
	protected String filePath = null;
	/** Receives the text. The caller closes it. */
	protected VectorDatabaseCSVWriter writer = null;

	/**
	 * Creates a processor for one file.
	 *
	 * @param filePath the absolute path of the file
	 * @param writer   the writer that receives the text, which the processor does
	 *                 not close
	 */
	public AbstractFileProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		this.filePath = filePath;
		this.writer = writer;
	}

	/**
	 * Gets the name that the rows of a file have as their source.
	 *
	 * @param filePath the path of the file
	 * @return the name of the file without its folder
	 */
	protected String getSource(String filePath) {
		File file = new File(filePath);
		return file.getName();
	}

	/**
	 * Writes a table row as {@code header=value} pairs, with a space after each
	 * pair. A row with more cells than the header row uses the last header for the
	 * extra cells.
	 *
	 * @param headers the text of the cells in the header row
	 * @param values  the text of the cells in the row
	 * @return the pairs
	 */
	protected static String getTableRowText(String[] headers, String[] values) {
		StringBuilder builder = new StringBuilder();
		for (int i = 0; i < values.length; i++) {
			if (headers.length > 0) {
				builder.append(headers[Math.min(i, headers.length - 1)]).append("=");
			}
			builder.append(values[i]).append(" ");
		}
		return builder.toString();
	}

	/**
	 * Checks whether a Word or PowerPoint file has the format of Office 97 to 2003,
	 * which {@code .doc} and {@code .ppt} files have. The content decides, because
	 * a file can have the extension of the other format.
	 *
	 * @param file the file
	 * @return true for the old format, and false for {@code .docx} and
	 *         {@code .pptx}
	 * @throws IOException if the file cannot be read
	 */
	protected static boolean hasOldOfficeFormat(File file) throws IOException {
		return FileMagic.valueOf(file) == FileMagic.OLE2;
	}

	/**
	 * Finds out what kind of file this is, from its content and its extension.
	 *
	 * @param file the file
	 * @return the kind of file, or null when it cannot be read
	 * @throws IllegalArgumentException if the content gives no type at all
	 */
	protected static FILE_PROCESSOR_TYPE getFileProcessorType(File file) {
		String filetype = FilenameUtils.getExtension(file.getName()).toLowerCase(Locale.ROOT);
		String mimeType = MimeTypeUtility.detectMimeType(file);

		if (mimeType == null) {
			throw new IllegalArgumentException("Unable to determine the type of file " + file.getName());
		}

		classLogger.info("File {} has the type {}", Utility.cleanLogString(file.getName()), mimeType);
		if (mimeType.equalsIgnoreCase("application/vnd.openxmlformats-officedocument.wordprocessingml.document")
				|| ((mimeType.equalsIgnoreCase("application/x-tika-ooxml")
						|| mimeType.equalsIgnoreCase("application/msword")
						|| mimeType.equalsIgnoreCase("application/x-tika-msoffice"))
						&& (filetype.equals("doc") || filetype.equals("docx")))) {
			return FILE_PROCESSOR_TYPE.DOC;
		} else if (mimeType
				.equalsIgnoreCase("application/vnd.openxmlformats-officedocument.presentationml.presentation")
				|| ((mimeType.equalsIgnoreCase("application/x-tika-ooxml")
						|| (mimeType.equalsIgnoreCase("application/vnd.ms-powerpoint")))
						&& (filetype.equals("ppt") || filetype.equals("pptx")))) {
			return FILE_PROCESSOR_TYPE.PPT;
		} else if (mimeType.equalsIgnoreCase("application/pdf")) {
			return FILE_PROCESSOR_TYPE.PDF;
		} else if (mimeType.equalsIgnoreCase("message/rfc822") || (filetype.equals("eml"))) {
			return FILE_PROCESSOR_TYPE.EML;
		} else if (mimeType.equalsIgnoreCase("application/vnd.ms-outlook") || (filetype.equals("msg"))) {
			return FILE_PROCESSOR_TYPE.MSG;
		} else if (mimeType.equalsIgnoreCase("text/markdown")) {
			return FILE_PROCESSOR_TYPE.MARKDOWN;
		} else if (mimeType.equalsIgnoreCase("text/plain") || mimeType.equalsIgnoreCase("application/rtf")
				|| mimeType.equalsIgnoreCase("text/txt") || mimeType.equalsIgnoreCase("text/rtf")
				|| mimeType.equalsIgnoreCase("text/richtext") || mimeType.equalsIgnoreCase("application/json")
				|| mimeType.equalsIgnoreCase("application/xml")) {
			return FILE_PROCESSOR_TYPE.TEXT;
		}

		classLogger.warn("No support exists for parsing files of the type {}", mimeType);
		return null;
	}

	/**
	 * Gets the processor that reads the text of a file.
	 *
	 * @param file   the file
	 * @param writer the writer that receives the text
	 * @return the processor, or null when this kind of file cannot be read
	 */
	public static IFileProcessor getFileProcessor(File file, VectorDatabaseCSVWriter writer) {
		FILE_PROCESSOR_TYPE fileProcessorType = getFileProcessorType(file);
		if (fileProcessorType == null) {
			return null;
		}

		switch (fileProcessorType) {
		case DOC:
			return new DocProcessor(file.getAbsolutePath(), writer);
		case PPT:
			return new PPTProcessor(file.getAbsolutePath(), writer);
		case PDF:
			return new PDFProcessor(file.getAbsolutePath(), writer);
		case EML:
			return new EMLProcessor(file.getAbsolutePath(), writer);
		case MSG:
			return new MSGProcessor(file.getAbsolutePath(), writer);
		case MARKDOWN:
			return new MarkdownFileProcessor(file.getAbsolutePath(), writer);
		case TEXT:
			return new TextFileProcessor(file.getAbsolutePath(), writer);
		default:
			return null;
		}
	}

}
