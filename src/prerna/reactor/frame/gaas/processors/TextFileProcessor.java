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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads the text of a plain text file, such as a text, JSON or XML file, as one
 * page.
 */
public class TextFileProcessor extends AbstractFileProcessor {

	private static final Logger classLogger = LogManager.getLogger(TextFileProcessor.class);

	/**
	 * Creates a processor for one text file.
	 *
	 * @param filePath the absolute path of the file
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public TextFileProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	/**
	 * Writes the text of the file, which is read as UTF-8. Bytes that are not valid
	 * UTF-8 become a replacement character.
	 */
	@Override
	public void process() throws IOException {
		String text = null;
		try {
			text = new String(Files.readAllBytes(Path.of(this.filePath)), StandardCharsets.UTF_8);
		} catch (IOException e) {
			classLogger.error("Failed to read file {}", Utility.cleanLogString(this.filePath), e);
			throw e;
		}

		// every kind of line break becomes the same one
		writeText(getSource(this.filePath), text.lines().collect(Collectors.joining("\n")));
	}

	/**
	 * Writes the text of the file.
	 *
	 * @param source the name of the file
	 * @param text   its text
	 */
	protected void writeText(String source, String text) {
		this.writer.writeRow(source, ONLY_PAGE, text);
	}

}
