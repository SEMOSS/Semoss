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

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Constants;

public class TextFileProcessor extends AbstractFileProcessor {

	private static final Logger classLogger = LogManager.getLogger(TextFileProcessor.class);

	protected static final String ONLY_PAGE = "1";

	public TextFileProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	@Override
	public void process() throws IOException {
		String source = getSource(this.filePath);

		String fileContent = null;
		try (BufferedReader reader = new BufferedReader(new FileReader(this.filePath))) {
			fileContent = reader.lines().collect(Collectors.joining("\n"));
		} catch (IOException e) {
			classLogger.error(Constants.STACKTRACE, e);
			throw e;
		}

		writeText(source, fileContent);
	}

	/**
	 * Writes the text of the file. A text file is one page.
	 *
	 * @param source the name of the file
	 * @param text   its text
	 */
	protected void writeText(String source, String text) {
		this.writer.writeRow(source, ONLY_PAGE, text);
	}

}
