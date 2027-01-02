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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Function;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;

/**
 * Runs a file processor and reads the rows that it writes.
 */
final class ProcessorRows {

	private ProcessorRows() {

	}

	/**
	 * Reads a file with a processor.
	 *
	 * @param csv             the CSV file to write
	 * @param createProcessor creates the processor for the writer
	 * @return for each row, the page number, a colon and the text
	 */
	static List<String> read(Path csv, Function<VectorDatabaseCSVWriter, IFileProcessor> createProcessor)
			throws Exception {
		try (VectorDatabaseCSVWriter writer = new VectorDatabaseCSVWriter(csv.toString())) {
			createProcessor.apply(writer).process();
		}
		return getRows(csv);
	}

	private static List<String> getRows(Path csv) throws IOException {
		// the first line has the names of the columns, and every value is in quotes
		return Files.readAllLines(csv).stream().skip(1)
				.map(line -> line.substring(1, line.length() - 1).split("\",\"", 5))
				.map(cells -> cells[2] + ": " + cells[4].trim()).toList();
	}

}
