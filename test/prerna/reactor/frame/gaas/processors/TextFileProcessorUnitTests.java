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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TextFileProcessorUnitTests {

	@TempDir
	Path folder;

	@Test
	void aTextFileIsReadAsUtf8AndIsOnePage() throws Exception {
		assertEquals(List.of("1: caf\u00e9 open"), read("caf\u00e9\r\nopen\n".getBytes(StandardCharsets.UTF_8)));
	}

	@Test
	void bytesThatAreNotUtf8DoNotStopTheFile() throws Exception {
		assertEquals(List.of("1: caf\ufffd open"), read("caf\u00e9 open".getBytes(StandardCharsets.ISO_8859_1)));
	}

	private List<String> read(byte[] content) throws Exception {
		Path file = Files.write(folder.resolve("notes.txt"), content);
		return ProcessorRows.read(folder.resolve("notes.csv"),
				writer -> new TextFileProcessor(file.toString(), writer));
	}

}
