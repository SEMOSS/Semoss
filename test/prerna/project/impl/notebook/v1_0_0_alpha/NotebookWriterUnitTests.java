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
package prerna.project.impl.notebook.v1_0_0_alpha;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

class NotebookWriterUnitTests {

	@TempDir
	Path tempDir;

	private Path folder;

	@BeforeEach
	void createTheFolder() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("notebooks"));
	}

	private List<File> write(String notebookName) {
		JsonObject parameters = new JsonObject();
		parameters.addProperty("type", "py");
		parameters.addProperty("code", "print(1)");
		JsonObject cell = new JsonObject();
		cell.add("parameters", parameters);
		JsonArray cells = new JsonArray();
		cells.add(cell);
		JsonObject notebook = new JsonObject();
		notebook.add("cells", cells);
		JsonObject notebooks = new JsonObject();
		notebooks.add(notebookName, notebook);
		JsonObject blocks = new JsonObject();
		blocks.add("notebooks", notebooks);

		NotebookWriter writer = new NotebookWriter();
		writer.setBlocksFileJson(blocks);
		return writer.createNotebooks(this.folder.toFile());
	}

	@Test
	void aNotebookIsWrittenUnderItsName() throws IOException {
		Path expected = this.folder.resolve("Sales 2024.ipynb");

		assertEquals(List.of(expected.toFile()), write("Sales 2024"));
		assertTrue(Files.readString(expected).contains("print(1)"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "../outside", "..\\outside", "sub/../../outside" })
	void aNotebookIsNeverWrittenOutsideItsFolder(String notebookName) {
		assertThrows(IllegalArgumentException.class, () -> write(notebookName));

		assertFalse(Files.exists(this.tempDir.resolve("outside.ipynb")));
	}
}
