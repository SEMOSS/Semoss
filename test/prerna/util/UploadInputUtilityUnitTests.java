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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityInsightUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;

/**
 * The files the upload reactors read are the ones in the space the caller
 * names, and never another file of the server.
 */
class UploadInputUtilityUnitTests {

	@TempDir
	Path server;

	private Path insightFolder;
	private Path secret;
	private Insight insight;

	@BeforeEach
	void setUpInsight() throws Exception {
		this.insightFolder = Files.createDirectories(this.server.resolve("insight"));
		this.secret = Files.writeString(this.server.resolve("secret.json"), "{\"password\": \"hidden\"}");
		this.insight = mock(Insight.class);
		when(this.insight.getInsightFolder()).thenReturn(this.insightFolder.toString());
	}

	@ParameterizedTest
	@ValueSource(strings = { "data/sales.csv", "/data/sales.csv", "\\data\\sales.csv",
			"INSIGHT_FOLDER/data/sales.csv" })
	void aPathIsReadFromTheInsightFolder(String path) throws Exception {
		Path sales = Files.createDirectories(this.insightFolder.resolve("data")).resolve("sales.csv");
		Files.writeString(sales, "id");

		String found = UploadInputUtility.getFilePath(this.insight, path, null);

		assertTrue(Files.isSameFile(sales, Path.of(found)));
	}

	@Test
	void aPathThatLeadsOutOfTheInsightFolderIsRefused() throws Exception {
		Files.createSymbolicLink(this.insightFolder.resolve("link.json"), this.secret);

		for (String path : List.of("../secret.json", "data/../../secret.json", "link.json")) {
			assertThrows(IllegalArgumentException.class, () -> UploadInputUtility.getFilePath(this.insight, path, null),
					path);
		}
	}

	@Test
	void aFullPathIsReadBelowTheInsightFolder() {
		String found = UploadInputUtility.getFilePath(this.insight, this.secret.toString(), null);

		assertTrue(Path.of(found).startsWith(this.insightFolder));
		assertFalse(Files.exists(Path.of(found)));
	}

	@Test
	void theMetamodelIsReadFromTheInsightFolder() throws Exception {
		Files.writeString(this.insightFolder.resolve("metamodel.json"), "{\"startRow\": 2}");

		assertEquals(Map.of("startRow", 2),
				UploadInputUtility.getMetamodelFromPropFile(propFile("metamodel.json"), this.insight));
	}

	@Test
	void aMetamodelOutsideTheInsightFolderIsNotRead() throws Exception {
		Files.createSymbolicLink(this.insightFolder.resolve("link.json"), this.secret);

		for (String path : List.of(this.secret.toString(), "../secret.json", "link.json")) {
			NounStore inputs = propFile(path);
			assertThrows(IllegalArgumentException.class,
					() -> UploadInputUtility.getMetamodelFromPropFile(inputs, this.insight), path);
		}
	}

	@Test
	void aMissingMetamodelFileIsAnError() {
		for (String path : List.of("missing.json", "missing.prop")) {
			NounStore inputs = propFile(path);
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> UploadInputUtility.getMetamodelFromPropFile(inputs, this.insight));
			assertEquals("Could not find the metamodel file " + path, refusal.getMessage());
		}
	}

	@Test
	void theRowsToReadAreTheOnesTheCallerNames() {
		NounStore inputs = new NounStore("test");
		inputs.makeNoun(UploadInputUtility.METAMODEL).add(new HashMap<>(), PixelDataType.MAP);
		inputs.makeNoun(UploadInputUtility.START_ROW).add(3, PixelDataType.CONST_INT);
		inputs.makeNoun(UploadInputUtility.END_ROW).add(40, PixelDataType.CONST_INT);

		Map<String, Object> metamodel = UploadInputUtility.getMetamodelProps(inputs, this.insight);

		assertEquals(3, metamodel.get(Constants.START_ROW));
		assertEquals(40, metamodel.get(Constants.END_ROW));
	}

	@Test
	void aMetamodelFileWithoutAFirstRowIsReadFromTheRowAfterTheHeaders() throws Exception {
		Files.writeString(this.insightFolder.resolve("metamodel.json"), "{\"relation\": []}");

		Map<String, Object> metamodel = UploadInputUtility.getMetamodelProps(propFile("metamodel.json"), this.insight);

		assertEquals(UploadInputUtility.START_ROW_INT, metamodel.get(Constants.START_ROW));
	}

	@Test
	void noMetamodelIsReadWhenNoFileIsNamed() {
		assertNull(UploadInputUtility.getMetamodelFromPropFile(new NounStore("test"), this.insight));
	}

	@Test
	void aDatabaseHostCanNameAFileInTheInsightFolder() throws Exception {
		Path database = Files.writeString(this.insightFolder.resolve("sales.sqlite"), "");

		File found = UploadInputUtility.getDatabaseFile(this.insight, "sales.sqlite");

		assertTrue(Files.isSameFile(database, found.toPath()));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { "localhost", "db.example.com", "10.0.0.4", "db.example.com/instance", "//db.example.com" })
	void theNameOfADatabaseServerIsNotAFile(String host) {
		assertNull(UploadInputUtility.getDatabaseFile(this.insight, host));
	}

	@Test
	void aDatabaseFileOutsideTheInsightFolderIsRefused() {
		for (String host : List.of(this.secret.toString(), "../secret.json", "..\\secret.json")) {
			assertThrows(IllegalArgumentException.class, () -> UploadInputUtility.getDatabaseFile(this.insight, host),
					host);
		}
	}

	@Test
	void anyoneWhoCanRunASavedInsightCanWriteToItsFolder() {
		when(this.insight.isSavedInsight()).thenReturn(true);
		try (MockedStatic<SecurityInsightUtils> insights = mockStatic(SecurityInsightUtils.class)) {
			String found = UploadInputUtility.getFilePath(this.insight, "data/sales.csv", null, true);

			assertTrue(Path.of(found).startsWith(this.insightFolder));
			insights.verifyNoInteractions();
		}
	}

	private static NounStore propFile(String path) {
		NounStore inputs = new NounStore("test");
		inputs.makeNoun(UploadInputUtility.PROP_FILE).add(path, PixelDataType.CONST_STRING);
		return inputs;
	}

}
