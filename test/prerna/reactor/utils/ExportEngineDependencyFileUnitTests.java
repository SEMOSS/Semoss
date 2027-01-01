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
package prerna.reactor.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.google.gson.Gson;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.reactors.admin.AdminExportEngineReactor;
import prerna.engine.api.IEngine;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * An engine export writes the engine's direct dependencies into its archive as
 * {@code <name>_dependencies.json}, beside its metadata, for both the owner's
 * export and the admin's. A copy of that file left in the engine's folder is
 * not zipped, so the archive holds the dependencies as they are now; zipping
 * both would fail the export on the repeated entry.
 */
class ExportEngineDependencyFileUnitTests {

	private static final String ENGINE_ID = "engine-1";
	private static final String ENGINE_NAME = "Sales";
	private static final String ENGINE_FOLDER = ENGINE_NAME + "__" + ENGINE_ID;

	@TempDir
	Path directory;

	static Stream<Arguments> exports() {
		return Stream.of(Arguments.of(new ExportEngineReactor()), Arguments.of(new AdminExportEngineReactor()));
	}

	@ParameterizedTest
	@MethodSource("exports")
	void theArchiveHoldsTheCurrentDependencies(AbstractReactor reactor) throws Exception {
		Path insightFolder = Files.createDirectories(this.directory.resolve("insight"));
		Path engineFolder = Files.createDirectories(this.directory.resolve("engines").resolve(ENGINE_FOLDER));
		Files.writeString(engineFolder.resolve("data.txt"), "rows");
		Files.writeString(engineFolder.resolve(ENGINE_NAME + IEngine.DEPENDENCIES_FILE_SUFFIX),
				"[{\"catalog_id\":\"stale\"}]");
		Path smss = Files.writeString(this.directory.resolve(ENGINE_FOLDER + ".smss"), "ENGINE " + ENGINE_ID);

		User user = mock(User.class);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
		IEngine engine = mock(IEngine.class);
		when(engine.getEngineName()).thenReturn(ENGINE_NAME);
		when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.FUNCTION);
		when(engine.getSmssFilePath()).thenReturn(smss.toString());
		reactor.setInsight(insight);
		NounStore store = new NounStore("export-engine-dependency-file-test");
		store.makeGenRowStruct(ReactorKeysEnum.ENGINE.getKey()).add(ENGINE_ID, PixelDataType.CONST_STRING);
		reactor.setNounStore(store);
		List<Map<String, Object>> dependencies = List.of(Map.of("catalog_id", "storage-1", "catalog_type", "STORAGE",
				"role", "FUNCTION_STORAGE", "is_automatic", true));

		try (var engines = mockStatic(SecurityEngineUtils.class);
				var admins = mockStatic(SecurityAdminUtils.class);
				var catalog = mockStatic(SecurityCatalogDependencyUtils.class);
				var utility = mockStatic(Utility.class);
				var folders = mockStatic(EngineUtility.class);
				var audit = mockStatic(UserAuditTrailUtils.class)) {
			engines.when(() -> SecurityEngineUtils.userIsOwner(user, ENGINE_ID)).thenReturn(true);
			engines.when(() -> SecurityEngineUtils.engineExists(ENGINE_ID)).thenReturn(true);
			engines.when(() -> SecurityEngineUtils.getAggregateEngineMetadata(ENGINE_ID, null, false))
					.thenReturn(Map.of("description", "Sales data"));
			admins.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(mock(SecurityAdminUtils.class));
			catalog.when(() -> SecurityCatalogDependencyUtils.getDependencyDetails(ENGINE_ID)).thenReturn(dependencies);
			utility.when(() -> Utility.getEngine(ENGINE_ID)).thenReturn(engine);
			utility.when(() -> Utility.normalizePath(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
			utility.when(() -> Utility.resolveWithin(any(Path.class), anyString())).thenAnswer(invocation -> invocation
					.getArgument(0, Path.class).resolve(invocation.getArgument(1, String.class)));
			folders.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.FUNCTION, ENGINE_ID,
					ENGINE_NAME)).thenReturn(engineFolder.toString());

			reactor.execute();
		}

		Map<String, String> entries = readArchive(insightFolder.resolve(ENGINE_FOLDER + "_engine.zip"));
		assertTrue(entries.containsKey(ENGINE_FOLDER + "/data.txt"), entries.keySet().toString());
		String dependencyFile = entries.get(ENGINE_FOLDER + "/" + ENGINE_NAME + IEngine.DEPENDENCIES_FILE_SUFFIX);
		List<?> written = new Gson().fromJson(dependencyFile, List.class);
		assertEquals(1, written.size());
		assertEquals("storage-1", ((Map<?, ?>) written.get(0)).get("catalog_id"));
		assertEquals("FUNCTION_STORAGE", ((Map<?, ?>) written.get(0)).get("role"));
	}

	/** Each entry of a zip file and its text, by its path in the zip */
	private static Map<String, String> readArchive(Path zip) throws IOException {
		Map<String, String> entries = new LinkedHashMap<>();
		try (ZipInputStream in = new ZipInputStream(Files.newInputStream(zip))) {
			ZipEntry entry;
			while ((entry = in.getNextEntry()) != null) {
				entries.put(entry.getName(), new String(in.readAllBytes(), StandardCharsets.UTF_8));
			}
		}
		return entries;
	}
}
