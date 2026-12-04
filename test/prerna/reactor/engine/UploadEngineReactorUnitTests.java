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
package prerna.reactor.engine;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyRole;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;

/**
 * An uploaded engine records the dependencies its export listed, manual and
 * automatic, under its own id, and the dependency file is deleted. An archive
 * without the file records nothing, and a write that fails does not fail the
 * upload.
 */
class UploadEngineReactorUnitTests {

	private static final String ENGINE_ID = "engine-2";

	@TempDir
	Path directory;

	private final User user = mock(User.class);

	/**
	 * The expected dependencies are built before the static mock, whose verify
	 * would count the record's own calls.
	 */
	@Test
	void recordsTheExportedDependenciesAndDeletesTheFile() throws Exception {
		File file = dependencyFile("""
				[{"catalog_id":"database-1","catalog_type":"DATABASE","is_automatic":false,"role":"MANUAL",
				  "dependency_name":"Sales data","dependency_description":"Where orders live"},
				 {"catalog_id":"storage-1","catalog_type":"STORAGE","is_automatic":true,"role":"FUNCTION_STORAGE",
				  "dependency_description":"Storage engine this function reads its bucket from"}]
				""");
		List<Dependency> expected = List.of(
				Dependency.manual("database-1", "DATABASE", "Sales data", "Where orders live"),
				Dependency.automatic("storage-1", "STORAGE", CatalogDependencyRole.FUNCTION_STORAGE));
		try (var types = mockStatic(CatalogTypes.class, Mockito.CALLS_REAL_METHODS);
				var dependencies = mockStatic(SecurityCatalogDependencyUtils.class, Mockito.CALLS_REAL_METHODS)) {
			types.when(() -> CatalogTypes.readTypesOf(anyCollection()))
					.thenReturn(Map.of("database-1", "DATABASE", "storage-1", "STORAGE"));
			dependencies.when(() -> SecurityCatalogDependencyUtils.replaceAllDependencies(any(), any(), any(), any()))
					.thenAnswer(invocation -> null);

			UploadEngineReactor.recordExportedDependencies(this.user, ENGINE_ID, IEngine.CATALOG_TYPE.FUNCTION, file);

			dependencies.verify(() -> SecurityCatalogDependencyUtils.replaceAllDependencies(this.user, ENGINE_ID,
					"FUNCTION", expected));
		}
		assertFalse(file.exists());
	}

	@Test
	void anArchiveWithoutTheFileRecordsNothing() {
		File missing = this.directory.resolve("Sales" + IEngine.DEPENDENCIES_FILE_SUFFIX).toFile();
		try (var dependencies = mockStatic(SecurityCatalogDependencyUtils.class, Mockito.CALLS_REAL_METHODS)) {
			UploadEngineReactor.recordExportedDependencies(this.user, ENGINE_ID, IEngine.CATALOG_TYPE.FUNCTION,
					missing);

			dependencies.verify(() -> SecurityCatalogDependencyUtils.replaceAllDependencies(any(), any(), any(), any()),
					never());
		}
	}

	@Test
	void anEmptyFileIsDeletedAndRecordsNothing() throws Exception {
		File file = dependencyFile("[]");
		try (var dependencies = mockStatic(SecurityCatalogDependencyUtils.class, Mockito.CALLS_REAL_METHODS)) {
			UploadEngineReactor.recordExportedDependencies(this.user, ENGINE_ID, IEngine.CATALOG_TYPE.FUNCTION, file);

			dependencies.verify(() -> SecurityCatalogDependencyUtils.replaceAllDependencies(any(), any(), any(), any()),
					never());
		}
		assertFalse(file.exists());
	}

	@Test
	void aWriteThatFailsDoesNotFailTheUpload() throws Exception {
		File file = dependencyFile("""
				[{"catalog_id":"database-1","catalog_type":"DATABASE"}]
				""");
		try (var types = mockStatic(CatalogTypes.class, Mockito.CALLS_REAL_METHODS);
				var dependencies = mockStatic(SecurityCatalogDependencyUtils.class, Mockito.CALLS_REAL_METHODS)) {
			types.when(() -> CatalogTypes.readTypesOf(anyCollection())).thenReturn(Map.of("database-1", "DATABASE"));
			dependencies.when(() -> SecurityCatalogDependencyUtils.replaceAllDependencies(any(), any(), any(), any()))
					.thenThrow(new IllegalStateException("Unable to save the dependencies of " + ENGINE_ID));

			assertDoesNotThrow(() -> UploadEngineReactor.recordExportedDependencies(this.user, ENGINE_ID,
					IEngine.CATALOG_TYPE.FUNCTION, file));
		}
		assertFalse(file.exists());
	}

	/** A dependency file as an engine export writes it, holding the given JSON */
	private File dependencyFile(String json) throws Exception {
		return Files.writeString(this.directory.resolve("Sales" + IEngine.DEPENDENCIES_FILE_SUFFIX), json).toFile();
	}
}
