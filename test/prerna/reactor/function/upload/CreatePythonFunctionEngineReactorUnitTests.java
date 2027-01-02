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
package prerna.reactor.function.upload;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.impl.function.LocalPythonFunctionEngine;
import prerna.om.Insight;
import prerna.reactor.security.CatalogDependencyDerivation;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.EngineUtility;
import prerna.util.UploadUtilities;

/**
 * Tests who can create a Python function engine, what the new engine starts
 * with, and what is left when its creation fails.
 */
class CreatePythonFunctionEngineReactorUnitTests {

	private static final String SOURCE = "def tax(amount: str):\n    return amount";

	@TempDir
	private Path directory;

	private final List<AutoCloseable> mocks = new ArrayList<>();
	private final User user = mock(User.class);
	private MockedStatic<AbstractSecurityUtils> security;
	private MockedStatic<SecurityQueryUtils> publishers;
	private MockedStatic<UploadUtilities> uploads;
	private MockedStatic<ClusterUtil> cluster;
	private Path engineFolder;
	private Path assetsFolder;

	@BeforeEach
	void aServerThatCanCreateEngines() throws IOException {
		this.engineFolder = this.directory.resolve("TaxCalculator__id");
		Path versionFolder = this.engineFolder.resolve("app_root/version");
		this.assetsFolder = Files.createDirectories(versionFolder.resolve("assets"));
		File tempSmss = Files.createFile(this.directory.resolve("function.temp")).toFile();

		AccessToken login = mock(AccessToken.class);
		when(login.getResolvedUsername()).thenReturn("Ada");
		when(login.getEmail()).thenReturn("ada@example.com");
		when(this.user.getAccessToken(any())).thenReturn(login);

		this.security = keep(mockStatic(AbstractSecurityUtils.class));
		this.publishers = keep(mockStatic(SecurityQueryUtils.class));
		keep(mockStatic(SecurityEngineUtils.class));
		this.uploads = keep(mockStatic(UploadUtilities.class));
		this.cluster = keep(mockStatic(ClusterUtil.class));
		keep(mockStatic(CatalogDependencyDerivation.class));
		keep(mockStatic(UserAuditTrailUtils.class));
		MockedConstruction<LocalPythonFunctionEngine> functions = mockConstruction(LocalPythonFunctionEngine.class);
		this.mocks.add(functions);
		MockedStatic<EngineUtility> folders = keep(mockStatic(EngineUtility.class));

		folders.when(() -> EngineUtility.getSpecificEngineVersionFolder(eq(IEngine.CATALOG_TYPE.FUNCTION), anyString(),
				anyString())).thenReturn(versionFolder.toString());
		this.uploads.when(() -> UploadUtilities.generateSpecificEngineFolder(eq(IEngine.CATALOG_TYPE.FUNCTION),
				anyString(), anyString())).thenReturn(this.engineFolder.toFile());
		this.uploads.when(() -> UploadUtilities.generateSpecificEngineAssetsFolder(eq(IEngine.CATALOG_TYPE.FUNCTION),
				anyString(), anyString())).thenReturn(this.assetsFolder.toFile());
		this.uploads.when(
				() -> UploadUtilities.createTemporaryFunctionSmss(anyString(), anyString(), anyString(), anyMap()))
				.thenReturn(tempSmss);
		this.uploads.when(() -> UploadUtilities.getEngineReturnData(any(), anyString())).thenReturn(Map.of());
	}

	@AfterEach
	void closeMocks() throws Exception {
		for (AutoCloseable mock : this.mocks.reversed()) {
			mock.close();
		}
	}

	@Test
	void anyUserCanCreateOneWhenAdminsDoNotChooseThePublishers() {
		assertEquals(PixelDataType.UPLOAD_RETURN_MAP, create().getNounType());
	}

	@Test
	void onlyAPublisherCanCreateOneWhenAdminsChooseThePublishers() {
		this.security.when(AbstractSecurityUtils::adminSetPublisher).thenReturn(true);
		assertThrows(SemossPixelException.class, this::create);

		this.publishers.when(() -> SecurityQueryUtils.userIsPublisher(this.user)).thenReturn(true);
		assertEquals(PixelDataType.UPLOAD_RETURN_MAP, create().getNounType());
	}

	@Test
	void theVersionFolderIsARepositoryThatStartsWithThePythonFile() throws Exception {
		create();

		assertEquals(SOURCE, Files.readString(this.assetsFolder.resolve("tax.py")));
		try (Git git = Git.open(this.assetsFolder.getParent().toFile())) {
			RevCommit first = git.log().call().iterator().next();
			assertEquals("initial: created function engine TaxCalculator", first.getFullMessage());
			assertEquals("Ada", first.getAuthorIdent().getName());
			try (TreeWalk file = TreeWalk.forPath(git.getRepository(), "assets/tax.py", first.getTree())) {
				assertNotNull(file);
			}
		}
	}

	@Test
	void aFailedCreationIsCleanedUpWithTheWholeEngineFolder() {
		this.cluster.when(() -> ClusterUtil.pushEngine(anyString()))
				.thenThrow(new IllegalStateException("Cloud storage is not available"));

		assertError("Cloud storage is not available", create());

		this.uploads.verify(() -> UploadUtilities.cleanUpCreateNewError(eq(this.user),
				any(LocalPythonFunctionEngine.class), anyString(), any(), any(), eq(this.engineFolder.toFile())));
	}

	@Test
	void aFileErrorDoesNotShowThePathOnTheServer() throws IOException {
		// a file cannot be written in a folder that does not exist
		Files.delete(this.assetsFolder);

		assertError("Could not create the function engine TaxCalculator", create());
	}

	private <T> MockedStatic<T> keep(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}

	private static void assertError(String message, NounMetadata result) {
		assertTrue(result.getOpType().contains(PixelOperationType.ERROR));
		assertEquals(message, result.getValue());
	}

	/** Runs the reactor for a function whose source the caller sends. */
	private NounMetadata create() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(this.user);
		when(this.user.getLogins()).thenReturn(List.of());
		var reactor = new CreatePythonFunctionEngineReactor() {
			@Override
			protected void organizeKeys() {
				this.keyValue.put(ReactorKeysEnum.CATALOG_NAME.getKey(), "tax calculator");
				this.keyValue.put(ReactorKeysEnum.CONTENT.getKey(), SOURCE);
			}

			@Override
			protected Map<String, Object> getMapFromKeyOrCurRow(String key) {
				return Map.of(IFunctionEngine.FUNCTION_TYPE, "LOCAL_PYTHON", IFunctionEngine.PYTHON_FILE_NAME,
						"tax.py");
			}
		};
		reactor.setInsight(insight);
		return reactor.execute();
	}
}
