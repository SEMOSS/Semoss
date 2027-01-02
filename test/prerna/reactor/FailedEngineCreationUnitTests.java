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
package prerna.reactor;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IGuardrailReactorFunctionEngine;
import prerna.engine.api.IStorageEngine;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.api.IVenvEngine;
import prerna.engine.impl.SmssFileSettingsGuard;
import prerna.engine.impl.guardrail.GLiNERGuardrailEngine;
import prerna.engine.impl.storage.S3StorageEngine;
import prerna.engine.impl.vector.ProxyVectorDatabaseEngine;
import prerna.engine.impl.venv.PythonVenvEngine;
import prerna.om.Insight;
import prerna.reactor.guardrail.upload.CreateGuardrailEngineReactor;
import prerna.reactor.security.CatalogDependencyDerivation;
import prerna.reactor.storage.upload.CreateStorageEngineReactor;
import prerna.reactor.vector.upload.CreateVectorDatabaseEngineReactor;
import prerna.reactor.venv.upload.CreateVenvEngineReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.UploadUtilities;

/**
 * Tests that a reactor reports a late step of the creation of an engine that
 * fails, and cleans up what was made before it.
 */
class FailedEngineCreationUnitTests {

	@TempDir
	private Path directory;

	private final List<AutoCloseable> mocks = new ArrayList<>();
	private final User user = mock(User.class);
	private MockedStatic<UploadUtilities> uploads;
	private MockedStatic<ClusterUtil> cluster;

	static Stream<Arguments> createReactors() {
		return Stream.of(
				Arguments.of(new CreateStorageEngineReactor(), ReactorKeysEnum.STORAGE_DETAILS,
						IStorageEngine.STORAGE_TYPE, "S3", S3StorageEngine.class),
				Arguments.of(new CreateGuardrailEngineReactor(), ReactorKeysEnum.GUARDRAIL_DETAILS,
						IGuardrailReactorFunctionEngine.GUARDRAIL_TYPE, "EMBEDDED_GLINER", GLiNERGuardrailEngine.class),
				Arguments.of(new CreateVectorDatabaseEngineReactor(), ReactorKeysEnum.CONNECTION_DETAILS,
						IVectorDatabaseEngine.VECTOR_TYPE, "PROXY", ProxyVectorDatabaseEngine.class),
				Arguments.of(new CreateVenvEngineReactor(), ReactorKeysEnum.VENV_DETAILS, IVenvEngine.VENV_TYPE,
						"PYTHON", PythonVenvEngine.class));
	}

	@BeforeEach
	void aServerThatCanCreateEngines() throws IOException {
		File tempSmss = Files.createFile(this.directory.resolve("engine.temp")).toFile();
		when(this.user.getLogins()).thenReturn(List.of());

		keep(mockStatic(AbstractSecurityUtils.class));
		keep(mockStatic(SecurityEngineUtils.class));
		this.cluster = keep(mockStatic(ClusterUtil.class));
		keep(mockStatic(SmssFileSettingsGuard.class));
		keep(mockStatic(CatalogDependencyDerivation.class));
		keep(mockStatic(UserAuditTrailUtils.class));
		// every type of engine has its own method that writes the temporary smss file
		this.uploads = keep(mockStatic(UploadUtilities.class,
				call -> call.getMethod().getReturnType() == File.class ? tempSmss : null));
	}

	@AfterEach
	void closeMocks() throws Exception {
		for (AutoCloseable mock : this.mocks.reversed()) {
			mock.close();
		}
	}

	@ParameterizedTest
	@MethodSource("createReactors")
	void anEngineThatCannotBePushedIsCleanedUp(AbstractReactor reactor, ReactorKeysEnum detailsKey, String typeKey,
			String type, Class<? extends IEngine> engineClass) {
		this.mocks.add(mockConstruction(engineClass));
		this.cluster.when(() -> ClusterUtil.pushEngine(anyString()))
				.thenThrow(new IllegalStateException("Cloud storage is not available"));

		assertFails("Cloud storage is not available", reactor, detailsKey, Map.of(typeKey, type));

		verifyCleanUp(engineClass);
	}

	@Test
	void aVirtualEnvironmentThatCannotBeBuiltIsAnErrorAndIsCleanedUp() {
		this.mocks.add(mockConstruction(PythonVenvEngine.class, (venv,
				context) -> doThrow(new IllegalStateException("No such package")).when(venv).createVirtualEnv()));

		assertFails("No such package", new CreateVenvEngineReactor(), ReactorKeysEnum.VENV_DETAILS,
				Map.of(IVenvEngine.VENV_TYPE, "PYTHON"));

		verifyCleanUp(PythonVenvEngine.class);
	}

	private void verifyCleanUp(Class<? extends IEngine> engineClass) {
		this.uploads.verify(() -> UploadUtilities.cleanUpCreateNewError(eq(this.user), any(engineClass), anyString(),
				any(), any(), any()));
	}

	private <T> MockedStatic<T> keep(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}

	/**
	 * Runs a create reactor that reports its failure by throwing or as its result.
	 */
	private void assertFails(String reason, AbstractReactor reactor, ReactorKeysEnum detailsKey,
			Map<String, Object> details) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(this.user);
		reactor.setInsight(insight);
		reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.CATALOG_NAME.getKey())
				.add(new NounMetadata("Test engine", PixelDataType.CONST_STRING));
		// the reactors add settings of their own to the details
		reactor.getNounStore().makeGenRowStruct(detailsKey.getKey())
				.add(new NounMetadata(new HashMap<>(details), PixelDataType.MAP));

		String message;
		try {
			NounMetadata result = reactor.execute();
			assertTrue(result.getOpType().contains(PixelOperationType.ERROR));
			message = (String) result.getValue();
		} catch (IllegalArgumentException e) {
			message = e.getMessage();
		}
		assertTrue(message.contains(reason), message);
	}
}
