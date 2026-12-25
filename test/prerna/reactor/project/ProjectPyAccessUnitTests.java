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
package prerna.reactor.project;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.codeexec.LoadPyFromFileProjectPyReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

/** What people who can only view a project may run in its python process. */
class ProjectPyAccessUnitTests {

	private static final String PROJECT_ID = "projectPyAccessUnitTests";

	private final User user = mock(User.class);
	private final PyTranslator translator = mock(PyTranslator.class);
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<Utility> utility;
	private MockedStatic<PyUtils> python;

	@BeforeEach
	void aProjectTheUserCanView() {
		security = mockStatic(SecurityProjectUtils.class);
		security.when(() -> SecurityProjectUtils.userCanViewProject(user, PROJECT_ID)).thenReturn(true);
		python = mockStatic(PyUtils.class, CALLS_REAL_METHODS);
		python.when(PyUtils::pyEnabled).thenReturn(true);
		IProject project = mock(IProject.class);
		when(project.getProjectPyTranslator()).thenReturn(translator);
		utility = mockStatic(Utility.class);
		utility.when(() -> Utility.getProject(PROJECT_ID)).thenReturn(project);
	}

	@AfterEach
	void closeMocks() {
		utility.close();
		python.close();
		security.close();
	}

	@Test
	void runningCodeTakesEditAccess() {
		String encoded = Base64.getEncoder().encodeToString("1+1".getBytes(StandardCharsets.UTF_8));
		for (boolean base64 : new boolean[] { false, true }) {
			assertThrows(IllegalArgumentException.class, () -> projectPy(base64, encoded).execute());
		}
		verify(translator, never()).runScript(anyString());

		security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID)).thenReturn(true);
		for (boolean base64 : new boolean[] { false, true }) {
			assertDoesNotThrow(() -> projectPy(base64, encoded).execute());
		}
	}

	@Test
	void aFilePathNeverAddsCode() {
		String path = "/app/py/a', search=print('ran')) #.py";
		AbstractReactor reactor = with(new LoadPyFromFileProjectPyReactor(), ReactorKeysEnum.FILE_PATH, path);
		add(reactor, ReactorKeysEnum.ALIAS, "helpers");
		add(reactor, ReactorKeysEnum.SPACE, PROJECT_ID);
		try (MockedStatic<UploadInputUtility> upload = mockStatic(UploadInputUtility.class);
				MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class)) {
			upload.when(() -> UploadInputUtility.getFilePath(any(NounStore.class), any(Insight.class)))
					.thenReturn(path);
			assets.when(() -> AssetUtility.getProjectAssetsFolder(PROJECT_ID)).thenReturn("/app");
			reactor.execute();
		}
		ArgumentCaptor<String> script = ArgumentCaptor.forClass(String.class);
		verify(translator).runScript(script.capture());
		assertEquals("helpers = smssutil.load_module_from_file(module_name='helpers', "
				+ "file_path='/app/py/a\\', search=print(\\'ran\\')) #.py', search='/app/py')", script.getValue());
	}

	private AbstractReactor projectPy(boolean base64, String encoded) {
		AbstractReactor reactor = with(base64 ? new ProjectPyBase64Reactor() : new ProjectPyReactor(),
				ReactorKeysEnum.CODE, base64 ? encoded : "1+1");
		add(reactor, ReactorKeysEnum.PROJECT, PROJECT_ID);
		return reactor;
	}

	private AbstractReactor with(AbstractReactor reactor, ReactorKeysEnum key, String value) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		reactor.setInsight(insight);
		reactor.setNounStore(new NounStore("all"));
		add(reactor, key, value);
		return reactor;
	}

	private static void add(AbstractReactor reactor, ReactorKeysEnum key, String value) {
		GenRowStruct values = new GenRowStruct();
		values.add(new NounMetadata(value, PixelDataType.CONST_STRING));
		reactor.getNounStore().addNoun(key.getKey(), values);
	}
}
