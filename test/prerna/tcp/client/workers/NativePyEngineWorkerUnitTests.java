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
package prerna.tcp.client.workers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.ClientProcessWrapper;
import prerna.om.Insight;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.tcp.PayloadStruct;
import prerna.util.Utility;

class NativePyEngineWorkerUnitTests {

	@TempDir
	Path jail;
	@TempDir
	Path insightFolder;

	/** Runs a query for a process, and gives back the path the process is told to open. */
	private String resultPath(ClientProcessWrapper process) throws Exception {
		PayloadStruct ps = new PayloadStruct();
		ps.objId = "db";
		ps.engineType = "DATABASE";
		ps.methodName = "execQuery";
		ps.payload = new Object[] { "select 1" };
		Insight insight = mock(Insight.class);
		when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
		WrapperManager wrappers = mock(WrapperManager.class);
		when(wrappers.getRawWrapper(any(), anyString())).thenReturn(mock(IRawSelectWrapper.class));
		IDatabaseEngine database = mock(IDatabaseEngine.class);
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<WrapperManager> manager = mockStatic(WrapperManager.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class,
						call -> switch (call.getMethod().getName()) {
						case "getDatabase" -> database;
						case "writeResultToJson" ->
							Files.writeString(Path.of(call.<String>getArgument(0)), "[]").toFile();
						default -> call.callRealMethod();
						})) {
			security.when(() -> SecurityEngineUtils.userCanViewEngine(any(), anyString())).thenReturn(true);
			manager.when(WrapperManager::getInstance).thenReturn(wrappers);
			NativePyEngineWorker worker = new NativePyEngineWorker(mock(User.class), ps, insight);
			worker.setSandbox(process);
			worker.run();
			assertNull(worker.getOutput().ex);
			return (String) worker.getOutput().payload[0];
		}
	}

	private static int count(Path folder) throws Exception {
		try (var files = Files.list(folder)) {
			return (int) files.count();
		}
	}

	@Test
	void anEngineInFakechrootGetsItsResultInItsJail() throws Exception {
		Files.createDirectory(jail.resolve("tmp"));
		ClientProcessWrapper process = mock(ClientProcessWrapper.class);
		when(process.fakechrootEngineRoot()).thenReturn(jail);

		String path = resultPath(process);

		assertTrue(path.startsWith("/tmp/"), path);
		assertTrue(Files.exists(jail.resolve(path.substring(1))));
		assertEquals(0, count(insightFolder));
	}

	@Test
	void anyOtherLocalProcessGetsItsResultInTheInsightFolder() throws Exception {
		String path = resultPath(new ClientProcessWrapper());

		assertEquals(insightFolder, Path.of(path).getParent());
		assertTrue(Files.exists(Path.of(path)));
	}
}
