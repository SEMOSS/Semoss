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
package prerna.reactor.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.eclipse.jgit.api.Git;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.WorkTwinUpdates;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.reactor.agent.runtime.AgentFilesIndex;
import prerna.sablecc2.om.NounStore;
import prerna.util.EngineUtility;
import prerna.util.Utility;

class WorkDeleteTwinFileReactorUnitTests {

	private static final String PATH = "agent:/files/Travel plan.pdf";
	private final User user = mock(User.class);

	private Object delete(String project, String... paths) {
		WorkDeleteTwinFileReactor reactor = new WorkDeleteTwinFileReactor() {
			@Override
			protected User getUser() {
				return user;
			}
		};
		NounStore store = new NounStore("delete-twin-file");
		if (project != null) {
			store.makeGenRowStruct("project").addLiteral(project);
		}
		for (String path : paths) {
			store.makeGenRowStruct("path").addLiteral(path);
		}
		reactor.setNounStore(store);
		return reactor.execute().getValue();
	}

	@Test
	void requiresOneProjectAndOneFile() {
		try (var security = mockStatic(SecurityProjectUtils.class)) {
			assertThrows(IllegalArgumentException.class, () -> delete(null, PATH));
			assertThrows(IllegalArgumentException.class, () -> delete(" ", PATH));
			assertThrows(IllegalArgumentException.class, () -> delete("t1"));
			assertThrows(IllegalArgumentException.class, () -> delete("t1", " "));
			assertThrows(IllegalArgumentException.class, () -> delete("t1", PATH, "agent:/files/Other.pdf"));
			security.verifyNoInteractions();
		}
	}

	@Test
	void onlyTheCreatorWithEditAccessCanDeleteFilesInTheSpecifiedPersona() {
		try (var security = mockStatic(SecurityProjectUtils.class);
				var utility = mockStatic(Utility.class)) {
			security.when(() -> SecurityProjectUtils.isProjectCreator(user, "plain")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.userCanEditProject(user, "plain")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.isDigitalTwin("other")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.userCanEditProject(user, "other")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.isDigitalTwin("read-only")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.isProjectCreator(user, "read-only")).thenReturn(true);
			for (String project : List.of("plain", "other", "read-only")) {
				assertThrows(IllegalArgumentException.class, () -> delete(project, PATH));
			}
			utility.verifyNoInteractions();
		}
	}

	@Test
	void removesOnlyTheChosenCopyAndItsMetadataWithoutAChat(@TempDir Path folder) throws Exception {
		Path version = Files.createDirectories(folder.resolve("project/app_root/version"));
		Path assets = Files.createDirectories(version.resolve("assets"));
		Path shared = Files.createDirectories(assets.resolve("public"));
		Path original = Files.writeString(folder.resolve("Travel plan.pdf"), "original");
		Path copy = Files.copy(original, Files.createDirectories(shared.resolve("files")).resolve("Travel plan.pdf"));
		Path other = Files.copy(original, Files.createDirectories(shared.resolve("archive")).resolve("Travel plan.pdf"));
		Path profile = Files.writeString(shared.resolve("About me.md"), "owner note");
		Path sources = Files.writeString(assets.resolve("twin-sources.json"), new JSONObject(Map.of(
				"public/files/Travel plan.pdf", "first", "drive:first", "drive-a",
				"public/archive/Travel plan.pdf", "second", "drive:second", "drive-b")).toString());
		var entry = new AgentFilesIndex.Entry("trip", Files.size(original));
		Files.writeString(shared.resolve(AgentFilesIndex.FILE_NAME), AgentFilesIndex.toJson(
				Map.of("files/Travel plan.pdf", entry, "archive/Travel plan.pdf", entry)));

		IProject project = mock(IProject.class);
		when(project.getEngineId()).thenReturn("t1");
		when(project.getEngineName()).thenReturn("Twin");
		AccessToken login = mock(AccessToken.class);
		when(user.getAccessToken(user.getPrimaryLogin())).thenReturn(login);
		when(login.getResolvedUsername()).thenReturn("Owner");
		when(login.getEmail()).thenReturn("owner@example.test");
		try (Git git = Git.init().setDirectory(version.toFile()).call();
				var security = mockStatic(SecurityProjectUtils.class);
				var utility = mockStatic(Utility.class);
				var engines = mockStatic(EngineUtility.class);
				var cluster = mockStatic(ClusterUtil.class);
				var updates = mockStatic(WorkTwinUpdates.class)) {
			git.add().addFilepattern("assets").call();
			git.commit().setMessage("Initial copies").setAuthor("Owner", "owner@example.test").call();
			security.when(() -> SecurityProjectUtils.isDigitalTwin("t1")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.isProjectCreator(user, "t1")).thenReturn(true);
			security.when(() -> SecurityProjectUtils.userCanEditProject(user, "t1")).thenReturn(true);
			utility.when(() -> Utility.getProject("t1")).thenReturn(project);
			utility.when(() -> Utility.normalizePath(version.toString())).thenCallRealMethod();
			engines.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT, "t1", "Twin"))
					.thenReturn(assets.toString());
			engines.when(() -> EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT, "t1", "Twin"))
					.thenReturn(version.toString());

			for (String path : List.of("agent:/", "agent:/files", "agent:/../twin-sources.json", "agent:/About me.md",
					"agent:/" + AgentFilesIndex.FILE_NAME, "files/Travel plan.pdf")) {
				assertThrows(IllegalArgumentException.class, () -> delete("t1", path), path);
			}
			cluster.verifyNoInteractions();
			updates.verifyNoInteractions();
			assertEquals(Map.of("file", PATH), delete("t1", PATH));
			cluster.verify(() -> ClusterUtil.pushProjectFolder(project, assets.toString()));
			assertTrue(git.status().call().isClean());
		}
		assertFalse(Files.exists(copy));
		assertEquals("original", Files.readString(original));
		assertEquals("original", Files.readString(other));
		assertEquals("owner note", Files.readString(profile));
		assertEquals(Map.of("archive/Travel plan.pdf", entry), AgentFilesIndex.read(shared));
		assertEquals(Map.of("public/archive/Travel plan.pdf", "second", "drive:second", "drive-b"),
				new JSONObject(Files.readString(sources)).toMap());
	}
}
