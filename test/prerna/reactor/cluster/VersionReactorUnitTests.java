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
package prerna.reactor.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.om.Insight;
import prerna.reactor.cluster.VersionReactor.BuildInfo;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class VersionReactorUnitTests {

	private static final String SEMOSS_BUILD_FILE = "META-INF/semoss/semoss/build.properties";
	private static final String MONOLITH_BUILD_FILE = "META-INF/semoss/monolith/build.properties";
	private static final String COMMIT = "0123456789abcdef0123456789abcdef01234567";

	@TempDir
	Path classpathRoot;

	@Test
	void readsTheSemossBuildFileBeforeMonolith() throws IOException {
		writeBuildFile(SEMOSS_BUILD_FILE, """
				version=6.1.0-SNAPSHOT
				build.date=2026-12-14 03:34:20 UTC
				build.commit=%s
				""".formatted(COMMIT));
		writeBuildFile(MONOLITH_BUILD_FILE, "version=0.0.1-SNAPSHOT\n");

		BuildInfo buildInfo = readBuildFile();

		assertEquals(Map.of(VersionReactor.VERSION_KEY, "6.1.0-SNAPSHOT", VersionReactor.DATETIME_KEY,
				"2026-12-14 03:34:20 UTC"), buildInfo.versionMap());
		assertEquals(COMMIT, buildInfo.commit());
	}

	@Test
	void readsTheMonolithBuildFileWhenSemossHasNone() throws IOException {
		writeBuildFile(MONOLITH_BUILD_FILE, """
				version=0.0.1-SNAPSHOT
				build.date=2026-12-14 03:40:00 UTC
				build.commit=unknown
				""");

		BuildInfo buildInfo = readBuildFile();

		assertEquals("0.0.1-SNAPSHOT", buildInfo.versionMap().get(VersionReactor.VERSION_KEY));
		assertEquals("2026-12-14 03:40:00 UTC", buildInfo.versionMap().get(VersionReactor.DATETIME_KEY));
		assertEquals("unknown", buildInfo.commit());
	}

	@Test
	void keepsTheCommitOutOfTheVersionMap() throws IOException {
		writeBuildFile(SEMOSS_BUILD_FILE, "version=6.1.0-SNAPSHOT\nbuild.commit=" + COMMIT + "\n");

		BuildInfo buildInfo = readBuildFile();

		assertFalse(buildInfo.versionMap().containsKey(VersionReactor.COMMIT_KEY));
		assertFalse(buildInfo.versionMap().containsValue(COMMIT));
	}

	@Test
	void leavesOutValuesTheBuildFileDoesNotRecord() throws IOException {
		writeBuildFile(SEMOSS_BUILD_FILE, """
				version=6.1.0-SNAPSHOT
				build.commit=
				""");

		BuildInfo buildInfo = readBuildFile();

		assertEquals(Map.of(VersionReactor.VERSION_KEY, "6.1.0-SNAPSHOT"), buildInfo.versionMap());
		assertNull(buildInfo.commit());
	}

	@Test
	void knowsNothingWithoutABuildFile() throws IOException {
		assertSame(BuildInfo.NONE, readBuildFile());
		assertTrue(BuildInfo.NONE.versionMap().isEmpty());
		assertNull(BuildInfo.NONE.commit());
	}

	@Test
	void givesAdminsTheCommit() {
		Map<?, ?> result = executeAs(true, COMMIT);

		assertEquals("6.1.0-SNAPSHOT", result.get(VersionReactor.VERSION_KEY));
		assertEquals("2026-12-14 03:34:20 UTC", result.get(VersionReactor.DATETIME_KEY));
		assertEquals(COMMIT, result.get(VersionReactor.COMMIT_KEY));
	}

	@Test
	void keepsTheCommitFromUsersWhoAreNotAdmins() {
		Map<?, ?> result = executeAs(false, COMMIT);

		assertEquals("6.1.0-SNAPSHOT", result.get(VersionReactor.VERSION_KEY));
		assertEquals("2026-12-14 03:34:20 UTC", result.get(VersionReactor.DATETIME_KEY));
		assertFalse(result.containsKey(VersionReactor.COMMIT_KEY));
	}

	@Test
	void givesAdminsTheVersionWhenNoCommitIsRecorded() {
		Map<?, ?> result = executeAs(true, null);

		assertEquals("6.1.0-SNAPSHOT", result.get(VersionReactor.VERSION_KEY));
		assertEquals("2026-12-14 03:34:20 UTC", result.get(VersionReactor.DATETIME_KEY));
		assertFalse(result.containsKey(VersionReactor.COMMIT_KEY));
	}

	@Test
	void describesItself() {
		assertNotNull(new VersionReactor().getReactorDefinition().getDescription());
	}

	/**
	 * Runs the reactor with a build that recorded a version, a build date and the
	 * given commit (null for none), for an admin or a user who is not one.
	 */
	private Map<?, ?> executeAs(boolean admin, String commit) {
		User user = mock(User.class);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		VersionReactor reactor = new VersionReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(new NounStore("all"));

		try (MockedStatic<VersionReactor> versions = Mockito.mockStatic(VersionReactor.class);
				MockedStatic<SecurityAdminUtils> admins = Mockito.mockStatic(SecurityAdminUtils.class)) {
			versions.when(() -> VersionReactor.getVersionMap(false)).thenReturn(Map.of(VersionReactor.VERSION_KEY,
					"6.1.0-SNAPSHOT", VersionReactor.DATETIME_KEY, "2026-12-14 03:34:20 UTC"));
			versions.when(VersionReactor::getBuildCommit).thenReturn(commit);
			admins.when(() -> SecurityAdminUtils.getInstance(user))
					.thenReturn(admin ? mock(SecurityAdminUtils.class) : null);

			NounMetadata result = reactor.execute();
			return (Map<?, ?>) result.getValue();
		}
	}

	private void writeBuildFile(String path, String content) throws IOException {
		Path file = classpathRoot.resolve(path);
		Files.createDirectories(file.getParent());
		Files.writeString(file, content, StandardCharsets.ISO_8859_1);
	}

	/**
	 * Reads through a class loader that sees only the temporary folder, so the
	 * build files of the build running the tests are never found.
	 */
	private BuildInfo readBuildFile() throws IOException {
		try (URLClassLoader loader = new URLClassLoader(new URL[] { classpathRoot.toUri().toURL() }, null)) {
			return VersionReactor.readBuildFile(loader);
		}
	}
}
