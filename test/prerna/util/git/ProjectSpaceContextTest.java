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
package prerna.util.git;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.eclipse.jgit.api.Git;
import org.json.JSONObject;
import org.jsoup.Jsoup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import com.sun.net.httpserver.HttpServer;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectPortalsHelper;
import prerna.reactor.project.BuildAndPublishAppReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/** An app opened, previewed and built on a branch that is not its default. */
class ProjectSpaceContextTest {

	private static final String BRANCH = "p1::feature/look";

	@TempDir
	Path temp;

	private File main;
	private boolean canEdit = true;
	private String buildService;
	private MockedStatic<Utility> utility;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<ClusterUtil> cluster;

	@BeforeEach
	void setUp() throws Exception {
		this.main = this.temp.resolve("app_root/version").toFile();
		Git.init().setDirectory(this.main).setInitialBranch("main").call().close();
		write(this.main, "assets/portals/index.html", "<html><head></head><body>live</body></html>");
		write(this.main, "assets/portals/old.js", "old");
		write(this.main, "assets/client/main.js", "source");
		try (Git git = Git.open(this.main)) {
			git.add().addFilepattern(".").call();
			git.commit().setMessage("first").setAuthor("a", "a@example.com").setSign(false).call();
		}
		GitBranchWorkspace.createBranch(this.main, "feature/look", "HEAD");

		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn("p1");
		when(project.getProjectName()).thenReturn("app");
		when(project.getEngineName()).thenReturn("app");
		this.utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		this.utility.when(() -> Utility.getProject("p1")).thenReturn(project);
		this.utility.when(() -> Utility.getDIHelperProperty(anyString())).thenReturn(null);
		this.utility.when(() -> Utility.getDIHelperProperty(BuildAndPublishAppReactor.NODE_SERVER_ENDPOINT))
				.thenAnswer(call -> this.buildService);
		this.utility.when(Utility::getApplicationRouteAndContextPath).thenReturn("/Monolith");
		this.utility.when(Utility::getApplicationOptionalRoutePath).thenReturn("");
		this.utility.when(Utility::getFEWebAppName).thenReturn("SemossWeb");
		this.assets = mockStatic(AssetUtility.class);
		this.assets.when(() -> AssetUtility.getProjectAppRootFolder("app", "p1"))
				.thenReturn(this.temp.resolve("app_root").toString());
		this.assets.when(() -> AssetUtility.getProjectVersionFolder("app", "p1")).thenReturn(this.main.toString());
		this.security = mockStatic(SecurityProjectUtils.class);
		this.security.when(() -> SecurityProjectUtils.userCanViewProject(any(), anyString())).thenReturn(true);
		this.security.when(() -> SecurityProjectUtils.userCanEditProject(any(), anyString()))
				.thenAnswer(call -> this.canEdit);
		this.security.when(() -> SecurityProjectUtils.getProjectAliasForId("p1")).thenReturn("app");
		this.cluster = mockStatic(ClusterUtil.class);
	}

	@AfterEach
	void tearDown() {
		this.cluster.close();
		this.security.close();
		this.assets.close();
		this.utility.close();
		ThreadStore.remove();
	}

	@Test
	void anInsightKeepsThePlainProjectIdAndReadsTheBranchFolder() {
		Insight insight = new Insight();

		assertTrue(insight.setContext(BRANCH));

		assertEquals("p1", insight.getContextProjectId());
		assertEquals("feature/look", insight.getContextProjectBranch());
		assertTrue(insight.getContextAssetsFolder().contains("/branches/feature_look-"));

		assertTrue(insight.setContext("p1"));
		assertNull(insight.getContextProjectBranch());
	}

	@Test
	void aViewerCannotOpenABranch() {
		this.canEdit = false;
		Insight insight = new Insight();

		assertFalse(insight.setContext(BRANCH));
		assertNull(insight.getContextProjectId());
		assertTrue(insight.setContext("p1"));
	}

	@Test
	void aBranchThatDoesNotExistLeavesTheContextAsItWas() {
		Insight insight = new Insight();
		insight.setContext("p1");

		assertThrows(IllegalArgumentException.class, () -> insight.setContext("p1::nope"));

		assertEquals("p1", insight.getContextProjectId());
		assertNull(insight.getContextProjectBranch());
	}

	@Test
	void aCallPinnedToAProjectDoesNotSeeTheInsightsBranch() {
		Insight insight = new Insight();
		insight.setContext(BRANCH);

		ThreadStore.setContextProjectIdOverride("p2");
		assertNull(insight.getContextProjectBranch());
		ThreadStore.clearContextProjectOverride();
		assertEquals("feature/look", insight.getContextProjectBranch());
	}

	@Test
	void aPreviewNamesTheBranchAndLeavesTheFileAlone() throws Exception {
		File page = new File(this.main, "assets/portals/index.html");
		String before = Files.readString(page.toPath());
		String branch = "a\"</script><b>";

		String html = ProjectPortalsHelper.previewIndexHtml(page, new ProjectSpace("p1", branch));

		JSONObject env = new JSONObject(Jsoup.parse(html).getElementById("semoss-env").data());
		assertEquals("p1::" + branch, env.getString("APP"));
		assertEquals("/Monolith", env.getString("MODULE"));
		assertEquals(before, Files.readString(page.toPath()));
	}

	@Test
	void buildingABranchCommitsItsPagesAndPublishesNothing() throws Exception {
		HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/build", exchange -> {
			byte[] sent = exchange.getRequestBody().readAllBytes();
			assertTrue(sent.length > 0);
			byte[] zip = zip("portals/index.html", "<html><head></head><body>built</body></html>");
			exchange.sendResponseHeaders(200, zip.length);
			exchange.getResponseBody().write(zip);
			exchange.close();
		});
		server.start();
		this.buildService = "http://localhost:" + server.getAddress().getPort();
		try (MockedStatic<ProjectPortalsHelper> portals = mockStatic(ProjectPortalsHelper.class)) {
			NounMetadata result = build();

			assertTrue(result.getOpType().contains(PixelOperationType.SUCCESS), String.valueOf(result.getValue()));
			portals.verifyNoInteractions();
		} finally {
			server.stop(0);
		}

		assertTrue(Files.readString(this.main.toPath().resolve("assets/portals/index.html")).contains("live"));
		ProjectSpace space = ProjectSpace.parse(BRANCH);
		File branchFolder = new File(space.versionFolder());
		assertFalse(GitBranchWorkspace.hasUncommittedChanges(branchFolder));
		assertFalse(new File(branchFolder, "assets/portals/old.js").exists());
		try (Git git = Git.open(this.main)) {
			assertEquals("build: app pages",
					git.log().add(git.getRepository().resolve("feature/look")).setMaxCount(1).call().iterator().next()
							.getFullMessage());
		}
	}

	private static NounMetadata build() {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId("u1");
		token.setUsername("u1");
		token.setEmail("u1@example.com");
		User user = new User();
		user.setAccessToken(token);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		BuildAndPublishAppReactor reactor = new BuildAndPublishAppReactor();
		reactor.setInsight(insight);
		NounStore nouns = new NounStore("BuildAndPublishApp");
		nouns.makeGenRowStruct("project").add(BRANCH, PixelDataType.CONST_STRING);
		reactor.setNounStore(nouns);
		return reactor.execute();
	}

	private static byte[] zip(String name, String content) throws java.io.IOException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		try (ZipOutputStream zip = new ZipOutputStream(bytes)) {
			zip.putNextEntry(new ZipEntry(name));
			zip.write(content.getBytes(StandardCharsets.UTF_8));
			zip.closeEntry();
		}
		return bytes.toByteArray();
	}

	private static void write(File folder, String path, String content) throws Exception {
		Path file = folder.toPath().resolve(path);
		Files.createDirectories(file.getParent());
		Files.writeString(file, content);
	}
}
