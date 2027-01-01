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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.sandbox.NonoWorkspace;
import prerna.util.sandbox.SandboxInjector;
import prerna.util.sandbox.SandboxTransporter;

/**
 * How a project reaches a user's chroot. A user who can edit the project works
 * on the project's own folder through a symlink. Any other user gets a copy
 * that nobody can write to. The main JVM compiles and loads custom reactors
 * and serves portals from the project's own folder, so the copy leaves those
 * folders out.
 */
class SymlinkHelperUnitTests {

	private static final String PROJECT_ID = "1234-abcd";

	@TempDir
	Path folder;

	@ParameterizedTest
	@ValueSource(strings = { "assets/java", "assets/classes", "assets/portals", ".git" })
	void aReadOnlyCopyLeavesOutTheReactorSourceTheClassesThePortalsAndTheGitFolder(String leftOut)
			throws IOException {
		Path appRoot = this.folder.resolve("app_root");
		write(appRoot.resolve("version/assets/kept.txt"));
		write(appRoot.resolve("version/" + leftOut + "/top.txt"));
		write(appRoot.resolve("version/" + leftOut + "/nested/deep/inner.txt"));
		Path target = this.folder.resolve("chroot/app_root");

		SymlinkHelper.copyProjectForReadOnlyUser(appRoot, target);

		assertTrue(Files.isRegularFile(target.resolve("version/assets/kept.txt")));
		assertFalse(Files.exists(target.resolve("version/" + leftOut)));
	}

	@Test
	void aReadOnlyCopyKeepsEveryOtherFileOfTheProject() throws IOException {
		Path appRoot = this.folder.resolve("app_root");
		write(appRoot.resolve("version/assets/py/script.py"));
		write(appRoot.resolve("version/assets/mcp/tools.json"));
		write(appRoot.resolve("version/assets/public/logo.txt"));
		write(appRoot.resolve("version/assets/data.csv"));
		write(appRoot.resolve("version/insight-id/recipe.json"));
		write(appRoot.resolve("version/.gitignore"));
		Files.createDirectories(appRoot.resolve("version/assets/empty"));
		Path target = this.folder.resolve("chroot/app_root");

		SymlinkHelper.copyProjectForReadOnlyUser(appRoot, target);

		for (String kept : new String[] { "version/assets/py/script.py", "version/assets/mcp/tools.json",
				"version/assets/public/logo.txt", "version/assets/data.csv", "version/insight-id/recipe.json",
				"version/.gitignore" }) {
			assertArrayEquals(Files.readAllBytes(appRoot.resolve(kept)), Files.readAllBytes(target.resolve(kept)),
					kept);
		}
		assertTrue(Files.isDirectory(target.resolve("version/assets/empty")));
	}

	@ParameterizedTest
	@ValueSource(strings = { "version/assets/py/java/helper.py", "version/assets/py/classes/model.py",
			"version/assets/data/portals/index.html", "version/java/notes.txt", "version/insight-id/classes/a.txt",
			"portals/readme.txt", "version/assets/py/.git/config", ".git/config" })
	void aFolderOfTheSameNameSomewhereElseIsStillCopied(String sameNameElsewhere) throws IOException {
		Path appRoot = this.folder.resolve("app_root");
		write(appRoot.resolve(sameNameElsewhere));
		Path target = this.folder.resolve("chroot/app_root");

		SymlinkHelper.copyProjectForReadOnlyUser(appRoot, target);

		assertTrue(Files.isRegularFile(target.resolve(sameNameElsewhere)));
	}

	@Test
	void aFileNamedLikeOneOfTheFoldersIsStillCopied() throws IOException {
		Path appRoot = this.folder.resolve("app_root");
		write(appRoot.resolve("version/assets/java.md"));
		write(appRoot.resolve("version/assets/classes.txt"));
		Path target = this.folder.resolve("chroot/app_root");

		SymlinkHelper.copyProjectForReadOnlyUser(appRoot, target);

		assertTrue(Files.isRegularFile(target.resolve("version/assets/java.md")));
		assertTrue(Files.isRegularFile(target.resolve("version/assets/classes.txt")));
	}

	@Test
	void nothingIsCopiedForAProjectWithNoAppRoot() throws IOException {
		Path target = this.folder.resolve("chroot/app_root");

		SymlinkHelper.copyProjectForReadOnlyUser(this.folder.resolve("missing"), target);

		assertFalse(Files.exists(target));
	}

	@Test
	void nobodyCanWriteToAViewersCopy() throws IOException {
		Path appRoot = project();
		Path copy = this.folder.resolve("chroot/app_root");

		SymlinkHelper.copyForViewer(appRoot, copy);

		Path script = copy.resolve("version/assets/py/script.py");
		for (Path part : new Path[] { copy, copy.resolve("version/assets"), script }) {
			assertHasNoWritePermission(part, part.toString());
			assertTrue(Files.getPosixFilePermissions(part).contains(PosixFilePermission.OTHERS_READ), part.toString());
		}
		assertWritingIsRefused(script, script.toString());
		assertFalse(Files.exists(copy.resolve("version/assets/java")));
		SymlinkHelper.makeWritable(copy);
	}

	/**
	 * Checks that the permissions of a copied file or folder let nobody write to
	 * it, not even its owner.
	 */
	private static void assertHasNoWritePermission(Path part, String message) throws IOException {
		Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(part);
		assertFalse(permissions.contains(PosixFilePermission.OWNER_WRITE), message);
		assertFalse(permissions.contains(PosixFilePermission.GROUP_WRITE), message);
		assertFalse(permissions.contains(PosixFilePermission.OTHERS_WRITE), message);
	}

	/**
	 * Checks that writing to a copied file fails. Root can write to a file whatever
	 * its permissions are, so there is nothing to check when root runs the tests,
	 * as in a container.
	 */
	private static void assertWritingIsRefused(Path file, String message) throws IOException {
		// the owner of the copy is the user who runs the tests
		boolean root = Integer.valueOf(0).equals(Files.getAttribute(file, "unix:uid"));
		if (!root) {
			assertThrows(AccessDeniedException.class, () -> Files.writeString(file, "tampered"), message);
		}
	}

	@Test
	void aViewersCopyIsMadeAgainInTheSameFolder() throws IOException {
		Path appRoot = project();
		Path copy = this.folder.resolve("chroot/app_root");
		SymlinkHelper.copyForViewer(appRoot, copy);
		Object folderBefore = Files.readAttributes(copy, BasicFileAttributes.class).fileKey();

		Files.delete(appRoot.resolve("version/assets/py/script.py"));
		write(appRoot.resolve("version/assets/py/added.py"));
		SymlinkHelper.copyForViewer(appRoot, copy);

		assertFalse(Files.exists(copy.resolve("version/assets/py/script.py")));
		assertTrue(Files.isRegularFile(copy.resolve("version/assets/py/added.py")));
		assertEquals(folderBefore,
				Files.readAttributes(copy, BasicFileAttributes.class).fileKey());
		SymlinkHelper.makeWritable(copy);
	}

	@Test
	void someoneWhoWasAnEditorGetsACopyInPlaceOfTheLink() throws IOException {
		Path appRoot = project();
		Path inChroot = this.folder.resolve("chroot/app_root");
		Files.createDirectories(inChroot.getParent());
		Files.createSymbolicLink(inChroot, appRoot);

		SymlinkHelper.copyForViewer(appRoot, inChroot);

		assertFalse(Files.isSymbolicLink(inChroot));
		assertTrue(Files.isDirectory(inChroot, LinkOption.NOFOLLOW_LINKS));
		assertTrue(Files.isRegularFile(inChroot.resolve("version/assets/py/script.py")));
		assertFalse(Files.exists(inChroot.resolve("version/assets/java")));
		assertTrue(Files.isRegularFile(appRoot.resolve("version/assets/java/Reactor.java")));
		SymlinkHelper.makeWritable(inChroot);
	}

	@Test
	void someoneWhoBecomesAnEditorLosesTheCopySoTheProjectCanBeLinked() throws IOException {
		Path appRoot = project();
		Path inChroot = this.folder.resolve("chroot/app_root");
		SymlinkHelper.copyForViewer(appRoot, inChroot);

		SymlinkHelper.removeCopy(inChroot);

		assertFalse(Files.exists(inChroot, LinkOption.NOFOLLOW_LINKS));
		assertTrue(Files.isRegularFile(appRoot.resolve("version/assets/py/script.py")));
	}

	@Test
	void removingACopyLeavesAnEditorsLinkAndTheProjectAlone() throws IOException {
		Path appRoot = project();
		Path inChroot = this.folder.resolve("chroot/app_root");
		Files.createDirectories(inChroot.getParent());
		Files.createSymbolicLink(inChroot, appRoot);

		SymlinkHelper.removeCopy(inChroot);

		assertTrue(Files.isSymbolicLink(inChroot));
		assertTrue(Files.isRegularFile(appRoot.resolve("version/assets/py/script.py")));
	}

	@Test
	void aChangedProjectIsToldFromTheOneThatWasCopied() throws IOException {
		Path appRoot = project();
		SymlinkHelper.ProjectFiles copied = SymlinkHelper.ProjectFiles.of(appRoot);
		assertEquals(copied, SymlinkHelper.ProjectFiles.of(appRoot));

		write(appRoot.resolve("version/assets/py/added.py"));
		SymlinkHelper.ProjectFiles withAFileAdded = SymlinkHelper.ProjectFiles.of(appRoot);
		assertNotEquals(copied, withAFileAdded);

		Path script = appRoot.resolve("version/assets/py/script.py");
		Files.setLastModifiedTime(script, FileTime.fromMillis(Files.getLastModifiedTime(script).toMillis() + 60_000));
		assertNotEquals(withAFileAdded, SymlinkHelper.ProjectFiles.of(appRoot));
	}

	@Test
	void aChangeToAFolderTheCopyLeavesOutDoesNotChangeTheCopy() throws IOException {
		Path appRoot = project();
		SymlinkHelper.ProjectFiles copied = SymlinkHelper.ProjectFiles.of(appRoot);

		write(appRoot.resolve("version/assets/java/Another.java"));
		write(appRoot.resolve("version/assets/classes/Another.class"));
		write(appRoot.resolve("version/assets/portals/index.html"));
		write(appRoot.resolve("version/.git/objects/ab/cdef"));

		assertEquals(copied, SymlinkHelper.ProjectFiles.of(appRoot));
	}

	@ParameterizedTest
	@ValueSource(strings = { "project/Orders__1234-abcd/app_root", "project/Orders__1234-abcd/app_root/version",
			"project/Orders__1234-abcd/app_root/version/assets/py",
			"project/Orders__1234-abcd/app_root/version/insight-id",
			"project/My__Orders__1234-abcd/app_root/version/assets" })
	void aFolderOfAProjectIsTracedToTheProject(String inProject) {
		Path base = this.folder.resolve("semosshome");

		SymlinkHelper.ProjectFolder project = SymlinkHelper.ProjectFolder.of(base.resolve(inProject), base);

		assertEquals("1234-abcd", project.projectId());
		assertTrue(project.appRoot().endsWith("app_root"));
		assertTrue(base.resolve(inProject).startsWith(project.appRoot()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "user/Asset__1234-abcd/app_root", "project/Orders__1234-abcd",
			"project/Orders__1234-abcd/other", "project", "InsightCache/abc", "project/NoId/app_root" })
	void aFolderOutsideAProjectsAppRootBelongsToNoProject(String elsewhere) {
		Path base = this.folder.resolve("semosshome");

		assertNull(SymlinkHelper.ProjectFolder.of(base.resolve(elsewhere), base));
	}

	@ParameterizedTest
	@ValueSource(strings = { "project/Orders__1234-abcd/branches/look-1", "project/Orders__1234-abcd/branches/look-1/version",
			"project/My__Orders__1234-abcd/branches/look-1/version/assets/py" })
	void aBranchFolderIsTracedToItsProject(String inBranch) {
		Path base = this.folder.resolve("semosshome");

		SymlinkHelper.ProjectFolder branch = SymlinkHelper.ProjectFolder.ofBranch(base.resolve(inBranch), base);

		assertEquals("1234-abcd", branch.projectId());
		assertTrue(branch.appRoot().endsWith("branches/look-1"));
		assertNull(SymlinkHelper.ProjectFolder.of(base.resolve(inBranch), base));
	}

	@ParameterizedTest
	@ValueSource(strings = { "project/Orders__1234-abcd/app_root/branches/look-1", "project/Orders__1234-abcd/branches",
			"user/Asset__1234-abcd/branches/look-1" })
	void aFolderOutsideABranchIsNotTakenForOne(String elsewhere) {
		Path base = this.folder.resolve("semosshome");

		assertNull(SymlinkHelper.ProjectFolder.ofBranch(base.resolve(elsewhere), base));
	}

	@Test
	void onlyAnEditorIsGivenABranchAndLosesItWithTheirRights() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path appRoot = project().toRealPath();
		Path branch = appRoot.resolveSibling("branches/look-1");
		write(branch.resolve("version/assets/py/script.py"));
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		Path inChroot = chroot.resolve(branch.toString().substring(1));
		User user = new User();
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR,
				Files.createDirectories(base.resolve("InsightCache")).toString());
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class);
				MockedStatic<AssetUtility> assets = Mockito.mockStatic(AssetUtility.class);
				MockedStatic<SecurityProjectUtils> security = Mockito.mockStatic(SecurityProjectUtils.class)) {
			assets.when(() -> AssetUtility.getProjectAppRootFolder(PROJECT_ID)).thenReturn(appRoot.toString());
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), user);

			assertFalse(helper.symlinkFolder(branch.resolve("version").toString()));
			helper.symlinkProject(user, PROJECT_ID);
			assertFalse(Files.exists(inChroot));

			security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID)).thenReturn(true);
			assertTrue(helper.symlinkFolder(branch.resolve("version/assets/py").toString()));
			assertTrue(Files.isSymbolicLink(inChroot));
			assertTrue(Files.isRegularFile(inChroot.resolve("version/assets/py/script.py")));

			security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID)).thenReturn(false);
			helper.symlinkProject(user, PROJECT_ID);
			assertFalse(Files.exists(inChroot, LinkOption.NOFOLLOW_LINKS));
			assertTrue(Files.isRegularFile(branch.resolve("version/assets/py/script.py")));
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void aChangeOfPermissionSwitchesBetweenTheCopyAndTheLink() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path appRoot = project();
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		Path inChroot = chroot.resolve(appRoot.toRealPath().toString().substring(1));
		User user = new User();
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR,
				Files.createDirectories(base.resolve("InsightCache")).toString());
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class);
				MockedStatic<AssetUtility> assets = Mockito.mockStatic(AssetUtility.class);
				MockedStatic<SecurityProjectUtils> security = Mockito.mockStatic(SecurityProjectUtils.class)) {
			assets.when(() -> AssetUtility.getProjectAppRootFolder(PROJECT_ID))
					.thenReturn(appRoot.toRealPath().toString());
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), user);

			security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID)).thenReturn(false);
			helper.symlinkProject(user, PROJECT_ID);
			assertTrue(Files.isDirectory(inChroot, LinkOption.NOFOLLOW_LINKS));
			assertFalse(Files.isSymbolicLink(inChroot));
			assertTrue(Files.isRegularFile(inChroot.resolve("version/assets/py/script.py")));
			assertFalse(Files.exists(inChroot.resolve("version/assets/java")));
			assertFalse(Files.exists(inChroot.resolve("version/.git")));

			security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID)).thenReturn(true);
			helper.symlinkProject(user, PROJECT_ID);
			assertTrue(Files.isSymbolicLink(inChroot));
			assertTrue(Files.isRegularFile(inChroot.resolve("version/assets/java/Reactor.java")));

			security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID)).thenReturn(false);
			helper.symlinkFolder(appRoot.toRealPath().resolve("version/assets/py").toString());
			assertFalse(Files.isSymbolicLink(inChroot));
			assertTrue(Files.isRegularFile(inChroot.resolve("version/assets/py/script.py")));
			assertFalse(Files.exists(inChroot.resolve("version/assets/java")));
			assertTrue(Files.isRegularFile(appRoot.resolve("version/assets/java/Reactor.java")));

			helper.removeChrootFolder();
			assertFalse(Files.exists(chroot));
			assertTrue(Files.isRegularFile(appRoot.resolve("version/assets/py/script.py")));
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void aProjectFolderThatCannotBePutInTheChrootIsLoggedAndSkipped() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path appRoot = project();
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		User user = new User();
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR,
				Files.createDirectories(base.resolve("InsightCache")).toString());
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class);
				MockedStatic<AssetUtility> assets = Mockito.mockStatic(AssetUtility.class);
				MockedStatic<SecurityProjectUtils> security = Mockito.mockStatic(SecurityProjectUtils.class)) {
			assets.when(() -> AssetUtility.getProjectAppRootFolder(PROJECT_ID))
					.thenReturn(appRoot.toRealPath().toString());
			security.when(() -> SecurityProjectUtils.userCanEditProject(user, PROJECT_ID))
					.thenThrow(new IllegalStateException("The security database could not be read"));
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), user);

			String pyFolder = appRoot.toRealPath().resolve("version/assets/py").toString();
			assertDoesNotThrow(() -> helper.symlinkFolder(pyFolder));
			assertThrows(IllegalStateException.class, () -> helper.symlinkProject(user, PROJECT_ID));
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void theInsightCacheEveryUserSharesIsNeverSentToAnOpenShellSandbox() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Path insightFolder = Files.createDirectories(cache.resolve("session-id/insight-id"));
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		settings.setProperty(Constants.SANDBOX_MODE, Constants.SANDBOX_MODE_OPENSHELL);
		DIHelper.getInstance().setCoreProp(settings);
		List<String> sent = new ArrayList<>();
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			helper.symlinkFolder(base.toString());
			helper.symlinkFolder(insightFolder.toString());
			// folders asked for before the sandbox exists are sent when it starts
			helper.setTransport(new SandboxTransporter() {
				@Override
				public boolean transport(String absPath) {
					return transport(absPath, false);
				}

				@Override
				public boolean transport(String absPath, boolean viewOnly) {
					return sent.add(absPath);
				}

				@Override
				public boolean close() {
					return true;
				}
			});

			assertFalse(sent.contains(cache.toString()), "the whole insight cache was sent");
			assertFalse(sent.contains(base.toString()), "a folder that holds the insight cache was sent");
			assertTrue(sent.contains(insightFolder.toString()), "a granted insight folder was not sent");
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void theSharedPythonFolderAndInsightCacheAreNeverMountedIntoANamespaceJail() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Path insightFolder = Files.createDirectories(cache.resolve("session-id/insight-id"));
		Path pyFolder = Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path pyInside = Files.createDirectories(pyFolder.resolve("genai_client"));
		Path roomFolder = Files.createDirectories(base.resolve("room/room-id"));
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		settings.setProperty(Constants.SANDBOX_MODE, "NAMESPACE");
		DIHelper.getInstance().setCoreProp(settings);
		List<String> mounted = new ArrayList<>();
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			// the helper asks for the python folder and the insight cache as it is made
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			helper.symlinkFolder(base.toString());
			helper.symlinkFolder(pyInside.toString());
			helper.symlinkFolder(insightFolder.toString());
			helper.symlinkFolder(roomFolder.toString());
			// folders asked for before the worker exists are mounted when it starts
			helper.setInjector(new SandboxInjector("unused") {
				@Override
				public boolean inject(String absPath, String sourcePath, boolean readWrite) {
					return mounted.add(absPath);
				}
			});

			assertFalse(mounted.contains(pyFolder.toString()), "the python folder was mounted");
			assertFalse(mounted.contains(pyInside.toString()), "a folder inside the python folder was mounted");
			assertFalse(mounted.contains(cache.toString()), "the whole insight cache was mounted");
			assertFalse(mounted.contains(base.toString()), "a folder that holds both was mounted");
			assertTrue(mounted.contains(insightFolder.toString()), "a granted insight folder was not mounted");
			assertTrue(mounted.contains(roomFolder.toString()), "a granted room folder was not mounted");
			// the chroot gets a read-only copy of py/, never a symlink to host py/
			Path chrootPy = chroot.resolve(pyFolder.toString().substring(1));
			assertFalse(Files.isSymbolicLink(chrootPy), "py/ must not be a symlink");
			assertTrue(Files.isDirectory(chrootPy, LinkOption.NOFOLLOW_LINKS), "py/ copy should exist");
			assertFalse(Files.getPosixFilePermissions(chrootPy).contains(PosixFilePermission.OWNER_WRITE),
					"py/ copy should be read-only");
			helper.removeChrootFolder();
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "OPENSHELL" })
	void theSharedPythonFolderIsNeverTransportedToNonoOrOpenShell(String mode) throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome-" + mode));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Path insightFolder = Files.createDirectories(cache.resolve("session-id/insight-id"));
		Path pyFolder = Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path pyInside = Files.createDirectories(pyFolder.resolve("genai_client"));
		write(pyFolder.resolve("semoss.py"));
		write(pyInside.resolve("client.py"));
		Path chroot = this.folder.toRealPath().resolve("chroot-" + mode);
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		settings.setProperty(Constants.SANDBOX_MODE, mode);
		DIHelper.getInstance().setCoreProp(settings);
		List<String> sent = new ArrayList<>();
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			helper.symlinkFolder(base.toString());
			helper.symlinkFolder(pyFolder.toString());
			helper.symlinkFolder(pyInside.toString());
			helper.symlinkFolder(insightFolder.toString());
			helper.setTransport(new SandboxTransporter() {
				@Override
				public boolean transport(String absPath) {
					return transport(absPath, false);
				}

				@Override
				public boolean transport(String absPath, boolean viewOnly) {
					return sent.add(absPath);
				}

				@Override
				public boolean close() {
					return true;
				}
			});

			assertFalse(sent.contains(pyFolder.toString()), mode + ": py/ was transported");
			assertFalse(sent.contains(pyInside.toString()), mode + ": subpath of py/ was transported");
			assertFalse(sent.contains(cache.toString()), mode + ": insight cache was transported");
			assertFalse(sent.contains(base.toString()), mode + ": base folder was transported");
			assertTrue(sent.contains(insightFolder.toString()), mode + ": granted insight folder was not transported");
			helper.removeChrootFolder();
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "FAKECHROOT", "NAMESPACE", "NONO", "OPENSHELL" })
	void thePythonFolderInChrootIsAReadOnlyCopyNotASymlinkAndCleansUp(String mode) throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome-py-" + mode));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Path pyFolder = Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		write(pyFolder.resolve("semoss.py"));
		write(pyFolder.resolve("genai_client/helper.py"));
		write(pyFolder.resolve("__pycache__/stale.pyc"));
		Path chroot = this.folder.toRealPath().resolve("chroot-py-" + mode);
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		settings.setProperty(Constants.SANDBOX_MODE, mode);
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			Path chrootPy = chroot.resolve(pyFolder.toString().substring(1));

			assertFalse(Files.isSymbolicLink(chrootPy), mode + ": py/ in chroot must not be a symlink");
			assertTrue(Files.isDirectory(chrootPy, LinkOption.NOFOLLOW_LINKS), mode + ": py/ copy missing");
			assertTrue(Files.isRegularFile(chrootPy.resolve("semoss.py")), mode + ": semoss.py not copied");
			assertTrue(Files.isRegularFile(chrootPy.resolve("genai_client/helper.py")),
					mode + ": nested py file not copied");
			assertFalse(Files.exists(chrootPy.resolve("__pycache__")), mode + ": __pycache__ should be skipped");

			assertHasNoWritePermission(chrootPy, mode + ": py/ dir is writable");
			assertHasNoWritePermission(chrootPy.resolve("semoss.py"), mode + ": py/ file is writable");
			assertWritingIsRefused(chrootPy.resolve("semoss.py"), mode + ": writing to copied py/ file should fail");

			helper.removeChrootFolder();
			assertFalse(Files.exists(chroot), mode + ": removeChrootFolder should delete read-only py/ copy");
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void aPythonFolderThatIsALinkIsCopiedAndCopiedAgainWhenItChanges() throws IOException {
		Path root = this.folder.toRealPath();
		Path base = Files.createDirectories(root.resolve("semosshome-linked-py"));
		Path checkout = Files.createDirectories(root.resolve("checkout/py"));
		write(checkout.resolve("semoss.py"));
		write(root.resolve("elsewhere/shared_package/module.py"));
		Files.createSymbolicLink(checkout.resolve("shared_package"), root.resolve("elsewhere/shared_package"));
		Files.createSymbolicLink(checkout.resolve("dangling"), root.resolve("nothing-here"));
		Path pyFolder = Files.createSymbolicLink(base.resolve(Constants.PY_BASE_FOLDER), checkout);
		Path chroot = root.resolve("chroot-linked-py");
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, base.resolve("InsightCache").toString());
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			Path chrootPy = chroot.resolve(pyFolder.toString().substring(1));

			assertFalse(Files.isSymbolicLink(chrootPy), "py/ must not be a link in the chroot");
			assertTrue(Files.isRegularFile(chrootPy.resolve("semoss.py")), "a linked py/ was not copied");
			assertTrue(Files.isRegularFile(chrootPy.resolve("shared_package/module.py"), LinkOption.NOFOLLOW_LINKS),
					"a linked package was not copied");
			assertFalse(Files.exists(chrootPy.resolve("dangling"), LinkOption.NOFOLLOW_LINKS));

			write(checkout.resolve("added.py"));
			Files.delete(checkout.resolve("semoss.py"));
			assertTrue(helper.symlinkFolder(pyFolder.toString()));

			assertTrue(Files.isRegularFile(chrootPy.resolve("added.py")), "the copy was not brought up to date");
			assertFalse(Files.exists(chrootPy.resolve("semoss.py")), "a removed file stayed in the copy");
			assertFalse(Files.getPosixFilePermissions(chrootPy).contains(PosixFilePermission.OWNER_WRITE));

			helper.removeChrootFolder();
			assertFalse(Files.exists(chroot));
			assertTrue(Files.isRegularFile(checkout.resolve("added.py")), "the host py/ was touched");
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void foldersSandboxedCodeMadeUnreadableDoNotStopTheCleanup() throws IOException {
		Path root = this.folder.toRealPath();
		Path base = Files.createDirectories(root.resolve("semosshome-locked"));
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path nonoRoot = Files.createDirectories(root.resolve("nono-root-locked"));
		Path chroot = root.resolve("user-session-locked");
		Path outside = Files.createDirectories(root.resolve("host-folder"));
		write(outside.resolve("keep.txt"));
		Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("r-xr-xr-x"));
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, base.resolve("InsightCache").toString());
		settings.setProperty(Constants.SANDBOX_MODE, "NONO");
		settings.setProperty("NONO_ROOT_DIR", nonoRoot.toString());
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			Path userNonoRoot = NonoWorkspace.rootForUser(nonoRoot.toString(), chroot.toString());
			for (Path top : List.of(userNonoRoot.resolve("rw"), chroot.resolve("tmp"))) {
				write(top.resolve("locked/inner/file.txt"));
				Files.createSymbolicLink(top.resolve("link-out"), outside);
				Files.setPosixFilePermissions(top.resolve("locked/inner"), PosixFilePermissions.fromString("---------"));
				Files.setPosixFilePermissions(top.resolve("locked"), PosixFilePermissions.fromString("---------"));
			}

			helper.removeChrootFolder();

			assertFalse(Files.exists(userNonoRoot), "the nono workspace was left behind");
			assertFalse(Files.exists(chroot), "the chroot folder was left behind");
			assertTrue(Files.isRegularFile(outside.resolve("keep.txt")), "a link was followed");
			assertEquals(PosixFilePermissions.fromString("r-xr-xr-x"), Files.getPosixFilePermissions(outside),
					"the permissions of a link's target were changed");
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
			Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("rwxr-xr-x"));
		}
	}

	@Test
	void removeChrootFolderAlsoDeletesExternalNonoRootDirWorkspace() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome-nono-cleanup"));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path nonoRoot = Files.createDirectories(this.folder.toRealPath().resolve("nono-root"));
		Path chroot = this.folder.toRealPath().resolve("user-session-1");
		Path otherSession = Files.createDirectories(nonoRoot.resolve("user-session-2/rw"));
		write(otherSession.resolve("keep.txt"));

		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		settings.setProperty(Constants.SANDBOX_MODE, "NONO");
		settings.setProperty("NONO_ROOT_DIR", nonoRoot.toString());
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			Path userNonoRoot = NonoWorkspace.rootForUser(nonoRoot.toString(), chroot.toString());
			NonoWorkspace ws = new NonoWorkspace(userNonoRoot, userNonoRoot.resolve("io"));
			write(ws.rwRoot().resolve("work.txt"));
			Path roFile = ws.roRoot().resolve("readonly.txt");
			write(roFile);
			SymlinkHelper.makeReadOnly(ws.roRoot());

			assertTrue(Files.isDirectory(userNonoRoot));
			helper.removeChrootFolder();

			assertFalse(Files.exists(chroot), "chroot folder should be deleted");
			assertFalse(Files.exists(userNonoRoot), "external NONO_ROOT_DIR workspace should be deleted");
			assertTrue(Files.isRegularFile(otherSession.resolve("keep.txt")),
					"sibling user workspaces under NONO_ROOT_DIR must not be touched");
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "FAKECHROOT", "NAMESPACE", "OPENSHELL", "NONO" })
	void aUsersChrootFolderHoldsOnlyTheirOwnInsightFoldersNotTheSharedCache(String mode) throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Path mine = Files.createDirectories(cache.resolve("session-a/insight-a"));
		Path other = Files.createDirectories(cache.resolve("session-b/insight-b"));
		Files.writeString(mine.resolve("mine.txt"), "mine");
		Files.writeString(other.resolve("secret.txt"), "another user's data");
		Files.writeString(cache.resolve("shared-root-file.csv"), "written for no one in particular");
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		settings.setProperty(Constants.SANDBOX_MODE, mode);
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			// what Insight does for the insight it creates
			helper.symlinkFolder(mine.toString());

			Path cacheInChroot = chroot.resolve(cache.toString().substring(1));
			assertFalse(Files.isSymbolicLink(cacheInChroot), mode + ": the whole insight cache is linked");
			assertFalse(Files.exists(cacheInChroot.resolve("session-b")), mode + ": another session is visible");
			assertFalse(Files.exists(cacheInChroot.resolve("shared-root-file.csv")),
					mode + ": a file in the shared cache root is visible");
			assertTrue(Files.isSymbolicLink(chroot.resolve(mine.toString().substring(1))),
					mode + ": the user's own insight folder is not linked");
			assertTrue(Files.isReadable(chroot.resolve(mine.toString().substring(1)).resolve("mine.txt")));
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	@Test
	void symlinkFolderSaysWhetherTheFolderWasGiven() throws IOException {
		Path base = Files.createDirectories(this.folder.toRealPath().resolve("semosshome"));
		Path cache = Files.createDirectories(base.resolve("InsightCache"));
		Path there = Files.createDirectories(cache.resolve("session-a/insight-a"));
		Files.createDirectories(base.resolve(Constants.PY_BASE_FOLDER));
		Path chroot = this.folder.toRealPath().resolve("chroot-user");
		Properties saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, cache.toString());
		DIHelper.getInstance().setCoreProp(settings);
		try (MockedStatic<ChrootTemplate> template = Mockito.mockStatic(ChrootTemplate.class)) {
			SymlinkHelper helper = new SymlinkHelper(chroot.toString(), new User());
			assertTrue(helper.symlinkFolder(there.toString()));
			// already there is still a success
			assertTrue(helper.symlinkFolder(there.toString()));
			assertFalse(helper.symlinkFolder(cache.resolve("session-a/missing").toString()));
		} finally {
			DIHelper.getInstance().setCoreProp(saved);
		}
	}

	/**
	 * Creates the app_root folder of a project with one file in each kind of
	 * folder: those that are copied for a viewer, and those that are left out.
	 */
	private Path project() throws IOException {
		Path appRoot = this.folder.resolve("semosshome/project/Orders__" + PROJECT_ID + "/app_root");
		write(appRoot.resolve("version/assets/py/script.py"));
		write(appRoot.resolve("version/assets/public/logo.txt"));
		write(appRoot.resolve("version/assets/java/Reactor.java"));
		write(appRoot.resolve("version/assets/classes/Reactor.class"));
		write(appRoot.resolve("version/assets/portals/index.html"));
		write(appRoot.resolve("version/.git/HEAD"));
		return appRoot;
	}

	/**
	 * Creates a file and the folders above it. The file holds its own name, so a
	 * test can tell which file it reads.
	 */
	private static void write(Path file) throws IOException {
		Files.createDirectories(file.getParent());
		Files.write(file, file.getFileName().toString().getBytes(StandardCharsets.UTF_8));
	}

}
