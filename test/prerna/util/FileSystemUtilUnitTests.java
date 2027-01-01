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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.auth.User;
import prerna.reactor.AbstractReactor;
import prerna.reactor.engine.fs.CopyEngineAssetReactor;
import prerna.reactor.engine.fs.NewEngineAssetsDirectoryReactor;
import prerna.reactor.engine.fs.NewEngineAssetsFileReactor;
import prerna.reactor.engine.fs.RenameEngineAssetReactor;
import prerna.reactor.engine.fs.SaveEngineAssetsBase64Reactor;
import prerna.reactor.engine.fs.SaveEngineAssetsReactor;
import prerna.reactor.engine.fs.UnzipEngineAssetFileReactor;
import prerna.reactor.insights.fs.CopyInsightAssetReactor;
import prerna.reactor.insights.fs.NewInsightAssetsDirectoryReactor;
import prerna.reactor.insights.fs.NewInsightAssetsFileReactor;
import prerna.reactor.insights.fs.RenameInsightAssetReactor;
import prerna.reactor.insights.fs.SaveInsightAssetsBase64Reactor;
import prerna.reactor.insights.fs.SaveInsightAssetsReactor;
import prerna.reactor.insights.fs.UnzipInsightAssetFileReactor;
import prerna.reactor.project.fs.CopyAppAssetReactor;
import prerna.reactor.project.fs.NewAppAssetsDirectoryReactor;
import prerna.reactor.project.fs.NewAppAssetsFileReactor;
import prerna.reactor.project.fs.RenameAppAssetReactor;
import prerna.reactor.project.fs.SaveAppAssetsBase64Reactor;
import prerna.reactor.project.fs.SaveAppAssetsReactor;
import prerna.reactor.project.fs.UnzipAppAssetFileReactor;
import prerna.reactor.room.fs.BrowseRoomAssetsReactor;
import prerna.reactor.room.fs.CopyRoomAssetReactor;
import prerna.reactor.room.fs.DeleteRoomAssetsReactor;
import prerna.reactor.room.fs.DownloadRoomAssetReactor;
import prerna.reactor.room.fs.GetRoomAssetsBase64Reactor;
import prerna.reactor.room.fs.GetRoomAssetsReactor;
import prerna.reactor.room.fs.NewRoomAssetsDirectoryReactor;
import prerna.reactor.room.fs.NewRoomAssetsFileReactor;
import prerna.reactor.room.fs.RenameRoomAssetReactor;
import prerna.reactor.room.fs.SaveRoomAssetsBase64Reactor;
import prerna.reactor.room.fs.SaveRoomAssetsReactor;
import prerna.reactor.room.fs.SearchRoomAssetsReactor;
import prerna.reactor.room.fs.UnzipRoomAssetFileReactor;
import prerna.reactor.user.fs.CopyUserAssetReactor;
import prerna.reactor.user.fs.NewUserAssetsDirectoryReactor;
import prerna.reactor.user.fs.NewUserAssetsFileReactor;
import prerna.reactor.user.fs.RenameUserAssetReactor;
import prerna.reactor.user.fs.SaveUserAssetsBase64Reactor;
import prerna.reactor.user.fs.SaveUserAssetsReactor;
import prerna.reactor.user.fs.UnzipUserAssetFileReactor;
import prerna.util.FileSystemUtil.SavedAsset;

/**
 * Tests that {@link FileSystemUtil} lists, reads, saves, copies, moves, deletes
 * and downloads files of the root folder it is given only, and the keys of the
 * reactors built on it.
 */
class FileSystemUtilUnitTests {

	@TempDir
	Path tempDir;

	@Test
	void copyAssetKeepsAnExistingDestinationAndNumbersTheCopyWithoutOverride() throws Exception {
		Files.writeString(tempDir.resolve("source.txt"), "new content");
		Files.writeString(tempDir.resolve("destination.txt"), "old content");

		SavedAsset saved = FileSystemUtil.copyAsset(tempDir.toString(), "source.txt", "destination.txt", false);

		assertEquals("destination (2).txt", saved.savedPath());
		assertTrue(saved.renamed());
		assertEquals("old content", Files.readString(tempDir.resolve("destination.txt")));
		assertEquals("new content", Files.readString(tempDir.resolve("destination (2).txt")));
	}

	@Test
	void copyAssetOntoItsOwnPathMakesANumberedDuplicateWithoutOverride() throws Exception {
		Path folder = Files.createDirectories(tempDir.resolve("docs"));
		Files.writeString(folder.resolve("notes.md"), "content");

		SavedAsset file = FileSystemUtil.copyAsset(tempDir.toString(), "/docs/notes.md", "docs/notes.md", false);
		SavedAsset directory = FileSystemUtil.copyAsset(tempDir.toString(), "docs", "docs", false);

		assertEquals("docs/notes (2).md", file.savedPath());
		assertEquals("docs (2)", directory.savedPath());
		assertEquals("content", Files.readString(tempDir.resolve("docs (2)/notes.md")));
	}

	@Test
	void copyAssetStillRefusesToCopyADirectoryInsideItself() throws Exception {
		Files.createDirectories(tempDir.resolve("docs"));

		assertThrows(IllegalArgumentException.class,
				() -> FileSystemUtil.copyAsset(tempDir.toString(), "docs", "docs/inner", false));
	}

	@Test
	void copyAssetReplacesAnExistingFileWhenOverrideIsTrue() throws Exception {
		Files.writeString(tempDir.resolve("source.txt"), "new content");
		Files.writeString(tempDir.resolve("destination.txt"), "old content");

		FileSystemUtil.copyAsset(tempDir.toString(), "source.txt", "destination.txt", true);

		assertEquals("new content", Files.readString(tempDir.resolve("destination.txt")));
	}

	@Test
	void copyAssetReplacesAnExistingDirectoryWhenOverrideIsTrue() throws Exception {
		Path source = Files.createDirectories(tempDir.resolve("source"));
		Files.writeString(source.resolve("new.txt"), "new content");
		Path destination = Files.createDirectories(tempDir.resolve("destination"));
		Files.writeString(destination.resolve("stale.txt"), "stale content");

		FileSystemUtil.copyAsset(tempDir.toString(), "source", "destination", true);

		assertTrue(Files.exists(destination.resolve("new.txt")));
		assertFalse(Files.exists(destination.resolve("stale.txt")));
	}

	@Test
	void copyAssetDoesNotDeleteTheSourceWhenOverrideTargetsTheSamePath() throws Exception {
		Path source = tempDir.resolve("source.txt");
		Files.writeString(source, "content");

		assertThrows(IllegalArgumentException.class,
				() -> FileSystemUtil.copyAsset(tempDir.toString(), "source.txt", "source.txt", true));
		assertEquals("content", Files.readString(source));
	}

	@Test
	void copyAssetDoesNotDeleteAnAncestorContainingTheSource() throws Exception {
		Path destination = Files.createDirectories(tempDir.resolve("destination"));
		Path source = destination.resolve("source.txt");
		Files.writeString(source, "content");

		assertThrows(IllegalArgumentException.class,
				() -> FileSystemUtil.copyAsset(tempDir.toString(), "destination/source.txt", "destination", true));
		assertEquals("content", Files.readString(source));
	}

	@Test
	void copyReactorsExposeAnOptionalBooleanOverrideDefaultingToFalse() {
		assertOverrideSchema(new CopyAppAssetReactor(), false);
		assertOverrideSchema(new CopyInsightAssetReactor(), false);
		assertOverrideSchema(new CopyEngineAssetReactor(), false);
		assertOverrideSchema(new CopyUserAssetReactor(), false);
		assertOverrideSchema(new CopyRoomAssetReactor(), false);
	}

	@Test
	void saveReactorsExposeAnOptionalBooleanOverrideDefaultingToTrue() {
		for (AbstractReactor reactor : List.of(new SaveAppAssetsReactor(), new SaveAppAssetsBase64Reactor(),
				new SaveEngineAssetsReactor(), new SaveEngineAssetsBase64Reactor(), new SaveInsightAssetsReactor(),
				new SaveInsightAssetsBase64Reactor(), new SaveUserAssetsReactor(), new SaveUserAssetsBase64Reactor(),
				new SaveRoomAssetsReactor(), new SaveRoomAssetsBase64Reactor())) {
			assertOverrideSchema(reactor, true);
		}
	}

	@Test
	void createRenameAndUnzipReactorsExposeAnOptionalBooleanOverrideDefaultingToFalse() {
		for (AbstractReactor reactor : List.of(new NewAppAssetsFileReactor(), new NewAppAssetsDirectoryReactor(),
				new RenameAppAssetReactor(), new UnzipAppAssetFileReactor(), new NewEngineAssetsFileReactor(),
				new NewEngineAssetsDirectoryReactor(), new RenameEngineAssetReactor(),
				new UnzipEngineAssetFileReactor(), new NewInsightAssetsFileReactor(),
				new NewInsightAssetsDirectoryReactor(), new RenameInsightAssetReactor(),
				new UnzipInsightAssetFileReactor(), new NewUserAssetsFileReactor(), new NewUserAssetsDirectoryReactor(),
				new RenameUserAssetReactor(), new UnzipUserAssetFileReactor(), new NewRoomAssetsFileReactor(),
				new NewRoomAssetsDirectoryReactor(), new RenameRoomAssetReactor(), new UnzipRoomAssetFileReactor())) {
			assertOverrideSchema(reactor, false);
		}
	}

	@Test
	void roomReactorsRequireTheRoomId() {
		for (AbstractReactor reactor : List.of(new BrowseRoomAssetsReactor(), new SearchRoomAssetsReactor(),
				new GetRoomAssetsReactor(), new GetRoomAssetsBase64Reactor(), new DownloadRoomAssetReactor(),
				new SaveRoomAssetsReactor(), new SaveRoomAssetsBase64Reactor(), new NewRoomAssetsFileReactor(),
				new NewRoomAssetsDirectoryReactor(), new CopyRoomAssetReactor(), new RenameRoomAssetReactor(),
				new DeleteRoomAssetsReactor(), new UnzipRoomAssetFileReactor())) {
			JSONObject inputSchema = reactor.asMcpTool().getJSONObject("inputSchema");
			assertTrue(inputSchema.getJSONArray("required").toList().contains("roomId"),
					reactor.getClass().getSimpleName());
			assertTrue(inputSchema.getJSONObject("properties").getJSONObject("roomId").getString("description")
					.contains("must own the room"), reactor.getClass().getSimpleName());
		}
	}

	private static void assertOverrideSchema(AbstractReactor reactor, boolean expectedDefault) {
		JSONObject inputSchema = reactor.asMcpTool().getJSONObject("inputSchema");
		JSONObject override = inputSchema.getJSONObject("properties").getJSONObject("override");
		JSONArray required = inputSchema.getJSONArray("required");
		String name = reactor.getClass().getSimpleName();

		assertEquals("boolean", override.getString("type"), name);
		assertEquals(expectedDefault, override.getBoolean("default"), name);
		assertFalse(required.toList().contains("override"), name);
	}

	/**
	 * Makes an assets folder with a file, a folder, and links that lead to a file
	 * and a folder beside it.
	 */
	private Path assetsWithLinksOut() throws Exception {
		Path assets = Files.createDirectories(tempDir.resolve("assets"));
		Path outside = Files.createDirectories(tempDir.resolve("outside"));
		Files.writeString(outside.resolve("secret.txt"), "secret");
		Files.createDirectories(assets.resolve("docs"));
		Files.writeString(assets.resolve("docs/notes.md"), "content");
		Files.createSymbolicLink(assets.resolve("docs/link.txt"), outside.resolve("secret.txt"));
		Files.createSymbolicLink(assets.resolve("docs/linked"), outside);
		return assets;
	}

	@Test
	void aLinkOutOfTheAssetsIsNotCopied() throws Exception {
		Path assets = assetsWithLinksOut();

		FileSystemUtil.copyAsset(assets.toString(), "docs", "copy", false);

		assertEquals("content", Files.readString(assets.resolve("copy/notes.md")));
		assertFalse(Files.exists(assets.resolve("copy/link.txt"), LinkOption.NOFOLLOW_LINKS));
		assertFalse(Files.exists(assets.resolve("copy/linked"), LinkOption.NOFOLLOW_LINKS));
	}

	@Test
	void aCopiedDirectoryKeepsItsTimesOnlyWhenAsked() throws Exception {
		Path source = Files.createDirectories(tempDir.resolve("source"));
		FileTime written = FileTime.fromMillis(1_700_000_000_000L);
		Files.setLastModifiedTime(Files.writeString(source.resolve("notes.md"), "content"), written);

		FileSystemUtil.copyDirectory(source.toFile(), tempDir.resolve("kept").toFile(), source.toString());
		FileSystemUtil.copyDirectory(source.toFile(), tempDir.resolve("new").toFile(), source.toString(), false);

		assertEquals(written, Files.getLastModifiedTime(tempDir.resolve("kept/notes.md")));
		assertTrue(Files.getLastModifiedTime(tempDir.resolve("new/notes.md")).compareTo(written) > 0);
	}

	@Test
	void aFileOutsideTheAssetsIsNotReadWrittenOrMoved() throws Exception {
		String assets = assetsWithLinksOut().toString();

		for (String path : new String[] { "../outside/secret.txt", "docs/link.txt", "docs/linked/secret.txt" }) {
			assertThrows(IllegalArgumentException.class, () -> FileSystemUtil.getAssetAsString(assets, path), path);
			assertThrows(IllegalArgumentException.class, () -> FileSystemUtil.getAssetAsBase64(assets, path), path);
			assertThrows(IllegalArgumentException.class,
					() -> FileSystemUtil.copyAsset(assets, path, "taken.txt", false), path);
			assertThrows(IllegalArgumentException.class,
					() -> FileSystemUtil.copyAsset(assets, "docs/notes.md", path, true), path);
			assertThrows(IllegalArgumentException.class,
					() -> FileSystemUtil.renameAsset(assets, path, "taken.txt", false), path);
		}
		assertEquals("secret", Files.readString(tempDir.resolve("outside/secret.txt")));
	}

	@Test
	void deletingALinkKeepsWhatItPointsTo() throws Exception {
		Path assets = assetsWithLinksOut();

		FileSystemUtil.deleteAssetFiles(assets.toString(), List.of("docs/link.txt", "docs/linked"), new ArrayList<>(),
				new ArrayList<>());

		assertFalse(Files.exists(assets.resolve("docs/link.txt"), LinkOption.NOFOLLOW_LINKS));
		assertFalse(Files.exists(assets.resolve("docs/linked"), LinkOption.NOFOLLOW_LINKS));
		assertEquals("secret", Files.readString(tempDir.resolve("outside/secret.txt")));
	}

	private static List<Object> paths(List<Map<String, Object>> entries) {
		return entries.stream().map(entry -> entry.get("path")).toList();
	}

	private static User userInUtc() {
		User user = new User();
		user.setZoneId(ZoneId.of("UTC"));
		return user;
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "", " ", "/", "docs/.." })
	void aPathThatNamesNothingListsTheRootFolder(String path) throws Exception {
		Path assets = assetsWithLinksOut();

		assertEquals(List.of("/docs/"), paths(FileSystemUtil.browseFileSystem(userInUtc(), assets.toString(), path)));
	}

	@ParameterizedTest
	@ValueSource(strings = { "docs", "/docs/", "\\docs", " docs ", "docs/../docs" })
	void aFolderIsListedWithoutTheLinksThatLeadOut(String path) throws Exception {
		String assets = assetsWithLinksOut().toString();

		assertEquals(List.of("/docs/notes.md"), paths(FileSystemUtil.browseFileSystem(userInUtc(), assets, path)));
		assertEquals(List.of("/docs/notes.md"),
				paths(FileSystemUtil.search(userInUtc(), assets, path, Pattern.compile("."))));
	}

	@Test
	void theRootFolderCanEndWithASlash() throws Exception {
		String assets = assetsWithLinksOut() + "/";

		assertEquals(List.of("/docs/notes.md"), paths(FileSystemUtil.browseFileSystem(userInUtc(), assets, "docs")));
		assertEquals(List.of("/docs/notes.md"),
				paths(FileSystemUtil.search(userInUtc(), assets, null, Pattern.compile("notes"))));
	}

	@ParameterizedTest
	@CsvSource({ "report, '', /Report.txt;/my report.md;/reports.csv", "report, case, /my report.md;/reports.csv",
			"report, word, /Report.txt;/my report.md", "^r.*s, regex, /reports.csv",
			"^r.*t, 'REGEX,Case', /reports.csv", "t.c, '', ''" })
	void aSearchReadsItsTermTheWayTheOptionsSay(String term, String options, String found) throws Exception {
		for (String name : List.of("Report.txt", "my report.md", "reports.csv", "notes.md")) {
			Files.writeString(tempDir.resolve(name), name);
		}

		List<Object> paths = paths(
				FileSystemUtil.search(userInUtc(), tempDir.toString(), null, term, List.of(options.split(","))));

		assertEquals(found, paths.stream().map(String::valueOf).sorted().collect(Collectors.joining(";")));
	}

	@Test
	void aSearchRefusesARegularExpressionThatIsNotValid() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> FileSystemUtil.search(userInUtc(), tempDir.toString(), null, "(report", List.of("regex")));

		assertTrue(refused.getMessage().startsWith("Invalid search pattern: "), refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "../outside", "docs/../../outside", "docs/linked", "docs/linked/.", "..\u00A0" })
	void aFolderOutsideTheRootFolderIsNotListedSearchedOrDownloaded(String path) throws Exception {
		String assets = assetsWithLinksOut().toString();
		String insightFolder = Files.createDirectories(tempDir.resolve("insight")).toString();
		User user = userInUtc();
		Pattern everything = Pattern.compile(".");

		assertThrows(IllegalArgumentException.class, () -> FileSystemUtil.browseFileSystem(user, assets, path));
		assertThrows(IllegalArgumentException.class, () -> FileSystemUtil.search(user, assets, path, everything));
		assertThrows(IllegalArgumentException.class,
				() -> FileSystemUtil.prepareAssetForDownload(assets, path, insightFolder));
	}

	@Test
	void aFileIsDownloadedAsItIsAndAFolderAsAZipInTheInsight() throws Exception {
		Path assets = assetsWithLinksOut();
		Path insightFolder = Files.createDirectories(tempDir.resolve("insight"));

		String file = FileSystemUtil.prepareAssetForDownload(assets.toString(), "docs/notes.md",
				insightFolder.toString());
		String zip = FileSystemUtil.prepareAssetForDownload(assets.toString(), "docs", insightFolder.toString());

		assertEquals(assets.resolve("docs/notes.md"), Path.of(file));
		assertEquals(insightFolder.resolve("docs.zip"), Path.of(zip));
		assertTrue(Files.isRegularFile(Path.of(zip)));
	}

	@Test
	void aMissingPathIsNamedAsTheCallerKnowsIt() throws Exception {
		String assets = assetsWithLinksOut().toString();

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> FileSystemUtil.browseFileSystem(userInUtc(), assets, "missing"));

		assertEquals("The directory /missing does not exist", refused.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "public, /public", "public/, /public", "\\public\\a.txt, /public/a.txt",
			"docs/../public/a.txt, /public/a.txt", ", /public", "/, /public", "public/.., /public" })
	void aViewOnlyUserReadsFromThePublicFolder(String path, String readable) {
		assertEquals(readable, FileSystemUtil.resolveReadableAssetPath(false, path));
	}

	@ParameterizedTest
	@ValueSource(strings = { "docs", "public-notes", "public/../docs", "docs/public" })
	void aViewOnlyUserIsRefusedAnythingElse(String path) {
		assertThrows(IllegalArgumentException.class, () -> FileSystemUtil.resolveReadableAssetPath(false, path));
		assertThrows(IllegalArgumentException.class, () -> FileSystemUtil.restrictBrowseToPublicFolder(false, path));
		assertFalse(FileSystemUtil.isWithinPublicAssetFolder(path));
	}

	@ParameterizedTest
	// a non-breaking and a wide space, which tidying turns into plain ones
	@ValueSource(strings = { "public/..\u00A0", "public/a/../..\u00A0", "public/..\u3000" })
	void aSpaceAfterTheDotsDoesNotLeadOutOfThePublicFolder(String path) {
		assertEquals("/public", FileSystemUtil.resolveReadableAssetPath(false, path));
		assertTrue(FileSystemUtil.restrictBrowseToPublicFolder(false, path));
		assertFalse(FileSystemUtil.isWithinPublicAssetFolder(path));
	}

	@Test
	void anEditorReadsAnyPathOnceItIsCleanedUp() {
		assertEquals("/docs/a.txt", FileSystemUtil.resolveReadableAssetPath(true, "docs\\b/../a.txt"));
		assertNull(FileSystemUtil.resolveReadableAssetPath(true, "/"));
		assertFalse(FileSystemUtil.restrictBrowseToPublicFolder(true, "docs"));
	}
}
