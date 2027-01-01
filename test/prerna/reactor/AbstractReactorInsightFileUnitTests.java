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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.om.Insight;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;

/**
 * Tests the methods of {@link AbstractReactor} that find a file in the insight
 * folder and name a new file to save in it.
 */
class AbstractReactorInsightFileUnitTests {

	@TempDir
	Path server;

	private Path folder;
	private AbstractReactor reactor;

	@BeforeEach
	void setup() throws Exception {
		// the real path, since the temporary folder
		// can itself be reached through a link
		folder = Files.createDirectories(server.resolve("insight")).toRealPath();
		Files.createDirectories(folder.resolve("reports"));
		Files.writeString(folder.resolve("reports/q1.txt"), "first quarter");
		// next to the insight folder, one of them
		// in a folder whose name starts the same
		Files.writeString(server.resolve("secret.txt"), "secret");
		Files.createDirectories(server.resolve("insight-other"));
		Files.writeString(server.resolve("insight-other/secret.txt"), "secret");
		// links out of the folder, to a file, to a folder and to nothing
		Files.createSymbolicLink(folder.resolve("link.txt"), server.resolve("secret.txt"));
		Files.createSymbolicLink(folder.resolve("linked"), server.resolve("insight-other"));
		Files.createSymbolicLink(folder.resolve("broken.txt"), server.resolve("new.txt"));

		reactor = reactorIn(folder.toString());
	}

	/**
	 * Makes a reactor that runs in an insight with the folder, which may be null.
	 */
	private static AbstractReactor reactorIn(String insightFolder) {
		Insight insight = mock(Insight.class);
		when(insight.getInsightFolder()).thenReturn(insightFolder);
		AbstractReactor reactor = newReactor();
		reactor.setInsight(insight);
		return reactor;
	}

	private static AbstractReactor newReactor() {
		return new AbstractReactor() {
			@Override
			public NounMetadata execute() {
				return null;
			}
		};
	}

	@ParameterizedTest
	@ValueSource(strings = { "reports/q1.txt", "/reports/q1.txt", "//reports/q1.txt", "reports\\q1.txt",
			"\\reports\\q1.txt", " reports/q1.txt ", "./reports/q1.txt", "reports/../reports/q1.txt" })
	void aFileIsFoundHoweverItsPathIsWritten(String path) {
		assertEquals(folder.resolve("reports/q1.txt").toFile(), reactor.getInsightFile(path));
	}

	@ParameterizedTest
	@CsvSource({ "../secret.txt, ../secret.txt", "/../secret.txt, ../secret.txt", "..\\secret.txt, ../secret.txt",
			"reports/../../secret.txt, reports/../../secret.txt",
			"../insight-other/secret.txt, ../insight-other/secret.txt", "link.txt, link.txt",
			"linked/secret.txt, linked/secret.txt", "broken.txt, broken.txt", "reports, reports",
			"/missing.txt, missing.txt" })
	void anythingThatIsNotAFileInTheFolderIsNotFound(String path, String shown) {
		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> reactor.getInsightFile(path));

		// the same for every reason, and without the path of the folder on the server
		assertEquals("No file exists in the insight folder at: " + shown + ". Paths are relative to the insight folder",
				refused.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "q2.txt, q2.txt", "/q2.txt, q2.txt", "reports/q1.txt, reports/q1.txt",
			"new/folder/q2.txt, new/folder/q2.txt", "new\\q2.txt, new/q2.txt", "reports/../q2.txt, q2.txt" })
	void aFileIsSavedInTheFolder(String path, String saved) {
		File target = reactor.getInsightFileToSave(path);

		assertEquals(folder.resolve(saved).toFile(), target);
	}

	@ParameterizedTest
	@ValueSource(strings = { "../new.txt", "/../new.txt", "..\\new.txt", "reports/../../new.txt",
			"../insight-other/new.txt", "link.txt", "linked/new.txt", "broken.txt", "." })
	void nothingIsSavedOutsideTheFolder(String path) {
		SemossPixelException refused = assertThrows(SemossPixelException.class,
				() -> reactor.getInsightFileToSave(path));

		assertEquals("The file path does not name a file in the insight folder: "
				+ path.replace('\\', '/').replaceFirst("^/+", ""), refused.getMessage());
		assertFalse(Files.exists(server.resolve("new.txt")));
	}

	@Test
	void aFileIsNotAFolderToSaveIn() throws Exception {
		Files.writeString(folder.resolve("taken.txt"), "taken");

		for (String path : List.of("taken.txt/q2.txt", "taken.txt/more/q2.txt")) {
			SemossPixelException refused = assertThrows(SemossPixelException.class,
					() -> reactor.getInsightFileToSave(path));
			assertEquals("The file path uses a file as a folder: " + path, refused.getMessage());
		}
	}

	@Test
	void aFolderIsNotAFileToSave() {
		SemossPixelException refused = assertThrows(SemossPixelException.class,
				() -> reactor.getInsightFileToSave("/reports"));

		assertEquals("The file path names a folder, so it has to end in the name to save the file as: reports",
				refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "", " ", "/", "\\" })
	void aPathIsRequired(String path) {
		assertThrows(SemossPixelException.class, () -> reactor.getInsightFile(path));
		assertThrows(SemossPixelException.class, () -> reactor.getInsightFileToSave(path));
		assertThrows(SemossPixelException.class, () -> reactor.getInsightFile(null));
	}

	@Test
	void anInsightWithAFolderIsRequired() {
		AbstractReactor withoutInsight = newReactor();
		AbstractReactor withoutFolder = reactorIn(null);

		assertThrows(SemossPixelException.class, () -> withoutInsight.getInsightFile("reports/q1.txt"));
		assertThrows(SemossPixelException.class, () -> withoutFolder.getInsightFile("reports/q1.txt"));
		assertThrows(SemossPixelException.class, () -> withoutInsight.getInsightFileToSave("q2.txt"));
	}

	@ParameterizedTest
	@CsvSource(nullValues = "none", value = { "none, q2.csv, q2.csv", "' ', q2.csv, q2.csv",
			"reports, q2.csv, reports/q2.csv", "/reports/, q2.csv, reports/q2.csv",
			"new\\folder, q2.csv, new/folder/q2.csv", "none, new/q2.csv, new/q2.csv", "/etc, q2.csv, etc/q2.csv" })
	void anExportIsSavedInAFolderOfTheInsight(String asked, String name, String saved) {
		File target = reactor.getExportFile(asked, name);

		assertEquals(folder.resolve(saved).toFile(), target);
		assertTrue(target.getParentFile().isDirectory());
	}

	@ParameterizedTest
	@ValueSource(strings = { "..", "../insight-other", "/../insight-other", "..\\insight-other", "reports/../..",
			"linked" })
	void anExportIsNotSavedOutsideTheInsight(String asked) {
		assertThrows(SemossPixelException.class, () -> reactor.getExportFile(asked, "q2.csv"));

		assertFalse(Files.exists(server.resolve("q2.csv")));
	}

	@Test
	void anExportIsNamedBelowTheFolderTheInsightNames() throws Exception {
		Path link = Files.createSymbolicLink(server.resolve("insight-link"), folder);

		File target = reactorIn(link.toString()).getExportFile("reports", "q2.csv");

		assertEquals(link.resolve("reports/q2.csv").toFile(), target);
	}

	@ParameterizedTest
	@ValueSource(strings = { "https://example.com/a b.png", "HTTP://example.com", "data:image/png;base64,AAAA",
			"FOLDER/reports/q1.txt", "FOLDER/reports/q1.txt?v=1", "FOLDER/reports/%711.txt#part",
			" FOLDER/reports/../reports/q1.txt " })
	void anExportCanLoadTheWebAndTheFilesOfTheInsight(String address) {
		assertTrue(reactor.exportCanLoad(address.replace("FOLDER/", folder.toUri().toString())));
	}

	@ParameterizedTest
	@ValueSource(strings = { "FOLDER/../secret.txt", "FOLDER/%2e%2e/secret.txt", "FOLDER/link.txt",
			"FOLDER/linked/secret.txt", "FOLDER/broken.txt", "FOLDER/missing.txt", "FOLDER/reports", "FOLDER/",
			"FOLDER/../insight-other/secret.txt", "jar:FOLDER/reports/q1.txt!/a", "url:FOLDER/reports/q1.txt",
			"view-source:FOLDER/reports/q1.txt", "file://localhost/etc/hosts", "file:reports/q1.txt", "file:",
			"ftp://example.com/a", "classpath:a.txt", "reports/q1.txt", "/etc/hosts", ":", "" })
	void anExportCannotLoadAnythingElse(String address) {
		assertFalse(reactor.exportCanLoad(address.replace("FOLDER/", folder.toUri().toString())));
	}

	@ParameterizedTest
	@ValueSource(strings = { "chart[1].png", "growth 10%.png", "a|b^c.png", "100%25.png" })
	void anExportCanLoadAFileWithAnUnusualName(String name) throws Exception {
		Files.writeString(folder.resolve(name), "picture");
		Files.writeString(server.resolve(name), "outside");

		// as a browser writes the address
		String written = name.replace("%25", "%2525").replace(" ", "%20");
		assertTrue(reactor.exportCanLoad(folder.toUri() + written), written);
		assertFalse(reactor.exportCanLoad(folder.toUri() + "../" + written), written);
	}

	@Test
	void anExportCannotLoadAMissingAddress() {
		assertFalse(reactor.exportCanLoad(null));
	}

	@Test
	void anExportLoadsFilesOfAFolderReachedThroughALink() throws Exception {
		Path link = Files.createSymbolicLink(server.resolve("mounted"), folder);

		AbstractReactor mounted = reactorIn(link.toString());

		assertTrue(mounted.exportCanLoad(link.resolve("reports/q1.txt").toUri().toString()));
		assertTrue(mounted.exportCanLoad(folder.resolve("reports/q1.txt").toUri().toString()));
		assertFalse(mounted.exportCanLoad(link.resolve("link.txt").toUri().toString()));
	}

	@Test
	void aPictureIsOnlyTakenOfAWebPage() {
		AbstractReactor.requireScreenshotAddress(" HTTPS://example.com/#/insight?insightId=1");
		AbstractReactor.requireScreenshotAddress("http://localhost:9090/SemossWeb/");

		for (String address : new String[] { "file:///etc/hosts", "view-source:file:///etc/hosts", "/etc/hosts",
				"httpfile:///etc/hosts", "", null }) {
			assertThrows(SemossPixelException.class, () -> AbstractReactor.requireScreenshotAddress(address), address);
		}
	}

	@ParameterizedTest
	@CsvSource(value = { "reports/q1.txt, reports/q1.txt", "/reports/q1.txt, reports/q1.txt", "new.txt, new.txt",
			"NULL, ''", "/, ''" }, nullValues = "NULL")
	void aSpaceIsTheInsightWhenNoneIsNamed(String path, String found) {
		for (String space : new String[] { null, "", AssetUtility.INSIGHT_SPACE_KEY }) {
			assertEquals(folder.resolve(found).toFile(), reactor.getSpaceFile(path, space, false));
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "../secret.txt", "/../secret.txt", "reports/../../secret.txt", "link.txt",
			"linked/secret.txt", "broken.txt" })
	void aFileOutsideTheSpaceIsRefused(String path) {
		assertThrows(IllegalArgumentException.class, () -> reactor.getSpaceFile(path, null, false));
	}

	@Test
	void aPlotIsReadFromTheInsightFolderAndDeleted() throws Exception {
		// the bytes every png file starts with, since the type can be read from them
		Files.write(folder.resolve("plot.png"), new byte[] { (byte) 0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n' });

		assertEquals("<img src='data:image/png;base64,iVBORw0KGgo='>", reactor.takePlotImage("plot.png"));
		assertFalse(Files.exists(folder.resolve("plot.png")));
	}

	@Test
	void aPlotThatIsALinkIsNotRead() throws Exception {
		assertEquals("", reactor.takePlotImage("link.txt"));
		assertEquals("secret", Files.readString(server.resolve("secret.txt")));

		assertThrows(IllegalArgumentException.class, () -> reactor.takePlotImage("../secret.txt"));
	}
}
