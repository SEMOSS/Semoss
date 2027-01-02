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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests that a user's chroot gets every program of the shared template, also
 * when folders of the server are linked into the same place.
 */
@DisabledOnOs(OS.WINDOWS)
class ChrootTemplateLinkTest {

	@TempDir
	Path tempDir;

	private Path template;

	private Path chroot;

	@BeforeEach
	void makeTheTemplate() throws IOException {
		template = tempDir.resolve(".template");
		chroot = Files.createDirectories(tempDir.resolve("user"));
		for (String file : List.of("bin/bash", "usr/bin/git", "usr/lib/git-core/git-remote-https",
				"usr/share/git-core/templates/description", "etc/ssl/certs/ca.pem", "etc/git/config", ".ready")) {
			Files.createDirectories(template.resolve(file).getParent());
			Files.writeString(template.resolve(file), file);
		}
	}

	@Test
	void anEmptyChrootLinksWholeFolders() throws IOException {
		ChrootTemplate.linkInto(template, chroot);

		assertEquals(template.resolve("bin"), Files.readSymbolicLink(chroot.resolve("bin")));
		assertEquals(template.resolve("usr"), Files.readSymbolicLink(chroot.resolve("usr")));
		assertEquals(template.resolve("etc/ssl"), Files.readSymbolicLink(chroot.resolve("etc/ssl")));
		assertFalse(Files.exists(chroot.resolve("etc/git")));
		assertFalse(Files.exists(chroot.resolve(".ready")));
	}

	@Test
	void theProgramsAreThereNextToAFolderThatWasLinkedBefore() throws IOException {
		Path python = linkPythonIntoTheChroot();

		ChrootTemplate.linkInto(template, chroot);

		assertEquals("usr/bin/git", Files.readString(chroot.resolve("usr/bin/git")));
		assertTrue(Files.exists(chroot.resolve("usr/lib/git-core/git-remote-https")));
		assertTrue(Files.exists(chroot.resolve("usr/share/git-core/templates/description")));
		assertEquals(python, Files.readSymbolicLink(chroot.resolve("usr/lib/python")));
	}

	@Test
	void theTemplateItselfStaysAsItIs() throws IOException {
		linkPythonIntoTheChroot();
		List<String> before = everythingIn(template);

		ChrootTemplate.linkInto(template, chroot);

		assertEquals(before, everythingIn(template));
	}

	@Test
	void linkingAgainChangesNothing() throws IOException {
		linkPythonIntoTheChroot();
		ChrootTemplate.linkInto(template, chroot);
		List<String> before = everythingIn(chroot);

		ChrootTemplate.linkInto(template, chroot);

		assertEquals(before, everythingIn(chroot));
	}

	@Test
	void aFileThatIsAlreadyInTheChrootStays() throws IOException {
		Path own = chroot.resolve("usr/bin/git");
		Files.createDirectories(own.getParent());
		Files.writeString(own, "own");

		ChrootTemplate.linkInto(template, chroot);

		assertFalse(Files.isSymbolicLink(own));
		assertEquals("own", Files.readString(own));
		assertTrue(Files.exists(chroot.resolve("usr/lib/git-core/git-remote-https")));
	}

	/** Links a folder of the server to /usr/lib/python of the chroot. */
	private Path linkPythonIntoTheChroot() throws IOException {
		Path python = Files.createDirectories(tempDir.resolve("server/python"));
		Files.createDirectories(chroot.resolve("usr/lib"));
		Files.createSymbolicLink(chroot.resolve("usr/lib/python"), python);
		return python;
	}

	/** Lists the files, folders and links in a folder, without following links. */
	private static List<String> everythingIn(Path folder) throws IOException {
		try (Stream<Path> paths = Files.walk(folder)) {
			return paths.map(path -> folder.relativize(path) + (Files.isSymbolicLink(path) ? " (link)"
					: Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) ? " (folder)" : "")).sorted().toList();
		}
	}
}
