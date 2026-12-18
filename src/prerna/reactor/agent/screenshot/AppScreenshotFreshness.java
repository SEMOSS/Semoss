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
package prerna.reactor.agent.screenshot;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Set;

/** Tells whether the published app is older than the source it was built from. */
public final class AppScreenshotFreshness {

	/** Most entries looked at, so a huge tree cannot slow the call. */
	private static final int MAX_ENTRIES = 5_000;
	private static final Set<String> SKIPPED = Set.of("node_modules", "dist", "build", ".git", ".vite", "coverage");

	/** When the app was published, and whether its source changed after that. */
	public record Freshness(long publishedAtMs, boolean sourceNewer) {
	}

	private AppScreenshotFreshness() {
	}

	/**
	 * @param portalIndex the published {@code index.html}
	 * @param clientDir   the app's source folder, {@code assets/client}; may be absent
	 * @return the publish time and whether the source is newer; a source folder
	 *         that does not exist, as for a plain index.html app, is never newer
	 */
	public static Freshness check(Path portalIndex, Path clientDir) {
		long published;
		try {
			published = Files.getLastModifiedTime(portalIndex).toMillis();
		} catch (IOException e) {
			return new Freshness(0, false);
		}
		if (clientDir == null || !Files.isDirectory(clientDir)) {
			return new Freshness(published, false);
		}
		long[] newest = { 0 };
		int[] seen = { 0 };
		try {
			Files.walkFileTree(clientDir, new SimpleFileVisitor<>() {
				@Override
				public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
					Path name = dir.getFileName();
					if (!dir.equals(clientDir) && name != null && SKIPPED.contains(name.toString())) {
						return FileVisitResult.SKIP_SUBTREE;
					}
					return FileVisitResult.CONTINUE;
				}

				@Override
				public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
					newest[0] = Math.max(newest[0], attrs.lastModifiedTime().toMillis());
					return ++seen[0] >= MAX_ENTRIES ? FileVisitResult.TERMINATE : FileVisitResult.CONTINUE;
				}
			});
		} catch (IOException e) {
			return new Freshness(published, false);
		}
		return new Freshness(published, newest[0] > published);
	}
}
