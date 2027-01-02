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

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.TransportConfigCallback;
import org.eclipse.jgit.errors.ConfigInvalidException;
import org.eclipse.jgit.errors.RepositoryNotFoundException;
import org.eclipse.jgit.lib.Config;
import org.eclipse.jgit.lib.ConfigConstants;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.storage.file.FileBasedConfig;
import org.eclipse.jgit.transport.HttpConfig;
import org.eclipse.jgit.transport.Transport;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.util.FS;
import org.eclipse.jgit.util.FS_POSIX;
import org.eclipse.jgit.util.FS_Win32;
import org.eclipse.jgit.util.SystemReader;

import prerna.util.ValueUtils;

/**
 * Opens the git repositories of projects, engines and users for the platform's
 * own work on them.
 *
 * <p>
 * Everyone who can edit a project can also change its {@code .git} folder, from
 * the terminal for example. So what opens here is the repository in the
 * folder's own {@code .git} folder and nothing it points to, and the programs
 * it names, such as its hooks and filters, do not run on the server. They run
 * where a user types git: in that user's sandbox.
 */
public final class GitRepoGuard {

	private static final Logger classLogger = LogManager.getLogger(GitRepoGuard.class);

	/**
	 * The file system each repository is opened with. It starts no program a
	 * repository names.
	 */
	private static final FS FILES_ONLY = SystemReader.getInstance().isWindows() ? new WindowsFilesOnly(FS.DETECTED)
			: new PosixFilesOnly(FS.DETECTED);

	private GitRepoGuard() {

	}

	/**
	 * Opens the repository in a folder's own {@code .git} folder.
	 *
	 * @param folder the folder that holds the {@code .git} folder, such as a
	 *               project's version folder
	 * @return the open repository, which the caller closes
	 * @throws RepositoryNotFoundException if the folder has no {@code .git} folder
	 *                                     of its own
	 * @throws IOException                 if the repository uses files outside the
	 *                                     folder, or cannot be read
	 */
	public static Git open(File folder) throws IOException {
		if (!Files.isDirectory(folder.toPath().resolve(Constants.DOT_GIT), LinkOption.NOFOLLOW_LINKS)) {
			throw new RepositoryNotFoundException(folder);
		}
		// the folder itself can be reached through a link, such as a mounted volume
		Path workFolder = folder.toPath().toRealPath();
		Path gitFolder = workFolder.resolve(Constants.DOT_GIT);
		requireOwnFiles(gitFolder);
		requireOwnSettings(gitFolder);

		Git git = Git.open(gitFolder.toFile(), FILES_ONLY);
		boolean isOwnRepository = false;
		try {
			// the repository's own settings can name another git folder or work folder
			isOwnRepository = isRepositoryOf(git.getRepository(), workFolder, gitFolder);
		} finally {
			if (!isOwnRepository) {
				git.close();
			}
		}
		if (!isOwnRepository) {
			throw new IOException("The repository in " + folder.getName() + " works on a folder other than its own");
		}
		return git;
	}

	/**
	 * Whether a remote's address is on the network. The other kind is a folder,
	 * which means the server's own files when the server reads it.
	 *
	 * @param address the address, as {@code git remote} shows it
	 * @return true for an address with a host, such as
	 *         {@code https://host/team/project.git} or
	 *         {@code git@host:team/project.git}
	 */
	public static boolean isNetworkAddress(String address) {
		try {
			return address != null && new URIish(address).isRemote();
		} catch (URISyntaxException e) {
			// not an address git can use either
			return false;
		}
	}

	/**
	 * Whether a remote's address is on GitHub, over an encrypted connection.
	 *
	 * @param address the address, as {@code git remote} shows it
	 * @return true for an address such as
	 *         {@code https://github.com/team/project.git}
	 */
	public static boolean isGitHubAddress(String address) {
		try {
			return address != null && isGitHubAddress(new URIish(address));
		} catch (URISyntaxException e) {
			// not an address git can use either
			return false;
		}
	}

	/**
	 * Whether an address is on GitHub, over an encrypted connection.
	 *
	 * @param address the address
	 * @return true for {@code https} and GitHub's own host and port
	 */
	static boolean isGitHubAddress(URIish address) {
		return "https".equalsIgnoreCase(address.getScheme()) && "github.com".equalsIgnoreCase(address.getHost())
				&& (address.getPort() == -1 || address.getPort() == 443);
	}

	/**
	 * Requires that a push, fetch or clone is with a repository on the network.
	 * Given to each of those commands as its transport callback, so the address
	 * checked is the one that is used.
	 *
	 * @param transport the connection git is about to make
	 * @throws IllegalArgumentException if the address is a folder
	 */
	public static void requireNetworkAddress(Transport transport) {
		if (!transport.getURI().isRemote()) {
			throw new IllegalArgumentException(
					"The address of a git remote must be on the network, such as https://host/team/project.git");
		}
	}

	/**
	 * Makes the check that a fetch goes to the address it was given. The settings of
	 * a repository can put another one in its place, such as the folder of another
	 * project, or a server that would get the login. Given to the command as its
	 * transport callback.
	 *
	 * @param address the address the command was given
	 * @return the check, which throws an {@link IllegalArgumentException} for
	 *         another address
	 */
	static TransportConfigCallback requireAddress(String address) {
		return transport -> {
			try {
				if (transport.getURI().equals(new URIish(address))) {
					return;
				}
			} catch (URISyntaxException e) {
				classLogger.debug("Not an address git can use", e);
			}
			throw new IllegalArgumentException("The settings of the repository replace the address git was given");
		};
	}

	/**
	 * Requires that the files of a repository are in its {@code .git} folder, and
	 * not links or a reference to the objects of another repository. Hooks are
	 * skipped, since they are not used here.
	 */
	private static void requireOwnFiles(Path gitFolder) throws IOException {
		Path hooks = gitFolder.resolve(Constants.HOOKS);
		Path alternates = gitFolder.resolve(Constants.OBJECTS).resolve(Constants.INFO_ALTERNATES);
		if (Files.exists(alternates, LinkOption.NOFOLLOW_LINKS)) {
			throw new IOException("The repository uses the objects of another repository");
		}
		Files.walkFileTree(gitFolder, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
				return dir.equals(hooks) ? FileVisitResult.SKIP_SUBTREE : FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink() && !file.equals(hooks)) {
					throw new IOException(
							"The repository has a link in its .git folder: " + gitFolder.relativize(file));
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
				// git removes its lock and temporary files while it works
				if (e instanceof NoSuchFileException) {
					return FileVisitResult.CONTINUE;
				}
				throw e;
			}
		});
	}

	/**
	 * Requires that the settings of a repository name no other file for git to read
	 * or write: more settings, the files to ignore, the attributes of files, or
	 * where to keep cookies.
	 */
	private static void requireOwnSettings(Path gitFolder) throws IOException {
		FileBasedConfig settings = new FileBasedConfig(gitFolder.resolve(Constants.CONFIG).toFile(), FILES_ONLY) {
			@Override
			protected byte[] readIncludedConfig(String path) throws ConfigInvalidException {
				throw new ConfigInvalidException("The settings of the repository include another file");
			}
		};
		try {
			settings.load();
		} catch (ConfigInvalidException e) {
			throw new IOException("The settings of the repository cannot be used", e);
		}

		boolean namesFile = namesFile(settings, ConfigConstants.CONFIG_CORE_SECTION, null,
				ConfigConstants.CONFIG_KEY_EXCLUDESFILE)
				|| namesFile(settings, ConfigConstants.CONFIG_CORE_SECTION, null,
						ConfigConstants.CONFIG_KEY_ATTRIBUTESFILE)
				|| namesFile(settings, HttpConfig.HTTP, null, HttpConfig.COOKIE_FILE_KEY);
		// the cookie file can also be set for one address
		for (String address : settings.getSubsections(HttpConfig.HTTP)) {
			namesFile |= namesFile(settings, HttpConfig.HTTP, address, HttpConfig.COOKIE_FILE_KEY);
		}
		if (namesFile) {
			throw new IOException("The settings of the repository name a file outside its .git folder");
		}
	}

	private static boolean namesFile(Config settings, String section, String subsection, String name) {
		return !ValueUtils.isBlank(settings.getString(section, subsection, name));
	}

	/** Whether an open repository has this git folder and works on this folder. */
	private static boolean isRepositoryOf(Repository repository, Path workFolder, Path gitFolder) throws IOException {
		return isFolder(repository.getDirectory(), gitFolder) && isFolder(repository.getCommonDirectory(), gitFolder)
				&& !repository.isBare() && isFolder(repository.getWorkTree(), workFolder);
	}

	private static boolean isFolder(File file, Path folder) throws IOException {
		return file != null && file.exists() && file.toPath().toRealPath().equals(folder);
	}

	private static UnsupportedOperationException programsDoNotRun() {
		return new UnsupportedOperationException(
				"The programs a git repository names, such as filters, do not run on the server");
	}

	/** Linux and macOS files, without the programs of a repository. */
	private static final class PosixFilesOnly extends FS_POSIX {

		private PosixFilesOnly(FS source) {
			super(source);
		}

		@Override
		public FS newInstance() {
			return new PosixFilesOnly(this);
		}

		@Override
		public File findHook(Repository repository, String hookName) {
			return null;
		}

		@Override
		public ProcessBuilder runInShell(String command, String[] args) {
			throw programsDoNotRun();
		}
	}

	/** Windows files, without the programs of a repository. */
	private static final class WindowsFilesOnly extends FS_Win32 {

		private WindowsFilesOnly(FS source) {
			super(source);
		}

		@Override
		public FS newInstance() {
			return new WindowsFilesOnly(this);
		}

		@Override
		public File findHook(Repository repository, String hookName) {
			return null;
		}

		@Override
		public ProcessBuilder runInShell(String command, String[] args) {
			throw programsDoNotRun();
		}
	}
}
