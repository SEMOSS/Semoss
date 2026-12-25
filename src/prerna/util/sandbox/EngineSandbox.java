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
package prerna.util.sandbox;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.om.Insight;
import prerna.util.SymlinkHelper;
import prerna.util.Utility;

/**
 * The jail of one engine's python process, in the same fakechroot or nono sandbox a user's python
 * gets. The process has its own folder to work in, can use the engine's own folder where it is, and
 * can read the shared python code. It does not see the rest of the server's files or the server's
 * environment. Its network stays open, because most engines exist to call a service.
 *
 * <p>
 * What it downloads, such as a model from Hugging Face, is kept in a cache folder of its own, which
 * outlives the process. Engines do not share one: a cache that one engine can write is code and
 * models that another would load.
 *
 * <p>
 * A caller's files are copied in for the one call that names them; see {@link #newCall(Insight)}.
 */
public final class EngineSandbox implements AutoCloseable {

	private static final Logger classLogger = LogManager.getLogger(EngineSandbox.class);
	private static final AtomicBoolean WARNED_MODE = new AtomicBoolean(false);
	/** The jails in use, to delete when the server stops: its shutdown only closes databases. */
	private static final Set<EngineSandbox> OPEN = ConcurrentHashMap.newKeySet();
	private static final AtomicBoolean HOOK_INSTALLED = new AtomicBoolean(false);
	/** The folder in the SEMOSS home that holds each engine's cache of downloads. */
	private static final String CACHE_FOLDER = "engine-cache";

	private final SymlinkHelper helper;

	private EngineSandbox(SymlinkHelper helper) {
		this.helper = helper;
	}

	/**
	 * Whether engines are jailed: SANDBOX_ENGINES and CHROOT_ENABLE are on, and the sandbox mode has
	 * an engine jail.
	 */
	public static boolean enabled() {
		if (!SandboxSettings.SANDBOX_ENGINES.asBoolean() || !SandboxSettings.chrootEnabled()) {
			return false;
		}
		SandboxSettings.Mode mode = SandboxSettings.mode();
		if (mode == SandboxSettings.Mode.FAKECHROOT || mode == SandboxSettings.Mode.NONO) {
			return true;
		}
		if (WARNED_MODE.compareAndSet(false, true)) {
			classLogger.warn("SANDBOX_ENGINES has no effect with SANDBOX_MODE={}; engines are not jailed", mode);
		}
		return false;
	}

	/**
	 * Makes the jail for one start of an engine's python process.
	 *
	 * @param engineId     the engine
	 * @param engineFolder the engine's own folder, which the process may read and write
	 * @param venvPath     the python executable of the engine's virtual environment, or null
	 * @return the jail, or null when engines are not jailed
	 */
	public static EngineSandbox create(String engineId, String engineFolder, String venvPath) {
		if (!enabled()) {
			return null;
		}
		// the name is kept short: a socket's path in here is limited to about 108 bytes
		String folder = SandboxSettings.CHROOT_DIR.value() + "/eng-" + UUID.randomUUID();
		if (HOOK_INSTALLED.compareAndSet(false, true)) {
			Runtime.getRuntime().addShutdownHook(new Thread(EngineSandbox::deleteOpen, "engine-sandbox-shutdown"));
		}
		EngineSandbox sandbox = new EngineSandbox(new SymlinkHelper(folder));
		OPEN.add(sandbox);
		try {
			sandbox.helper.grantInPlace(engineFolder);
			Path cache = cacheFolder(engineId);
			Files.createDirectories(cache);
			sandbox.helper.setCacheFolder(cache.toString());
			Path venv = sandbox.helper.getSandboxMode() == SandboxSettings.Mode.FAKECHROOT ? venvRoot(venvPath) : null;
			if (venv != null) {
				// nono works the environment's folder out from the executable
				sandbox.helper.grantInPlace(venv.toString());
			}
		} catch (IOException e) {
			sandbox.close();
			throw new IllegalStateException("Could not make the cache folder of engine " + engineId, e);
		} catch (RuntimeException e) {
			sandbox.close();
			throw e;
		}
		classLogger.info("The python process of engine {} is jailed in {} ({})", engineId, folder,
				sandbox.helper.getSandboxMode());
		return sandbox;
	}

	private static Path cacheFolder(String engineId) {
		// not in the engine's own folder, which is exported and pushed to the cloud
		return Paths.get(Utility.childPath(Utility.getBaseFolder() + "/" + CACHE_FOLDER, engineId, "engine id"));
	}

	/** Deletes what an engine downloaded. For an engine that is deleted. */
	public static void deleteCache(String engineId) {
		try {
			Path cache = cacheFolder(engineId);
			if (Files.exists(cache)) {
				FileUtils.deleteDirectory(cache.toFile());
			}
		} catch (IOException | RuntimeException e) {
			classLogger.warn("Could not delete the cache folder of engine {}", engineId, e);
		}
	}

	private static Path venvRoot(String venvPath) {
		Path folder = venvPath == null || venvPath.isBlank() ? null : Paths.get(venvPath).toAbsolutePath().normalize();
		while (folder != null && !Files.exists(folder.resolve("pyvenv.cfg"))) {
			folder = folder.getParent();
		}
		return folder;
	}

	/** The helper to start the process with. */
	public SymlinkHelper helper() {
		return this.helper;
	}

	/** Deletes the jail's folder. The engine's own folder is not in it. */
	@Override
	public void close() {
		OPEN.remove(this);
		this.helper.removeChrootFolder();
	}

	/**
	 * Deletes the jails still in use when the server stops. The web application is unloaded by then
	 * and can load no more classes, so this uses only what is loaded already, not {@link #close()}.
	 */
	private static void deleteOpen() {
		for (EngineSandbox sandbox : OPEN) {
			File jail = new File(sandbox.helper.getUserChrootFolder());
			// NONO_ROOT_DIR can put nono's files outside the jail's folder
			File workspace = sandbox.helper.getSandboxMode() == SandboxSettings.Mode.NONO
					? sandbox.nonoRoot().toFile()
					: jail;
			// a process that is stopping can still write a file
			for (int i = 0; i < 20 && (jail.exists() || workspace.exists()); i++) {
				if (i > 0) {
					try {
						Thread.sleep(100);
					} catch (InterruptedException e) {
						return;
					}
				}
				delete(workspace);
				delete(jail);
			}
		}
	}

	/** Deletes a file or folder. A link is deleted, not what it leads to. */
	private static void delete(File file) {
		if (!Files.isSymbolicLink(file.toPath()) && file.isDirectory()) {
			// the platform's copies in the jail are read-only
			file.setReadable(true);
			file.setWritable(true);
			file.setExecutable(true);
			File[] children = file.listFiles();
			if (children != null) {
				for (File child : children) {
					delete(child);
				}
			}
		}
		file.delete();
	}

	/**
	 * The files of one call to an engine.
	 *
	 * @param sandbox the engine's jail, or null when it has none, and then every path stays as it is
	 * @param insight the insight the call is made from; only files in its folder are copied in for
	 *                {@link Call#lendAll}. Null for none
	 * @return the call's files; close it when the call is over
	 */
	public static Call newCall(EngineSandbox sandbox, Insight insight) {
		return new Call(sandbox, insight);
	}

	/** The folder in the jail, as the server sees it, that holds the files of calls. */
	private Path callsFolder() {
		return this.helper.getSandboxMode() == SandboxSettings.Mode.NONO ? nonoRoot().resolve("rw/calls")
				: Paths.get(this.helper.getUserChrootFolder(), "calls");
	}

	private Path nonoRoot() {
		return NonoWorkspace.rootForUser(SandboxSettings.NONO_ROOT_DIR.configured(),
				this.helper.getUserChrootFolder());
	}

	/** The path the process sees for a file in the jail. */
	private String inside(Path file) {
		if (this.helper.getSandboxMode() == SandboxSettings.Mode.NONO) {
			return file.toString();
		}
		return "/" + Paths.get(this.helper.getUserChrootFolder()).relativize(file);
	}

	/**
	 * Copies of the caller's files for one call. The process works on the copies; what it changed or
	 * added is copied back by {@link #finish()}, and the copies are deleted by {@link #close()}.
	 */
	public static final class Call implements AutoCloseable {

		private final EngineSandbox sandbox;
		private final Path insightFolder;
		private Path folder;
		private NonoTransporter files;
		private final Map<String, String> lent = new LinkedHashMap<>();
		private final Map<Path, Path> outputs = new LinkedHashMap<>();

		private Call(EngineSandbox sandbox, Insight insight) {
			this.sandbox = sandbox;
			this.insightFolder = sandbox == null || insight == null ? null : realPath(insight.getInsightFolder());
		}

		/**
		 * Copies in every file and folder of the caller's insight that a value names by its full path,
		 * and returns the value with the paths the process sees. A path there that does not exist yet
		 * is one for the process to write to.
		 *
		 * @param value a call's parameter: text, or a list or map of values
		 * @return the value to send
		 */
		public Object lendAll(Object value) {
			if (this.insightFolder == null) {
				return value;
			}
			if (value instanceof Map<?, ?> map) {
				Map<Object, Object> changed = new LinkedHashMap<>();
				map.forEach((k, v) -> changed.put(k, lendAll(v)));
				return changed;
			}
			if (value instanceof List<?> list) {
				List<Object> changed = new ArrayList<>(list.size());
				list.forEach(v -> changed.add(lendAll(v)));
				return changed;
			}
			if (value instanceof String text && text.startsWith("/")) {
				Path real = realPath(text);
				// a link in the insight that leads out of it is not followed
				if (real != null && real.startsWith(this.insightFolder)) {
					return lend(new File(text));
				}
				Path parent = real == null ? realPath(new File(text).getParent()) : null;
				if (parent != null && parent.startsWith(this.insightFolder) && !Files.isSymbolicLink(Paths.get(text))) {
					// a file for the engine to make
					return output(text);
				}
			}
			return value;
		}

		/**
		 * Copies one file or folder in, whoever it belongs to. For files the platform chose.
		 *
		 * @param file the file on the server
		 * @return the path the process sees
		 */
		public String lend(File file) {
			String path = Utility.normalizePath(file.getAbsolutePath());
			if (this.sandbox == null) {
				return path;
			}
			return this.lent.computeIfAbsent(path, host -> {
				open();
				if (!this.files.transport(host)) {
					throw new IllegalStateException("Could not give the engine the file " + file.getName());
				}
				return this.sandbox.inside(Paths.get(this.files.resolveSandboxPath(host)));
			});
		}

		/**
		 * A place for the process to write a file the platform reads afterwards.
		 *
		 * @param hostFile where the file goes on the server
		 * @return the path to send
		 */
		public String output(String hostFile) {
			if (this.sandbox == null) {
				return hostFile;
			}
			open();
			Path file = this.folder.resolve("out" + this.outputs.size()).resolve(Paths.get(hostFile).getFileName());
			try {
				Files.createDirectories(file.getParent());
			} catch (IOException e) {
				throw new IllegalStateException("Could not make a folder for the engine's output", e);
			}
			this.outputs.put(file, Paths.get(hostFile));
			String path = this.sandbox.inside(file);
			this.lent.put(hostFile, path);
			return path;
		}

		/** Copies back what the process changed or added. Links it made are not followed. */
		public void finish() {
			if (this.files == null) {
				return;
			}
			try {
				this.files.syncBackAll();
				for (Map.Entry<Path, Path> output : this.outputs.entrySet()) {
					if (Files.isRegularFile(output.getKey(), LinkOption.NOFOLLOW_LINKS)) {
						Files.copy(output.getKey(), output.getValue(), StandardCopyOption.REPLACE_EXISTING,
								LinkOption.NOFOLLOW_LINKS);
					}
				}
			} catch (IOException e) {
				throw new IllegalStateException("Could not copy back the files the engine wrote", e);
			}
		}

		/** What the process returned, with the server's paths in place of the copies'. */
		public Object restorePaths(Object result) {
			if (this.lent.isEmpty()) {
				return result;
			}
			if (result instanceof Map<?, ?> map) {
				Map<Object, Object> changed = new LinkedHashMap<>();
				map.forEach((k, v) -> changed.put(k, restorePaths(v)));
				return changed;
			}
			if (result instanceof List<?> list) {
				List<Object> changed = new ArrayList<>(list.size());
				list.forEach(v -> changed.add(restorePaths(v)));
				return changed;
			}
			if (result instanceof String text) {
				for (Map.Entry<String, String> path : this.lent.entrySet()) {
					text = text.replace(path.getValue(), path.getKey());
				}
				return text;
			}
			return result;
		}

		private void open() {
			if (this.files != null) {
				return;
			}
			this.folder = this.sandbox.callsFolder().resolve(Utility.getRandomString(8));
			try {
				this.files = new NonoTransporter(new NonoWorkspace(this.folder, this.folder.resolve("io")));
			} catch (IOException e) {
				throw new IllegalStateException("Could not make a folder for the engine's files", e);
			}
		}

		@Override
		public void close() {
			if (this.folder != null) {
				FileUtils.deleteQuietly(this.folder.toFile());
			}
		}

		private static Path realPath(String path) {
			try {
				return path == null ? null : Paths.get(path).toRealPath();
			} catch (IOException | RuntimeException e) {
				return null;
			}
		}
	}
}
