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

import java.io.File;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.security.SensitiveKeys;
import prerna.util.sql.CallerJdbcUrl;

/**
 * Static factory class whose methods replace direct file-API calls in bytecode
 * loaded by {@link SemossClassLoader}. All path-accepting APIs are funnelled
 * through {@link #sanitize(String)}, which enforces the per-user sandbox root.
 *
 * <h3>Per-user sandbox</h3>
 * <p>
 * Each user execution thread must set its chroot path before invoking any
 * reactor code and clear it afterward:
 * 
 * <pre>{@code
 * 
 * SandboxedJavaExecution.setSandboxRootForCurrentThread(user.getUserSymlinkHelper().getUserChrootFolder());
 * try {
 * 	// run reactor code
 * } finally {
 * 	SandboxedJavaExecution.clearSandboxRootForCurrentThread();
 * }
 * }</pre>
 * 
 * A global fallback can be set via {@link #setGlobalSandboxRoot(String)} for
 * contexts where no thread-local has been configured.
 *
 * <h3>Symlink support</h3>
 * <p>
 * A path is checked after {@link Path#normalize()}, so {@code ../} steps are
 * worked out first. The links the platform places inside the chroot, such as
 * those to the projects of the user, are followed when a file is opened. The
 * class loader turns {@code Files.createSymbolicLink()} in reactor code into
 * {@link #blockSymlinkCreation()}.
 */
public final class SandboxedJavaExecution {

	private static final Logger classLogger = LogManager.getLogger(SandboxedJavaExecution.class);

	/**
	 * How long to wait before saying again that chroot is off.
	 */
	private static final long CHROOT_OFF_WARNING_GAP_MILLIS = 60_000L;

	/**
	 * When the chroot warning was last logged, in milliseconds, or 0 for never.
	 */
	static final AtomicLong CHROOT_OFF_LAST_WARNED = new AtomicLong();

	/**
	 * Per-thread chroot root (set by the executor before running reactor code).
	 * Takes precedence over the global fallback.
	 */
	private static final ThreadLocal<String> THREAD_SANDBOX_ROOT = new ThreadLocal<>();

	/**
	 * Global fallback root used when no thread-local has been set, or {@code null}
	 * for none.
	 */
	private static volatile String globalSandboxRoot = null;

	// ------------------------------------------------------------------ System
	// property allowlist

	/**
	 * Standard JDK system properties that are safe to expose to reactor code. These
	 * carry no credentials and do not reveal sensitive server paths. The set is
	 * intentionally conservative - add to {@link #PLATFORM_PROPERTIES} for anything
	 * not listed here.
	 */
	static final Set<String> DEFAULT_SAFE_PROPERTIES = Collections
			.unmodifiableSet(new java.util.HashSet<>(java.util.Arrays.asList(
					// Java runtime identity
					"java.version", "java.specification.version", "java.class.version", "java.vendor",
					"java.vendor.url", "java.vm.version", "java.vm.vendor", "java.vm.name",
					// OS identity
					"os.name", "os.arch", "os.version",
					// Path / encoding conventions (safe - no server-specific paths)
					"file.separator", "path.separator", "line.separator", "file.encoding", "sun.jnu.encoding",
					// Temp dir, which reactors may need; a file opened below it follows the same
					// path rule as any other
					"java.io.tmpdir",
					// TLS protocol & cipher configuration (not credentials or keystore paths)
					"https.protocols", "https.cipherSuites", "jdk.tls.client.protocols", "jdk.tls.server.protocols",
					"jdk.tls.disabledAlgorithms", "jdk.tls.legacyAlgorithms", "javax.net.ssl.sessionCacheSize",
					"javax.net.ssl.sessionTimeout", "sun.security.ssl.allowUnsafeRenegotiation",
					"sun.security.ssl.allowLegacyHelloMessages"
			// NOT included (sensitive or reveal server topology):
			// user.home, user.dir, user.name
			// java.home, java.class.path, java.library.path
			// javax.net.ssl.trustStore/keyStore (paths)
			// javax.net.ssl.trustStorePassword/keyStorePassword (credentials)
			)));

	/**
	 * Platform-injected additional properties, populated via
	 * {@link #addPlatformProperties(Map)} at startup or classloader construction.
	 *
	 * <p>
	 * Map semantics:
	 * <ul>
	 * <li>Key present, value non-null -> return the provided value directly
	 * (platform override, reactor never sees the real system property).</li>
	 * <li>Key present, value null -> delegate to {@code System.getProperty(key)}
	 * (allow-list the key, expose its real value).</li>
	 * </ul>
	 */
	private static final Map<String, String> PLATFORM_PROPERTIES = new ConcurrentHashMap<>();

	private SandboxedJavaExecution() {
	}

	// -------------------------------------------------------- Platform properties

	/**
	 * Registers additional system properties that reactor code is permitted to
	 * read. Call this once at startup or from a classloader constructor before any
	 * reactor code is loaded.
	 *
	 * <p>
	 * Map semantics - for each entry:
	 * <ul>
	 * <li>Non-null value: reactor code always receives this value for the key,
	 * regardless of what {@code System.getProperty} returns (platform
	 * override).</li>
	 * <li>Null value: the real {@code System.getProperty(key)} value is returned
	 * (allow-list the key, expose its actual value).</li>
	 * </ul>
	 *
	 * @param properties additional properties to expose; {@code null} is ignored
	 */
	public static void addPlatformProperties(Map<String, String> properties) {
		if (properties != null) {
			PLATFORM_PROPERTIES.putAll(properties);
		}
	}

	/**
	 * Sandboxed replacement for {@code System.getProperty(String)}. Returns the
	 * property value if the key is in {@link #DEFAULT_SAFE_PROPERTIES} or was
	 * registered via {@link #addPlatformProperties}, otherwise {@code null}.
	 *
	 * @param key the name of the property, or null
	 * @return the value, or null when the property is not set or not allowed
	 */
	public static String sandboxedGetProperty(String key) {
		if (key == null) {
			return null;
		}
		if (PLATFORM_PROPERTIES.containsKey(key)) {
			String override = PLATFORM_PROPERTIES.get(key);
			return override != null ? override : System.getProperty(key);
		}
		if (DEFAULT_SAFE_PROPERTIES.contains(key)) {
			return System.getProperty(key);
		}
		return null;
	}

	/**
	 * Sandboxed replacement for {@code System.getProperty(String, String)}. Returns
	 * the property value when the key is allowed, otherwise {@code defaultValue}.
	 *
	 * @param key          the name of the property, or null
	 * @param defaultValue what to return when the property is not set or not
	 *                     allowed
	 * @return the value or the default
	 */
	public static String sandboxedGetProperty(String key, String defaultValue) {
		if (key == null) {
			return defaultValue;
		}
		if (PLATFORM_PROPERTIES.containsKey(key)) {
			String override = PLATFORM_PROPERTIES.get(key);
			if (override != null) {
				return override;
			}
			String real = System.getProperty(key);
			return real != null ? real : defaultValue;
		}
		if (DEFAULT_SAFE_PROPERTIES.contains(key)) {
			String real = System.getProperty(key);
			return real != null ? real : defaultValue;
		}
		return defaultValue;
	}

	/**
	 * Sandboxed replacement for {@code Utility.getDIHelperProperty(String)}.
	 * Returns the RDF_Map value, or null for every key the RDF_Map editor hides:
	 * the secret keys of {@link SensitiveKeys#isSensitiveKey(String)} and the
	 * secret store and keystore settings.
	 *
	 * @param key the RDF_Map key
	 * @return the value, or null for a hidden or missing key
	 */
	public static String sandboxedPlatformProperty(String key) {
		if (key == null || DIHelper.containsSensitiveKey(key)) {
			return null;
		}
		return Utility.getDIHelperProperty(key);
	}

	/**
	 * Sandboxed replacement for {@code Utility.loadProperties(String)}: reads the
	 * file under the same path rule as {@link #file(String)}.
	 *
	 * @param filePath the properties file
	 * @return its values, empty when the file cannot be read
	 */
	public static Properties sandboxedLoadProperties(String filePath) {
		return Utility.loadProperties(filePath == null ? null : sanitize(filePath));
	}

	/**
	 * Sandboxed replacement for {@code Utility.loadProperties(File)}: reads the
	 * file under the same path rule as {@link #file(String)}.
	 *
	 * @param file the properties file
	 * @return its values, empty when the file cannot be read
	 */
	public static Properties sandboxedLoadProperties(File file) {
		return Utility.loadProperties(file == null ? null : new File(sanitize(file.getPath())));
	}

	// ------------------------------------------------------------------ Setup

	/**
	 * Sets the sandbox root for the <em>current thread</em> to the given user
	 * chroot path. Must be matched with {@link #clearSandboxRootForCurrentThread()}
	 * in a {@code finally} block, or with setting the root the thread had before
	 * where one piece of reactor code can run inside another.
	 *
	 * <p>
	 * Typical call site - the executor that launches reactor code:
	 * 
	 * <pre>{@code
	 * SandboxedJavaExecution.setSandboxRootForCurrentThread(user.getUserSymlinkHelper().getUserChrootFolder());
	 * }</pre>
	 *
	 * @param chrootPath absolute path to the user's chroot directory, or null for
	 *                   none
	 */
	public static void setSandboxRootForCurrentThread(String chrootPath) {
		if (chrootPath == null) {
			THREAD_SANDBOX_ROOT.remove();
		} else {
			THREAD_SANDBOX_ROOT.set(Path.of(chrootPath).toAbsolutePath().normalize().toString());
		}
	}

	/**
	 * Removes the thread-local sandbox root. Always call this in a {@code finally}
	 * block after reactor code finishes, so the next work on the same thread starts
	 * without it.
	 */
	public static void clearSandboxRootForCurrentThread() {
		THREAD_SANDBOX_ROOT.remove();
	}

	/**
	 * The sandbox root set on the current thread, without the global fallback, so
	 * work handed to another thread can open files in the same folder, and a nested
	 * run can put it back.
	 *
	 * @return the user's chroot folder, or null when none is set on this thread
	 */
	public static String sandboxRootForCurrentThread() {
		return THREAD_SANDBOX_ROOT.get();
	}

	/**
	 * Sets a global sandbox root used as a fallback when no thread-local root has
	 * been configured.
	 *
	 * @param root absolute path to the sandbox root, or null for none
	 */
	public static void setGlobalSandboxRoot(String root) {
		globalSandboxRoot = root == null ? null : Path.of(root).toAbsolutePath().normalize().toString();
	}

	/**
	 * Finds the sandbox root for the current thread: the thread-local value if set,
	 * otherwise the global fallback.
	 *
	 * @return the root, or null when neither is set
	 */
	private static String getEffectiveSandboxRoot() {
		String threadRoot = THREAD_SANDBOX_ROOT.get();
		return threadRoot != null ? threadRoot : globalSandboxRoot;
	}

	// ----------------------------------------------------------- Core sanitize

	/**
	 * Resolves {@code rawPath} inside the effective sandbox root and returns the
	 * normalized path string ready for use in I/O operations.
	 *
	 * <p>
	 * Security guarantee: the normalized path starts with the sandbox root, and
	 * still does after {@link Utility#normalizePath(String)}, which platform
	 * helpers tidy a path with once more. An absolute path outside the root is read
	 * as one from the root, as in a real chroot. Links are followed by the
	 * operating system when the file is opened.
	 *
	 * @param rawPath path as provided by reactor code
	 * @return sanitized path, or the path as given when chroot is off
	 * @throws SecurityException if the path leads out of the sandbox root, or the
	 *                           thread has no root while chroot is on
	 */
	static String sanitize(String rawPath) {
		String root = getEffectiveSandboxRoot();
		if (root == null) {
			if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
				throw new SecurityException("File access in a project reactor needs the user's folder, which this "
						+ "thread does not have; do the file work on the thread that runs the reactor");
			}
			warnChrootOff();
			return rawPath;
		}
		Path base = Path.of(root);
		Path raw = Path.of(rawPath).normalize();
		Path resolved;
		if (raw.isAbsolute()) {
			if (raw.startsWith(root)) {
				// Already within the sandbox (e.g. from File.getAbsolutePath() on a
				// previously sandboxed File) - use as-is.
				resolved = raw;
			} else {
				// Absolute path outside the sandbox root - treat as chroot-relative,
				// mirroring real chroot behaviour where "/" is the sandbox root.
				String relative = raw.toString().substring(1); // strip leading /
				resolved = relative.isEmpty() ? base : base.resolve(relative).normalize();
			}
		} else {
			resolved = base.resolve(rawPath).normalize();
		}
		if (!resolved.startsWith(root) || !staysInsideWhenTidied(root, resolved)) {
			throw new SecurityException("Path escape attempt blocked by project reactor sandbox: " + rawPath);
		}
		return resolved.toString();
	}

	/**
	 * Checks a path as a platform helper sees it. {@link Utility#normalizePath}
	 * turns full-width dots and slashes into plain ones, so a folder name made of
	 * them becomes a step up.
	 *
	 * @param root     the sandbox root
	 * @param resolved the path below it
	 * @return whether the tidied path is still inside the root
	 */
	private static boolean staysInsideWhenTidied(String root, Path resolved) {
		try {
			return Path.of(Utility.normalizePath(resolved.toString())).startsWith(Utility.normalizePath(root));
		} catch (IllegalArgumentException e) {
			classLogger.debug("The path climbs above the root folder once it is tidied", e);
			return false;
		}
	}

	/**
	 * Logs, at most once a minute, that a project reactor used a file path while
	 * chroot is off. The reactor still runs, which is what a developer machine
	 * needs; the path is used as given.
	 */
	private static void warnChrootOff() {
		long now = System.currentTimeMillis();
		long last = CHROOT_OFF_LAST_WARNED.get();
		if ((last == 0 || now - last >= CHROOT_OFF_WARNING_GAP_MILLIS)
				&& CHROOT_OFF_LAST_WARNED.compareAndSet(last, now)) {
			classLogger.warn(
					"A project reactor used a file path while {} is off, so the path is used as given and is not "
							+ "kept inside the user's folder. This would typically require {} to be enabled for security.",
					Constants.CHROOT_ENABLE, Constants.CHROOT_ENABLE);
		}
	}

	// ------------------------------------------------------------------ File

	/**
	 * Sandboxed replacement for {@code new File(String)}. All the methods of this
	 * class that take a path use this rule: a path that is not below the sandbox
	 * root yet is read from there, also when it is absolute.
	 *
	 * @param path the path the project passed
	 * @return the file inside the sandbox root
	 * @throws SecurityException if the path leads out of the sandbox root
	 */
	public static File file(String path) {
		return new File(sanitize(path));
	}

	/**
	 * Sandboxed replacement for {@code new File(String, String)}.
	 *
	 * @param parent the path of the folder, or null to use the child path alone
	 * @param child  the path in it
	 * @return the file inside the sandbox root
	 * @throws SecurityException if the path leads out of the sandbox root
	 */
	public static File file(String parent, String child) {
		if (parent == null) {
			return file(child);
		}
		return new File(sanitize(parent + File.separator + child));
	}

	/**
	 * Sandboxed replacement for {@code new File(File, String)}.
	 *
	 * @param parent the folder, or null to use the child path alone
	 * @param child  the path in it
	 * @return the file inside the sandbox root
	 * @throws SecurityException if the path leads out of the sandbox root
	 */
	public static File file(File parent, String child) {
		if (parent == null) {
			return file(child);
		}
		return new File(sanitize(parent.getAbsolutePath() + File.separator + child));
	}

	/**
	 * Sandboxed replacement for {@code new File(URI)}, which uses the path of the
	 * address alone.
	 *
	 * @param uri the address of the file
	 * @return the file inside the sandbox root
	 * @throws SecurityException if the path leads out of the sandbox root
	 */
	public static File file(URI uri) {
		return new File(sanitize(uri.getPath()));
	}

	/**
	 * Strips the chroot prefix from an absolute path string, returning the
	 * chroot-relative form. E.g. {@code /chroot/user123/data.txt} becomes
	 * {@code /data.txt}. If no sandbox root is active or the path is not under the
	 * root, the value is returned unchanged.
	 *
	 * @param abs the absolute path
	 * @return the path as reactor code sees it
	 */
	private static String stripChrootPrefix(String abs) {
		String root = getEffectiveSandboxRoot();
		if (root == null || !abs.startsWith(root)) {
			return abs;
		}
		String stripped = abs.substring(root.length());
		return stripped.isEmpty() ? "/" : stripped;
	}

	/**
	 * Sandboxed replacement for {@code File.getAbsolutePath()}.
	 *
	 * @param file the file the project holds
	 * @return its absolute path, seen from the sandbox root
	 */
	public static String sandboxedGetAbsolutePath(File file) {
		return stripChrootPrefix(file.getAbsolutePath());
	}

	/**
	 * Sandboxed replacement for {@code File.getCanonicalPath()}.
	 *
	 * @param file the file the project holds
	 * @return its canonical path, seen from the sandbox root when it is below it
	 * @throws java.io.IOException when the canonical path cannot be worked out
	 */
	public static String sandboxedGetCanonicalPath(File file) throws java.io.IOException {
		return stripChrootPrefix(file.getCanonicalPath());
	}

	/**
	 * Sandboxed replacement for {@code File.toPath()}.
	 *
	 * @param file the file the project holds
	 * @return its absolute path, seen from the sandbox root
	 */
	public static Path sandboxedFileToPath(File file) {
		return Path.of(stripChrootPrefix(file.getAbsolutePath()));
	}

	/**
	 * Sandboxed replacement for {@code File.getParentFile()}. Returns {@code null}
	 * if the parent would be outside the chroot root, matching the natural JVM
	 * behaviour when {@code getParentFile()} is called on a filesystem root.
	 *
	 * @param file the file the project holds
	 * @return its folder, or null
	 */
	public static File sandboxedGetParentFile(File file) {
		File parent = file.getAbsoluteFile().getParentFile();
		if (parent == null) {
			return null;
		}
		String root = getEffectiveSandboxRoot();
		if (root == null) {
			return parent;
		}
		return parent.toPath().normalize().startsWith(root) ? parent : null;
	}

	/**
	 * Sandboxed replacement for {@code File.getParent()}. Returns {@code null} if
	 * the parent would be outside the chroot root.
	 *
	 * @param file the file the project holds
	 * @return the path of its folder on the server, or null
	 */
	public static String sandboxedGetParent(File file) {
		File parent = sandboxedGetParentFile(file);
		return parent != null ? parent.getPath() : null;
	}

	// -------------------------------------------------------- FileInputStream

	/**
	 * Sandboxed replacement for {@code new FileInputStream(String)}.
	 *
	 * @param path the file to read
	 * @return a stream that the caller closes
	 * @throws FileNotFoundException when the file does not exist or cannot be read
	 * @throws SecurityException     if the path leads out of the sandbox root
	 */
	public static FileInputStream fileInputStream(String path) throws FileNotFoundException {
		return new FileInputStream(sanitize(path));
	}

	/**
	 * Sandboxed replacement for {@code new FileInputStream(File)}.
	 *
	 * @param file the file to read
	 * @return a stream that the caller closes
	 * @throws FileNotFoundException when the file does not exist or cannot be read
	 * @throws SecurityException     if the path leads out of the sandbox root
	 */
	public static FileInputStream fileInputStream(File file) throws FileNotFoundException {
		return new FileInputStream(sanitize(file.getAbsolutePath()));
	}

	/**
	 * Opens a descriptor as it is, since it carries no path to check.
	 *
	 * @param fd the open file
	 * @return a stream that reads from it
	 */
	public static FileInputStream fileInputStream(FileDescriptor fd) {
		return new FileInputStream(fd);
	}

	// ------------------------------------------------------- FileOutputStream

	/**
	 * Sandboxed replacement for {@code new FileOutputStream(String)}. A file that
	 * exists is emptied first.
	 *
	 * @param path the file to write
	 * @return a stream that the caller closes
	 * @throws FileNotFoundException when the file cannot be made or written
	 * @throws SecurityException     if the path leads out of the sandbox root
	 */
	public static FileOutputStream fileOutputStream(String path) throws FileNotFoundException {
		return new FileOutputStream(sanitize(path));
	}

	/**
	 * Sandboxed replacement for {@code new FileOutputStream(String, boolean)}.
	 *
	 * @param path   the file to write
	 * @param append whether to write after what the file holds, instead of emptying
	 *               it first
	 * @return a stream that the caller closes
	 * @throws FileNotFoundException when the file cannot be made or written
	 * @throws SecurityException     if the path leads out of the sandbox root
	 */
	public static FileOutputStream fileOutputStream(String path, boolean append) throws FileNotFoundException {
		return new FileOutputStream(sanitize(path), append);
	}

	/**
	 * Sandboxed replacement for {@code new FileOutputStream(File)}. A file that
	 * exists is emptied first.
	 *
	 * @param file the file to write
	 * @return a stream that the caller closes
	 * @throws FileNotFoundException when the file cannot be made or written
	 * @throws SecurityException     if the path leads out of the sandbox root
	 */
	public static FileOutputStream fileOutputStream(File file) throws FileNotFoundException {
		return new FileOutputStream(sanitize(file.getAbsolutePath()));
	}

	/**
	 * Sandboxed replacement for {@code new FileOutputStream(File, boolean)}.
	 *
	 * @param file   the file to write
	 * @param append whether to write after what the file holds, instead of emptying
	 *               it first
	 * @return a stream that the caller closes
	 * @throws FileNotFoundException when the file cannot be made or written
	 * @throws SecurityException     if the path leads out of the sandbox root
	 */
	public static FileOutputStream fileOutputStream(File file, boolean append) throws FileNotFoundException {
		return new FileOutputStream(sanitize(file.getAbsolutePath()), append);
	}

	/**
	 * Opens a descriptor as it is, since it carries no path to check.
	 *
	 * @param fd the open file
	 * @return a stream that writes to it
	 */
	public static FileOutputStream fileOutputStream(FileDescriptor fd) {
		return new FileOutputStream(fd);
	}

	// ------------------------------------------------------- Paths / Path NIO

	/**
	 * Sandboxed replacement for {@code Paths.get(String, String...)}. The varargs
	 * array is already constructed by the caller's bytecode.
	 *
	 * @param first the path, or the first part of it
	 * @param more  the other parts, or null
	 * @return the path inside the sandbox root
	 * @throws SecurityException if the path leads out of the sandbox root
	 */
	public static Path pathsGet(String first, String[] more) {
		String raw = (more == null || more.length == 0) ? first : Paths.get(first, more).toString();
		return Path.of(sanitize(raw));
	}

	/**
	 * Sandboxed replacement for {@code Path.of(String, String...)}.
	 *
	 * @param first the path, or the first part of it
	 * @param more  the other parts, or null
	 * @return the path inside the sandbox root
	 * @throws SecurityException if the path leads out of the sandbox root
	 */
	public static Path pathOf(String first, String[] more) {
		return pathsGet(first, more);
	}

	// ---------------------------------------------------------- Blocked APIs

	/**
	 * Replacement for a call project reactors cannot make, such as
	 * {@code System.loadLibrary} - always throws.
	 *
	 * @param method the method that was called
	 * @throws SecurityException always
	 */
	public static void blockCall(String method) {
		throw new SecurityException(method + " is not permitted in project reactors");
	}

	/** Replacement for {@code Runtime.exec(...)} - always throws. */
	public static void blockRuntimeExec() {
		throw new SecurityException("Runtime.exec() is not permitted in project reactors");
	}

	/**
	 * Replacement for {@code System.exit()} and {@code Runtime.halt()} - always
	 * throws.
	 */
	public static void blockExit() {
		throw new SecurityException("System.exit() / Runtime.halt() is not permitted in project reactors");
	}

	// ------------------------------------------------------------- Path values

	/**
	 * A file a project's code is about to use or hand to the JDK, the platform or a
	 * shared library, under the same path rule as {@link #file(String)}.
	 *
	 * @param file the file the project holds
	 * @return the same file when it is inside the user's folder or no folder is
	 *         set, otherwise the file at that path inside the user's folder
	 */
	public static File sandboxedFileValue(File file) {
		if (file == null) {
			return null;
		}
		String sandboxed = sanitize(file.getPath());
		return sandboxed.equals(file.getPath()) ? file : new File(sandboxed);
	}

	/**
	 * A path a project's code is about to hand to the JDK, the platform or a shared
	 * library, under the same path rule as {@link #file(String)}. A path inside
	 * another file system, such as an open zip file, is left as it is.
	 *
	 * @param path the path the project holds
	 * @return the same path when it is inside the user's folder or no folder is
	 *         set, otherwise that path inside the user's folder
	 */
	public static Path sandboxedPathValue(Path path) {
		if (path == null || path.getFileSystem() != FileSystems.getDefault()) {
			return path;
		}
		String sandboxed = sanitize(path.toString());
		return sandboxed.equals(path.toString()) ? path : Path.of(sandboxed);
	}

	/**
	 * A URL a project's code is about to hand to the JDK, the platform or a shared
	 * library, which would fetch what it names: it has to be a local file, and
	 * follows the same path rule as {@link #file(String)}. Any other address is
	 * fetched with HttpHelperUtility, which applies the request lists.
	 *
	 * @param url the URL the project holds
	 * @return the same URL when it names a file inside the user's folder or no
	 *         folder is set, otherwise the URL of that path inside the user's
	 *         folder
	 * @throws SecurityException if the URL names anything but a local file
	 */
	public static URL sandboxedUrlValue(URL url) {
		if (url == null) {
			return null;
		}
		if (!"file".equalsIgnoreCase(url.getProtocol())) {
			throw new SecurityException("A URL handed to another class in a project reactor has to be a local file; "
					+ "fetch '" + url.getProtocol() + "' addresses with HttpHelperUtility");
		}
		try {
			String path = new File(url.toURI()).getPath();
			String sandboxed = sanitize(path);
			return sandboxed.equals(path) ? url : new File(sandboxed).toURI().toURL();
		} catch (URISyntaxException | MalformedURLException | IllegalArgumentException e) {
			throw new SecurityException("Not a local file: " + url, e);
		}
	}

	/**
	 * The address of a zip or jar file a project's code is about to open as a file
	 * system, such as {@code jar:file:/data/archive.zip}: the file follows the same
	 * path rule as {@link #file(String)}.
	 *
	 * @param uri the address the project passed
	 * @return the same address when the file is inside the user's folder or no
	 *         folder is set, otherwise the address of that path inside the user's
	 *         folder
	 * @throws SecurityException if the address names anything but a zip or jar file
	 *                           on the local disk
	 */
	public static URI sandboxedFileSystemUri(URI uri) {
		if (uri == null) {
			return null;
		}
		String address = uri.toString();
		int inside = address.indexOf("!/");
		String archive = inside < 0 ? address : address.substring(0, inside);
		if (!archive.regionMatches(true, 0, "jar:file:", 0, 9)) {
			throw new SecurityException(
					"Only a zip or jar file on the local disk can be opened as a file system in project reactors");
		}
		try {
			String path = new File(URI.create(archive.substring(4))).getPath();
			String sandboxed = sanitize(path);
			if (sandboxed.equals(path)) {
				return uri;
			}
			return URI.create("jar:" + new File(sandboxed).toURI() + (inside < 0 ? "" : address.substring(inside)));
		} catch (IllegalArgumentException e) {
			throw new SecurityException("Not a zip or jar file on the local disk: " + address, e);
		}
	}

	/**
	 * A path a project's code handed to a platform helper, under the same path rule
	 * as {@link #file(String)}.
	 *
	 * @param path the path the project passed
	 * @return the path inside the user's folder when one is set, otherwise the same
	 *         path
	 */
	public static String sandboxedPath(String path) {
		return path == null ? null : sanitize(path);
	}

	/**
	 * The paths a project's code handed to a platform helper as one list, such as
	 * the files to attach to an email, each under the same path rule as
	 * {@link #file(String)}.
	 *
	 * @param paths the paths the project passed, or null
	 * @return a new list with the path of each inside the user's folder when one is
	 *         set, otherwise with the same paths
	 */
	public static String[] sandboxedPaths(String[] paths) {
		if (paths == null) {
			return null;
		}
		String[] sandboxed = new String[paths.length];
		for (int i = 0; i < paths.length; i++) {
			sandboxed[i] = sandboxedPath(paths[i]);
		}
		return sandboxed;
	}

	/**
	 * A path a project's code handed to an engine or a query structure, under the
	 * same path rule as {@link #file(String)}. The platform may name the file to
	 * the user's Python or R process, which sees the user's folder as the root, and
	 * a folder the user works in has the same path there as on the server. Such a
	 * path is given back as the server has it, so both sides reach the same file.
	 *
	 * @param path the path the project passed
	 * @return the path on the server when it leads to the same file as the path
	 *         inside the user's folder, otherwise the path inside the user's folder
	 */
	public static String sandboxedSharedPath(String path) {
		if (path == null) {
			return null;
		}
		String sandboxed = sanitize(path);
		String shared = stripChrootPrefix(sandboxed);
		if (shared.equals(sandboxed)) {
			return sandboxed;
		}
		// The file may be one the call creates, so the nearest folder that exists
		// decides whether both paths lead to the same place
		Path insideFolder = Path.of(sandboxed);
		Path onServer = Path.of(shared);
		while (insideFolder != null && onServer != null && !Files.exists(insideFolder)) {
			insideFolder = insideFolder.getParent();
			onServer = onServer.getParent();
		}
		try {
			if (insideFolder != null && onServer != null && Files.isSameFile(insideFolder, onServer)) {
				return shared;
			}
		} catch (IOException e) {
			classLogger.debug("No file {} on the server beside the one in the user's folder", shared, e);
		}
		return sandboxed;
	}

	/**
	 * The paths a project's code handed to an engine as one list, such as the
	 * documents to add to a vector database, each under the same rule as
	 * {@link #sandboxedSharedPath(String)}.
	 *
	 * @param paths the paths or files the project passed, or null
	 * @return a new list with the path of each, and any other entry as it is
	 */
	public static List<?> sandboxedSharedPaths(List<?> paths) {
		if (paths == null) {
			return null;
		}
		List<Object> sandboxed = new ArrayList<>(paths.size());
		for (Object path : paths) {
			sandboxed.add(switch (path) {
			case String text -> sandboxedSharedPath(text);
			case File file -> new File(sandboxedSharedPath(file.getPath()));
			case Path value -> Path.of(sandboxedSharedPath(value.toString()));
			case null, default -> path;
			});
		}
		return sandboxed;
	}

	/**
	 * A JDBC URL a project's code handed to the platform, whose H2 and SQLite
	 * drivers open a database in a file. The file follows the same rule as
	 * {@link #sandboxedSharedPath(String)}. A URL to a database server keeps SQL
	 * from using files of this server, see
	 * {@link CallerJdbcUrl#withLocalFilesOff(String)}.
	 *
	 * @param url the URL the project passed
	 * @return the URL to connect to
	 * @throws SecurityException if the URL has a setting that runs code or uses a
	 *                           file
	 */
	public static String sandboxedJdbcUrl(String url) {
		try {
			return CallerJdbcUrl
					.withLocalFilesOff(CallerJdbcUrl.withFile(url, SandboxedJavaExecution::sandboxedSharedPath));
		} catch (IllegalArgumentException e) {
			throw new SecurityException(e.getMessage() + " in project reactors", e);
		}
	}

	/**
	 * Replacement for {@code System.setProperty/clearProperty/setProperties} -
	 * always throws.
	 */
	public static void blockSystemMutation() {
		throw new SecurityException("Modifying JVM system properties is not permitted in project reactors");
	}

	/** Replacement for {@code Files.createSymbolicLink()} - always throws. */
	public static void blockSymlinkCreation() {
		throw new SecurityException("Creating symbolic links is not permitted in project reactors");
	}

	/** Replacement for {@code FileChannel.open()} - always throws. */
	public static void blockFileChannel() {
		throw new SecurityException("FileChannel.open() is not permitted in project reactors");
	}

	/**
	 * Replacement for {@code URL.openStream()} / {@code URL.openConnection()} -
	 * always throws.
	 */
	public static void blockNetworkAccess() {
		throw new SecurityException("Network access is not permitted in project reactors");
	}

	/**
	 * Fallback when a constructor overload of a sandboxed type has no explicit
	 * factory mapping - always throws.
	 */
	public static void blockUnknownConstructor() {
		throw new SecurityException(
				"Constructor overload not supported in project reactor sandbox - use a mapped overload");
	}
}
