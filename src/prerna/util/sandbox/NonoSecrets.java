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

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.project.api.IProject;
import prerna.util.Utility;
import prerna.util.openshell.OpenShellSecrets;

/**
 * Brokers project {@code SANDBOX_SECRETS} through {@code nono}'s built-in TLS-intercepting proxy
 * using phantom (ghost) tokens, and writes Linux hardening profiles that block host {@code /tmp}
 * writes ({@code system_write_linux}).
 *
 * <p>
 * The real secret values are written atomically as {@code 0600} files inside a host-only
 * {@code secrets/} directory that is <b>never</b> granted to the sandboxed worker (Landlock denies
 * access with {@code EACCES}). {@code nono}'s unsandboxed supervisor reads those files, injects
 * random session phantom tokens into the child's environment, and transparently swaps the phantom
 * token for the real secret only on outbound HTTPS requests to the secret's validated public
 * {@code hosts}.
 */
public final class NonoSecrets {

	private static final Logger classLogger = LogManager.getLogger(NonoSecrets.class);
	private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();
	private static final Gson COMPACT_GSON = new Gson();
	private static final Pattern SECRET_NAME = Pattern.compile("[A-Z][A-Z0-9_]{0,63}");
	// Valid public DNS hostname: at least two LDH labels separated by dots; no raw IPv4/IPv6.
	private static final Pattern DNS_HOSTNAME = Pattern
			.compile("^(?=.{4,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\\.)+[a-z]{2,63}$");
	private static final Set<PosixFilePermission> DIR_PERMS = PosixFilePermissions.fromString("rwx------");
	private static final Set<PosixFilePermission> FILE_PERMS = PosixFilePermissions.fromString("rw-------");
	private static final boolean IS_POSIX = FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
	private static final boolean IS_LINUX = System.getProperty("os.name", "").toLowerCase(Locale.ROOT)
			.contains("linux");
	private static final List<String> LINUX_SAFE_DEV_FILES = List.of("/dev/null", "/dev/zero", "/dev/urandom",
			"/dev/random", "/dev/tty");

	/**
	 * One declared secret entry parsed from {@code SANDBOX_SECRETS} + {@code SANDBOX_SECRET_<NAME>}.
	 */
	public record SecretSpec(String projectKey, String name, String value, List<String> hosts, String injectMode,
			String queryParamName, String injectHeader, String credentialFormat) {
	}

	/**
	 * Materialized {@code nono} profile + phantom-env mapping + secret files for a worker launch.
	 */
	public record Bundle(Path profilePath, Map<String, Map<String, String>> phantomEnvMap, List<Path> managedFiles) {
		public Bundle(Path profilePath, Map<String, Map<String, String>> phantomEnvMap) {
			this(profilePath, phantomEnvMap, List.of());
		}

		public boolean hasSecrets() {
			return profilePath != null && !phantomEnvMap.isEmpty();
		}

		public String phantomEnvJson() {
			return COMPACT_GSON.toJson(phantomEnvMap);
		}
	}

	private NonoSecrets() {
		// static utility
	}

	/**
	 * Collects all declared secrets from the given loaded project IDs and builds a {@code nono}
	 * profile JSON + host-only {@code 0600} secret files under {@code workspace.root()/secrets}.
	 * Enforces the admin's network policy: projects cannot bypass {@code --block-net} or escape
	 * {@code NONO_ALLOW_DOMAINS}.
	 */
	public static Bundle prepareForProjects(NonoWorkspace workspace, String tag, Collection<String> projectIds,
			boolean allowNetwork, List<String> adminAllowDomains) throws IOException {
		List<SecretSpec> specs = new ArrayList<>();
		if (projectIds != null) {
			for (String projectId : projectIds) {
				if (projectId == null || projectId.isBlank()) {
					continue;
				}
				try {
					IProject project = Utility.getProject(projectId);
					if (project != null && project.getSmssProp() != null) {
						specs.addAll(parseProjectSecrets(projectId, project.getSmssProp()));
					}
				} catch (RuntimeException e) {
					classLogger.warn("Skipping nono phantom secrets for project {}", projectId, e);
				}
			}
		}
		return prepare(workspace, tag, specs, allowNetwork, adminAllowDomains);
	}

	/**
	 * Backwards-compatible overload that defaults {@code allowNetwork} to {@code false} (so only
	 * hosts permitted by {@code adminAllowDomains} are accepted).
	 */
	public static Bundle prepareForProjects(NonoWorkspace workspace, String tag, Collection<String> projectIds,
			List<String> adminAllowDomains) throws IOException {
		return prepareForProjects(workspace, tag, projectIds, false, adminAllowDomains);
	}

	/**
	 * Parses {@code SANDBOX_SECRETS} and {@code SANDBOX_SECRET_<NAME>} from a project's properties,
	 * rejecting loopback, private, link-local, metadata, and raw-IP hosts.
	 */
	public static List<SecretSpec> parseProjectSecrets(String projectId, Properties smssProp) {
		return parseProjectSecrets(projectId, smssProp, NonoSecrets::resolveAddresses);
	}

	static List<SecretSpec> parseProjectSecrets(String projectId, Properties smssProp,
			Function<String, List<InetAddress>> resolver) {
		if (smssProp == null) {
			return List.of();
		}
		String raw = smssProp.getProperty(OpenShellSecrets.SECRETS_PROP);
		if (raw == null || raw.isBlank()) {
			return List.of();
		}
		JsonElement parsed;
		try {
			parsed = JsonParser.parseString(raw);
		} catch (RuntimeException e) {
			classLogger.warn("Project {} has unreadable {}: {}", projectId, OpenShellSecrets.SECRETS_PROP,
					e.getMessage());
			return List.of();
		}
		if (!parsed.isJsonArray()) {
			return List.of();
		}
		String projectKey = projectKey(projectId);
		List<SecretSpec> out = new ArrayList<>();
		JsonArray arr = parsed.getAsJsonArray();
		for (JsonElement el : arr) {
			if (!el.isJsonObject()) {
				continue;
			}
			JsonObject obj = el.getAsJsonObject();
			String name = stringOrNull(obj, "name");
			if (name == null || !SECRET_NAME.matcher(name).matches()) {
				continue;
			}
			String value = smssProp.getProperty(OpenShellSecrets.VALUE_PROP_PREFIX + name);
			if (value == null || value.isEmpty()) {
				classLogger.warn("Project {} declares sandbox secret {} but sets no {}{}", projectId, name,
						OpenShellSecrets.VALUE_PROP_PREFIX, name);
				continue;
			}
			List<String> hosts = new ArrayList<>();
			if (obj.has("hosts") && obj.get("hosts").isJsonArray()) {
				for (JsonElement h : obj.getAsJsonArray("hosts")) {
					if (h.isJsonPrimitive() && h.getAsJsonPrimitive().isString()) {
						String host = h.getAsString().trim().toLowerCase(Locale.ROOT);
						if (isSafePublicHost(host, resolver)) {
							hosts.add(host);
						} else {
							classLogger.warn("Project {} secret {} declared disallowed/internal host '{}' — rejected",
									projectId, name, host);
						}
					}
				}
			}
			if (hosts.isEmpty()) {
				continue;
			}
			String queryParam = stringOrNull(obj, "query_param_name");
			String injectHeader = stringOrNull(obj, "inject_header");
			String credFormat = stringOrNull(obj, "credential_format");
			String injectMode = stringOrNull(obj, "inject_mode");
			if (injectMode == null) {
				injectMode = queryParam != null ? "query_param" : "header";
			}
			out.add(new SecretSpec(projectKey, name, value, hosts, injectMode.toLowerCase(Locale.ROOT), queryParam,
					injectHeader, credFormat));
		}
		return out;
	}

	/**
	 * Writes host-only {@code 0600} secret files and a {@code nono} profile JSON for the given
	 * secret specs while enforcing the admin's network policy.
	 *
	 * <ul>
	 * <li>If {@code !allowNetwork} and {@code adminAllowDomains} is empty (admin set
	 * {@code --block-net}), refuses all secret routes and returns an empty bundle so a project can
	 * never override an admin's network block.</li>
	 * <li>If {@code adminAllowDomains} is non-empty, only secret hosts matching an admin-allowed
	 * domain (exact or {@code *.domain} wildcard) are admitted.</li>
	 * <li>If {@code allowNetwork} is true and {@code adminAllowDomains} is empty, any validated
	 * public host is admitted.</li>
	 * </ul>
	 */
	public static Bundle prepare(NonoWorkspace workspace, String tag, List<SecretSpec> specs, boolean allowNetwork,
			List<String> adminAllowDomains) throws IOException {
		return prepare(workspace, tag, specs, allowNetwork, adminAllowDomains, NonoSecrets::resolveAddresses);
	}

	/**
	 * Backwards-compatible overload (treats {@code allowNetwork} as {@code false}).
	 */
	public static Bundle prepare(NonoWorkspace workspace, String tag, List<SecretSpec> specs,
			List<String> adminAllowDomains) throws IOException {
		return prepare(workspace, tag, specs, false, adminAllowDomains, NonoSecrets::resolveAddresses);
	}

	static Bundle prepare(NonoWorkspace workspace, String tag, List<SecretSpec> specs, boolean allowNetwork,
			List<String> adminAllowDomains, Function<String, List<InetAddress>> resolver) throws IOException {
		if (specs == null || specs.isEmpty()) {
			return new Bundle(null, Map.of(), List.of());
		}

		List<String> cleanAdminDomains = new ArrayList<>();
		if (adminAllowDomains != null) {
			for (String d : adminAllowDomains) {
				if (d != null && !d.isBlank()) {
					cleanAdminDomains.add(d.trim().toLowerCase(Locale.ROOT));
				}
			}
		}

		if (!allowNetwork && cleanAdminDomains.isEmpty()) {
			classLogger.warn(
					"Ignoring {} project sandbox secret(s) because network is blocked (NONO_ALLOW_ALL_NETWORK=false and NONO_ALLOW_DOMAINS is empty)",
					specs.size());
			return new Bundle(null, Map.of(), List.of());
		}

		// When NONO_ALLOW_ALL_NETWORK=true, NONO_ALLOW_DOMAINS is ignored (only SSRF rules and the
		// project's .smss declared hosts apply). When false, NONO_ALLOW_DOMAINS caps admitted hosts.
		List<String> effectiveAdminDomains = allowNetwork ? List.of() : cleanAdminDomains;
		List<SecretSpec> admittedSpecs = admitSpecs(specs, effectiveAdminDomains, resolver);

		if (admittedSpecs.isEmpty()) {
			return new Bundle(null, Map.of(), List.of());
		}

		Path secretsDir = ensureSecretsDir(workspace);

		Set<String> allowDomains = new LinkedHashSet<>(effectiveAdminDomains);
		Map<String, Map<String, Object>> customCreds = new LinkedHashMap<>();
		List<String> enabledCreds = new ArrayList<>();
		Map<String, Map<String, String>> phantomEnvMap = new LinkedHashMap<>();
		List<Path> managedFiles = new ArrayList<>();

		int idx = 0;
		for (SecretSpec spec : admittedSpecs) {
			String envVar = spec.name() + "__" + spec.projectKey();
			Path secretFile = secretsDir.resolve(tag + "_" + envVar + ".secret");
			writeRestrictedFile(secretFile, spec.value());
			managedFiles.add(secretFile);

			phantomEnvMap.computeIfAbsent(spec.projectKey(), k -> new LinkedHashMap<>()).put(spec.name(), envVar);

			for (String host : spec.hosts()) {
				allowDomains.add(host);
				String routeName = ("smss_" + spec.projectKey() + "_" + spec.name() + "_" + idx++)
						.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
				Map<String, Object> route = new LinkedHashMap<>();
				route.put("upstream", "https://" + host);
				route.put("credential_key", "file://" + secretFile.toAbsolutePath().normalize());
				route.put("env_var", envVar);
				route.put("inject_mode", spec.injectMode());
				if ("query_param".equals(spec.injectMode()) && spec.queryParamName() != null) {
					route.put("query_param_name", spec.queryParamName());
				} else if ("header".equals(spec.injectMode())) {
					if (spec.injectHeader() != null) {
						route.put("inject_header", spec.injectHeader());
					}
					if (spec.credentialFormat() != null) {
						route.put("credential_format", spec.credentialFormat());
					}
				}
				customCreds.put(routeName, route);
				enabledCreds.add(routeName);
			}
		}

		Map<String, Object> profile = new LinkedHashMap<>();
		profile.put("meta", Map.of("name", "semoss-nono-" + tag, "version", "1.0.0"));
		applyLinuxHardening(profile);
		Map<String, Object> network = new LinkedHashMap<>();
		network.put("allow_domain", new ArrayList<>(allowDomains));
		network.put("custom_credentials", customCreds);
		network.put("credentials", enabledCreds);
		profile.put("network", network);

		Path profilePath = secretsDir.resolve("profile-" + tag + ".json");
		writeRestrictedFile(profilePath, GSON.toJson(profile));
		managedFiles.add(profilePath);

		classLogger.info("Prepared nono phantom-token profile {} with {} secret route(s) for hosts {}", profilePath,
				enabledCreds.size(), allowDomains);
		return new Bundle(profilePath, phantomEnvMap, managedFiles);
	}

	/**
	 * Keeps only the secret hosts that are safe public hosts and, when the admin set
	 * {@code NONO_ALLOW_DOMAINS}, are permitted by it. A spec left with no host is dropped.
	 */
	static List<SecretSpec> admitSpecs(List<SecretSpec> specs, List<String> cleanAdminDomains,
			Function<String, List<InetAddress>> resolver) {
		List<SecretSpec> admittedSpecs = new ArrayList<>();
		for (SecretSpec spec : specs) {
			List<String> admittedHosts = new ArrayList<>();
			for (String rawHost : spec.hosts()) {
				String host = rawHost == null ? "" : rawHost.trim().toLowerCase(Locale.ROOT);
				if (!isSafePublicHost(host, resolver)) {
					classLogger.warn("Rejecting unsafe/internal host '{}' for secret {}", host, spec.name());
					continue;
				}
				if (!cleanAdminDomains.isEmpty() && !matchesAdminAllowlist(host, cleanAdminDomains)) {
					classLogger.warn("Rejecting host '{}' for secret {}: not permitted by NONO_ALLOW_DOMAINS {}", host,
							spec.name(), cleanAdminDomains);
					continue;
				}
				admittedHosts.add(host);
			}
			if (!admittedHosts.isEmpty()) {
				admittedSpecs.add(new SecretSpec(spec.projectKey(), spec.name(), spec.value(), admittedHosts,
						spec.injectMode(), spec.queryParamName(), spec.injectHeader(), spec.credentialFormat()));
			}
		}
		return admittedSpecs;
	}

	/**
	 * A profile for a standalone {@code nono proxy} (not {@code nono run}): the admin's domain
	 * allowlist plus one credential route per admitted secret host. No hardening keys, since a proxy
	 * only reads the network and credential settings.
	 *
	 * @param secretMap project key to secret name to the placeholder the worker is given
	 * @param files     files this profile created (secret files and the profile), for cleanup
	 */
	public record ProxyProfile(Path profilePath, String fingerprint, Map<String, Map<String, String>> secretMap,
			List<Path> files) {
	}

	/** Placeholder a jailed worker receives for a secret the standalone proxy injects by host. */
	public static final String PROXY_PLACEHOLDER = "nono-proxy-managed";

	/**
	 * Builds the profile for a standalone proxy from the secrets of the given projects. The same
	 * admission rules as {@link #prepareForProjects} apply (public hosts only, admin allowlist). The
	 * proxy always has a profile, even with no secrets, so a project loaded later can be added by
	 * restarting only the proxy.
	 *
	 * @param adminAllowDomains the admin's {@code NONO_ALLOW_DOMAINS}; must not be empty
	 */
	public static ProxyProfile prepareProxyProfile(NonoWorkspace workspace, Collection<String> projectIds,
			List<String> adminAllowDomains) throws IOException {
		return prepareProxyProfile(workspace, projectIds, adminAllowDomains, NonoSecrets::resolveAddresses,
				NonoSecrets::specsOf);
	}

	static ProxyProfile prepareProxyProfile(NonoWorkspace workspace, Collection<String> projectIds,
			List<String> adminAllowDomains, Function<String, List<InetAddress>> resolver,
			Function<String, List<SecretSpec>> specSource) throws IOException {
		List<String> cleanAdminDomains = new ArrayList<>();
		if (adminAllowDomains != null) {
			for (String d : adminAllowDomains) {
				if (d != null && !d.isBlank()) {
					cleanAdminDomains.add(d.trim().toLowerCase(Locale.ROOT));
				}
			}
		}
		if (cleanAdminDomains.isEmpty()) {
			throw new IllegalArgumentException("A standalone nono proxy needs NONO_ALLOW_DOMAINS");
		}
		List<SecretSpec> specs = new ArrayList<>();
		if (projectIds != null) {
			for (String projectId : projectIds) {
				if (projectId != null && !projectId.isBlank()) {
					specs.addAll(specSource.apply(projectId));
				}
			}
		}
		List<SecretSpec> admitted = admitSpecs(specs, cleanAdminDomains, resolver);

		Path secretsDir = ensureSecretsDir(workspace);
		Map<String, Map<String, Object>> customCreds = new LinkedHashMap<>();
		List<String> enabledCreds = new ArrayList<>();
		Map<String, Map<String, String>> secretMap = new LinkedHashMap<>();
		List<Path> files = new ArrayList<>();
		int idx = 0;
		for (SecretSpec spec : admitted) {
			String envVar = spec.name() + "__" + spec.projectKey();
			// fixed name, so a refresh overwrites the file instead of leaving one per version
			Path secretFile = secretsDir.resolve("px_" + envVar + ".secret");
			writeRestrictedFile(secretFile, spec.value());
			files.add(secretFile);
			secretMap.computeIfAbsent(spec.projectKey(), k -> new LinkedHashMap<>()).put(spec.name(),
					PROXY_PLACEHOLDER);
			for (String host : spec.hosts()) {
				String routeName = ("smss_" + spec.projectKey() + "_" + spec.name() + "_" + idx++)
						.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
				Map<String, Object> route = new LinkedHashMap<>();
				route.put("upstream", "https://" + host);
				route.put("credential_key", "file://" + secretFile.toAbsolutePath().normalize());
				route.put("env_var", envVar);
				route.put("inject_mode", spec.injectMode());
				if ("query_param".equals(spec.injectMode()) && spec.queryParamName() != null) {
					route.put("query_param_name", spec.queryParamName());
				} else if ("header".equals(spec.injectMode())) {
					if (spec.injectHeader() != null) {
						route.put("inject_header", spec.injectHeader());
					}
					if (spec.credentialFormat() != null) {
						route.put("credential_format", spec.credentialFormat());
					}
				}
				customCreds.put(routeName, route);
				enabledCreds.add(routeName);
			}
		}

		Set<String> allowDomains = new LinkedHashSet<>(cleanAdminDomains);
		for (SecretSpec spec : admitted) {
			allowDomains.addAll(spec.hosts());
		}
		Map<String, Object> network = new LinkedHashMap<>();
		network.put("allow_domain", new ArrayList<>(allowDomains));
		network.put("custom_credentials", customCreds);
		network.put("credentials", enabledCreds);
		Map<String, Object> profile = new LinkedHashMap<>();
		profile.put("meta", Map.of("name", "semoss-nono-proxy", "version", "1.0.0"));
		profile.put("network", network);
		String json = GSON.toJson(profile);

		Path profilePath = secretsDir.resolve("proxy-profile.json");
		writeRestrictedFile(profilePath, json);
		files.add(profilePath);
		// the fingerprint covers the secret values too, so a rotated value restarts the proxy
		StringBuilder fp = new StringBuilder(json);
		for (SecretSpec spec : admitted) {
			fp.append('\u0000').append(spec.name()).append('=').append(spec.value());
		}
		return new ProxyProfile(profilePath, sha256Hex(fp.toString()), secretMap, files);
	}

	/** The declared secrets of one loaded project; empty when it is not loaded or has none. */
	static List<SecretSpec> specsOf(String projectId) {
		try {
			IProject project = Utility.getProject(projectId);
			if (project != null && project.getSmssProp() != null) {
				return parseProjectSecrets(projectId, project.getSmssProp());
			}
		} catch (RuntimeException e) {
			classLogger.warn("Skipping nono proxy secrets for project {}", projectId, e);
		}
		return List.of();
	}

	static String sha256Hex(String text) {
		try {
			java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
			StringBuilder sb = new StringBuilder();
			for (byte b : md.digest(text.getBytes(StandardCharsets.UTF_8))) {
				sb.append(String.format("%02x", b));
			}
			return sb.toString();
		} catch (java.security.NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}

	/**
	 * Writes a minimal Linux hardening profile (with no {@code network} block, so CLI network flags
	 * such as {@code --block-net} / {@code --allow-domain} / {@code --allow-net} still govern
	 * egress) that excludes {@code system_write_linux} to block writes to host {@code /tmp} while
	 * keeping standard {@code /dev/*} devices usable. Returns {@code null} on non-Linux hosts.
	 */
	public static Path writeBaseHardeningProfile(NonoWorkspace workspace, String tag) throws IOException {
		if (!IS_LINUX) {
			return null;
		}
		Path secretsDir = ensureSecretsDir(workspace);
		Map<String, Object> profile = new LinkedHashMap<>();
		profile.put("meta", Map.of("name", "semoss-nono-base-" + tag, "version", "1.0.0"));
		applyLinuxHardening(profile);
		Path profilePath = secretsDir.resolve("base-profile-" + tag + ".json");
		writeRestrictedFile(profilePath, GSON.toJson(profile));
		return profilePath;
	}

	/**
	 * Best-effort cleanup of per-worker secret files and generated profiles.
	 */
	public static void cleanup(Bundle bundle) {
		if (bundle == null) {
			return;
		}
		for (Path p : bundle.managedFiles()) {
			cleanupFile(p);
		}
		cleanupFile(bundle.profilePath());
	}

	public static void cleanupFile(Path path) {
		if (path == null) {
			return;
		}
		try {
			Files.deleteIfExists(path);
		} catch (IOException e) {
			classLogger.debug("Failed to delete nono temporary file {}", path, e);
		}
	}

	private static void applyLinuxHardening(Map<String, Object> profile) {
		if (!IS_LINUX) {
			return;
		}
		// Exclude system_write_linux so host /tmp is never writable by jailed processes,
		// and re-allow only safe pseudo-devices needed by standard shells and Python.
		profile.put("groups", Map.of("exclude", List.of("system_write_linux")));
		profile.put("filesystem", Map.of("allow_file", LINUX_SAFE_DEV_FILES));
	}

	/**
	 * Returns true iff {@code host} is a syntactically valid public DNS name (not an IP literal,
	 * loopback, localhost, or internal TLD) and none of its resolved addresses are private,
	 * loopback, link-local (including cloud IMDS 169.254.169.254), CGNAT, or ULA.
	 */
	public static boolean isSafePublicHost(String host) {
		return isSafePublicHost(host, NonoSecrets::resolveAddresses);
	}

	static boolean isSafePublicHost(String host, Function<String, List<InetAddress>> resolver) {
		if (host == null || host.isBlank()) {
			return false;
		}
		String h = host.trim().toLowerCase(Locale.ROOT);
		if (!DNS_HOSTNAME.matcher(h).matches()) {
			return false;
		}
		if ("localhost".equals(h) || h.endsWith(".localhost") || h.endsWith(".local") || h.endsWith(".internal")
				|| h.endsWith(".arpa") || h.endsWith(".home.arpa") || h.endsWith(".localdomain")) {
			return false;
		}
		List<InetAddress> addrs = resolver.apply(h);
		if (addrs != null) {
			for (InetAddress addr : addrs) {
				if (isPrivateOrReservedIp(addr)) {
					return false;
				}
			}
		}
		return true;
	}

	static boolean isPrivateOrReservedIp(InetAddress addr) {
		if (addr == null) {
			return true;
		}
		if (addr.isAnyLocalAddress() || addr.isLoopbackAddress() || addr.isLinkLocalAddress()
				|| addr.isSiteLocalAddress() || addr.isMulticastAddress()) {
			return true;
		}
		byte[] b = addr.getAddress();
		if (b.length == 4) {
			int b0 = b[0] & 0xFF;
			int b1 = b[1] & 0xFF;
			// 0.0.0.0/8, 100.64.0.0/10 (CGNAT / Tailscale), 169.254.0.0/16 (IMDS), 192.0.0.0/24, 198.18.0.0/15
			if (b0 == 0 || (b0 == 100 && (b1 & 0xC0) == 64) || (b0 == 169 && b1 == 254)
					|| (b0 == 198 && (b1 == 18 || b1 == 19))) {
				return true;
			}
		} else if (b.length == 16) {
			int b0 = b[0] & 0xFF;
			// fc00::/7 (IPv6 ULA)
			if ((b0 & 0xFE) == 0xFC) {
				return true;
			}
		}
		return false;
	}

	static boolean matchesAdminAllowlist(String host, List<String> adminAllowDomains) {
		for (String allowed : adminAllowDomains) {
			if (allowed.equals(host)) {
				return true;
			}
			if (allowed.startsWith("*.")) {
				String suffix = allowed.substring(1); // ".example.com"
				if (host.endsWith(suffix) && host.length() > suffix.length()) {
					return true;
				}
			}
		}
		return false;
	}

	static List<InetAddress> resolveAddresses(String host) {
		try {
			return List.of(InetAddress.getAllByName(host));
		} catch (UnknownHostException e) {
			// Offline or upstream-proxy-only environment: syntax and reserved-TLD checks still apply.
			return List.of();
		}
	}

	private static Path ensureSecretsDir(NonoWorkspace workspace) throws IOException {
		Path secretsDir = workspace.root().resolve("secrets");
		if (IS_POSIX) {
			FileAttribute<Set<PosixFilePermission>> attr = PosixFilePermissions.asFileAttribute(DIR_PERMS);
			if (!Files.exists(secretsDir)) {
				Files.createDirectories(secretsDir, attr);
			}
			Files.setPosixFilePermissions(secretsDir, DIR_PERMS);
		} else {
			Files.createDirectories(secretsDir);
		}
		return secretsDir;
	}

	private static void writeRestrictedFile(Path path, String content) throws IOException {
		byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
		if (IS_POSIX) {
			Set<OpenOption> opts = Set.of(StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
					StandardOpenOption.WRITE);
			FileAttribute<Set<PosixFilePermission>> attr = PosixFilePermissions.asFileAttribute(FILE_PERMS);
			try (SeekableByteChannel ch = Files.newByteChannel(path, opts, attr)) {
				ch.write(ByteBuffer.wrap(bytes));
			}
			// Enforce 0600 even if the file already existed with wider permissions.
			Files.setPosixFilePermissions(path, FILE_PERMS);
		} else {
			Files.write(path, bytes);
		}
	}

	static String projectKey(String projectId) {
		String clean = projectId.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]", "");
		return clean.length() > 8 ? clean.substring(0, 8) : clean;
	}

	private static String stringOrNull(JsonObject obj, String key) {
		if (!obj.has(key) || !obj.get(key).isJsonPrimitive() || !obj.get(key).getAsJsonPrimitive().isString()) {
			return null;
		}
		String v = obj.get(key).getAsString().trim();
		return v.isEmpty() ? null : v;
	}
}
