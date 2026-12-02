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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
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
 * using phantom (ghost) tokens.
 *
 * <p>
 * The real secret values are written to {@code 0600} files inside a host-only {@code secrets/}
 * directory that is <b>never</b> granted to the sandboxed worker (Landlock denies access with
 * {@code EACCES}). {@code nono}'s unsandboxed supervisor reads those files, injects random session
 * phantom tokens into the child's environment, and transparently swaps the phantom token for the
 * real secret only on outbound HTTPS requests to the secret's declared {@code hosts}.
 *
 * <p>
 * Inside Python, {@code smss_secrets.secret(name)} reads the phantom token from the environment
 * using {@code SEMOSS_NONO_PHANTOM_SECRETS}, so printing a secret never exposes the real value.
 */
public final class NonoSecrets {

	private static final Logger classLogger = LogManager.getLogger(NonoSecrets.class);
	private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();
	private static final Gson COMPACT_GSON = new Gson();
	private static final Pattern SECRET_NAME = Pattern.compile("[A-Z][A-Z0-9_]{0,63}");
	private static final Pattern HOST = Pattern.compile("[a-zA-Z0-9.-]+");
	private static final Set<PosixFilePermission> DIR_PERMS = PosixFilePermissions.fromString("rwx------");
	private static final Set<PosixFilePermission> FILE_PERMS = PosixFilePermissions.fromString("rw-------");

	/**
	 * One declared secret entry parsed from {@code SANDBOX_SECRETS} + {@code SANDBOX_SECRET_<NAME>}.
	 */
	public record SecretSpec(String projectKey, String name, String value, List<String> hosts, String injectMode,
			String queryParamName, String injectHeader, String credentialFormat) {
	}

	/**
	 * Materialized {@code nono} profile + phantom-env mapping for a worker launch.
	 */
	public record Bundle(Path profilePath, Map<String, Map<String, String>> phantomEnvMap) {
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
	 */
	public static Bundle prepareForProjects(NonoWorkspace workspace, String tag, Collection<String> projectIds,
			List<String> extraAllowDomains) throws IOException {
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
		return prepare(workspace, tag, specs, extraAllowDomains);
	}

	/**
	 * Parses {@code SANDBOX_SECRETS} and {@code SANDBOX_SECRET_<NAME>} from a project's properties.
	 */
	public static List<SecretSpec> parseProjectSecrets(String projectId, Properties smssProp) {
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
						String host = h.getAsString().trim();
						if (!host.isEmpty() && HOST.matcher(host).matches()) {
							hosts.add(host);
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
	 * Writes host-only secret files and a {@code nono} profile JSON for the given secret specs.
	 * Returns an empty bundle (null profilePath) when {@code specs} is empty.
	 */
	public static Bundle prepare(NonoWorkspace workspace, String tag, List<SecretSpec> specs,
			List<String> extraAllowDomains) throws IOException {
		if (specs == null || specs.isEmpty()) {
			return new Bundle(null, Map.of());
		}

		Path secretsDir = workspace.root().resolve("secrets");
		Files.createDirectories(secretsDir);
		setPosixQuietly(secretsDir, DIR_PERMS);

		Set<String> allowDomains = new LinkedHashSet<>();
		if (extraAllowDomains != null) {
			for (String d : extraAllowDomains) {
				if (d != null && !d.isBlank()) {
					allowDomains.add(d.trim());
				}
			}
		}

		Map<String, Map<String, Object>> customCreds = new LinkedHashMap<>();
		List<String> enabledCreds = new ArrayList<>();
		Map<String, Map<String, String>> phantomEnvMap = new LinkedHashMap<>();

		int idx = 0;
		for (SecretSpec spec : specs) {
			String envVar = spec.name() + "__" + spec.projectKey();
			Path secretFile = secretsDir.resolve(envVar + ".secret");
			Files.writeString(secretFile, spec.value(), StandardCharsets.UTF_8);
			setPosixQuietly(secretFile, FILE_PERMS);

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
		Map<String, Object> network = new LinkedHashMap<>();
		network.put("allow_domain", new ArrayList<>(allowDomains));
		network.put("custom_credentials", customCreds);
		network.put("credentials", enabledCreds);
		profile.put("network", network);

		Path profilePath = secretsDir.resolve("profile-" + tag + ".json");
		Files.writeString(profilePath, GSON.toJson(profile), StandardCharsets.UTF_8);
		setPosixQuietly(profilePath, FILE_PERMS);

		classLogger.info("Prepared nono phantom-token profile {} with {} secret route(s) for hosts {}", profilePath,
				enabledCreds.size(), allowDomains);
		return new Bundle(profilePath, phantomEnvMap);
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

	private static void setPosixQuietly(Path path, Set<PosixFilePermission> perms) {
		try {
			Files.setPosixFilePermissions(path, perms);
		} catch (IOException | UnsupportedOperationException ignored) {
			// non-POSIX filesystem
		}
	}
}
