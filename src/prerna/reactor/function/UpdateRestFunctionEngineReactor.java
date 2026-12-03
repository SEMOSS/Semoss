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
package prerna.reactor.function;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.function.RESTFunctionEngine;
import prerna.engine.impl.function.http.HttpRequestTemplate;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.EngineSyncUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Changes an existing REST function engine's call, address, or sign-in.
 *
 * <p>
 * Only the engine's owner or an admin may do this, as for any engine settings.
 * A blank or masked secret keeps the stored one. The new settings are
 * validated before anything is written, the old settings are restored if the
 * engine cannot reopen, and other nodes are told to reload.
 *
 * <p>
 * Pixel: {@code UpdateRestFunctionEngine(engine=["id"], functionDetails=[{...}])}
 */
public class UpdateRestFunctionEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(UpdateRestFunctionEngineReactor.class);

	/** The settings this reactor owns. Identity, pipeline and other settings are never touched. */
	static final Set<String> MANAGED_KEYS = Set.of("FUNCTION_NAME", "FUNCTION_DESCRIPTION", "FUNCTION_PARAMETERS",
			"FUNCTION_REQUIRED_PARAMETERS", RESTFunctionEngine.BASE_URL_KEY, RESTFunctionEngine.AUTH_TYPE_KEY,
			RESTFunctionEngine.AUTH_VALUE_KEY, RESTFunctionEngine.AUTH_USERNAME_KEY,
			RESTFunctionEngine.AUTH_HEADER_NAME_KEY, HttpRequestTemplate.METHOD_KEY, HttpRequestTemplate.PATH_KEY,
			HttpRequestTemplate.QUERY_KEY, HttpRequestTemplate.HEADERS_KEY, HttpRequestTemplate.BODY_TYPE_KEY,
			HttpRequestTemplate.BODY_KEY, HttpRequestTemplate.TIMEOUT_KEY, HttpRequestTemplate.DEFAULTS_KEY,
			// the original single-URL settings; saving replaces them with the new ones
			RESTFunctionEngine.LEGACY_URL_KEY, RESTFunctionEngine.LEGACY_HEADERS_KEY,
			RESTFunctionEngine.LEGACY_CONTENT_TYPE_KEY);

	public UpdateRestFunctionEngineReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.FUNCTION_DETAILS.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(ReactorKeysEnum.ENGINE.getKey());
		Map<String, String> details = normalize(getMapFromKeyOrCurRow(ReactorKeysEnum.FUNCTION_DETAILS.getKey()));
		User user = this.insight.getUser();
		requireOwnerOrAdmin(user, engineId);
		RestFunctionEngineAccess.requireRestSubtype(engineId);

		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		try {
			apply(engineId, details);
		} finally {
			lock.unlock();
		}
		Map<String, Object> result = new HashMap<>();
		result.put("success", true);
		result.put("engine_id", engineId);
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	public static void requireOwnerOrAdmin(User user, String engineId) {
		boolean allowed = Boolean.TRUE.equals(SecurityAdminUtils.userIsAdmin(user))
				? SecurityEngineUtils.engineExists(engineId)
				: SecurityEngineUtils.userIsOwner(user, engineId);
		if (!allowed) {
			throw new IllegalArgumentException("Engine " + engineId
					+ " does not exist or the user is not its owner. Only the owner can change a REST engine.");
		}
	}

	/** Upper-cases the keys and turns every value into the text an SMSS file holds. */
	public static Map<String, String> normalize(Map<String, Object> raw) {
		Map<String, String> details = new LinkedHashMap<>();
		if (raw == null) {
			return details;
		}
		raw.forEach((key, value) -> {
			String name = key.trim().toUpperCase(Locale.ROOT);
			if (name.equals("FUNCTION_TYPE") || value == null) {
				return;
			}
			if (!MANAGED_KEYS.contains(name)) {
				throw new IllegalArgumentException("Setting '" + name + "' cannot be changed here.");
			}
			String text;
			if (value instanceof String string) {
				text = string;
			} else if (value instanceof Number number) {
				text = number.doubleValue() == Math.rint(number.doubleValue()) ? String.valueOf(number.longValue())
						: number.toString();
			} else {
				text = prerna.util.gson.GsonUtility.getDefaultGson().toJson(value);
			}
			details.put(name, text);
		});
		return details;
	}

	/**
	 * Builds the engine's new settings: everything outside the managed keys is kept,
	 * the managed keys take the new values, and a blank or masked secret keeps the
	 * old one.
	 */
	static Properties merge(Properties current, Map<String, Object> currentSecrets, Map<String, String> details) {
		Map<String, String> base = new LinkedHashMap<>();
		for (String key : current.stringPropertyNames()) {
			base.put(key, current.getProperty(key));
		}
		if (currentSecrets != null) {
			currentSecrets.forEach((key, value) -> {
				if (value != null) {
					base.put(key, String.valueOf(value));
				}
			});
		}
		String oldSecret = base.get(RESTFunctionEngine.AUTH_VALUE_KEY);
		String oldAuthType = base.getOrDefault(RESTFunctionEngine.AUTH_TYPE_KEY, "none").trim().toLowerCase(Locale.ROOT);
		MANAGED_KEYS.forEach(base::remove);
		base.putAll(details);

		String authType = base.getOrDefault(RESTFunctionEngine.AUTH_TYPE_KEY, "none").trim().toLowerCase(Locale.ROOT);
		if (authType.equals("none") || authType.isEmpty()) {
			base.remove(RESTFunctionEngine.AUTH_VALUE_KEY);
			base.remove(RESTFunctionEngine.AUTH_USERNAME_KEY);
			base.remove(RESTFunctionEngine.AUTH_HEADER_NAME_KEY);
		} else {
			String given = details.get(RESTFunctionEngine.AUTH_VALUE_KEY);
			boolean keepOld = given == null || given.isBlank() || given.equals(Constants.SENSITIVE_INFO_MASK);
			// A secret is only kept for the same kind of sign-in; a different type needs a new one.
			if (keepOld && oldSecret != null && oldAuthType.equals(authType)) {
				base.put(RESTFunctionEngine.AUTH_VALUE_KEY, oldSecret);
			}
		}
		Properties merged = new Properties();
		base.forEach(merged::setProperty);
		return merged;
	}

	/** Rewrites an SMSS file's text: managed lines are replaced, everything else is kept as written. */
	static String rewrite(String currentText, Properties merged) {
		StringBuilder out = new StringBuilder();
		boolean skippingContinuation = false;
		for (String line : currentText.split("\\R", -1)) {
			if (skippingContinuation) {
				skippingContinuation = continues(line);
				continue;
			}
			String trimmed = line.stripLeading();
			int end = 0;
			while (end < trimmed.length() && !Character.isWhitespace(trimmed.charAt(end)) && trimmed.charAt(end) != '='
					&& trimmed.charAt(end) != ':') {
				end++;
			}
			String key = trimmed.substring(0, end).toUpperCase(Locale.ROOT);
			if (!trimmed.startsWith("#") && MANAGED_KEYS.contains(key)) {
				skippingContinuation = continues(line);
				continue;
			}
			out.append(line).append('\n');
		}
		String text = out.toString();
		StringBuilder result = new StringBuilder(text.endsWith("\n") || text.isEmpty() ? text : text + "\n");
		for (String key : MANAGED_KEYS.stream().sorted().toList()) {
			String value = merged.getProperty(key);
			if (value != null) {
				result.append(key).append('\t').append(UploadUtilities.escapeSmssPropertyValue(value)).append('\n');
			}
		}
		return result.toString();
	}

	private static boolean continues(String line) {
		int slashes = 0;
		for (int i = line.length() - 1; i >= 0 && line.charAt(i) == '\\'; i--) {
			slashes++;
		}
		return slashes % 2 == 1;
	}

	private static void apply(String engineId, Map<String, String> details) {
		IEngine engine = Utility.getEngine(engineId);
		String smssPath = engine.getSmssFilePath();
		File smssFile = new File(smssPath);
		if (!smssFile.isFile()) {
			throw new IllegalArgumentException("Could not find the engine's settings file.");
		}
		ISecrets secretStore = SecretsFactory.getSecretConnector();
		Map<String, Object> currentSecrets = secretStore == null ? null
				: secretStore.getEngineSecrets(engine.getCatalogType(), engine.getEngineId(), engine.getEngineName());
		Properties merged = merge(engine.getSmssProp(), currentSecrets, details);
		// Validate before anything is written.
		RESTFunctionEngine.parse(merged);

		if (secretStore != null) {
			Map<String, Object> toStore = new HashMap<>();
			merged.stringPropertyNames().forEach(key -> toStore.put(key, merged.getProperty(key)));
			secretStore.writeEngineSecrets(engine.getCatalogType(), engine.getEngineId(), engine.getEngineName(),
					toStore);
			reopen(engine, smssPath);
			// the settings file is unchanged; other nodes only need to reload
			ClusterUtil.publishEngineClose(engineId);
			return;
		}

		String oldText;
		try {
			oldText = new String(Files.readAllBytes(smssFile.toPath()));
		} catch (IOException e) {
			throw new IllegalArgumentException("The engine's settings could not be read.");
		}
		String newText = rewrite(oldText, merged);
		try {
			engine.close();
		} catch (IOException e) {
			classLogger.error("Failed to close engine '{}' before updating its settings", engineId, e);
			throw new IllegalArgumentException("The engine could not be closed to apply the change.");
		}
		try {
			try (FileWriter writer = new FileWriter(smssFile, false)) {
				writer.write(newText);
			}
			engine.open(smssPath);
		} catch (Exception e) {
			classLogger.error("Failed to apply new settings to engine '{}'; restoring the old settings", engineId, e);
			try {
				engine.close();
				try (FileWriter writer = new FileWriter(smssFile, false)) {
					writer.write(oldText);
				}
				engine.open(smssPath);
			} catch (Exception restoreFailure) {
				classLogger.error("Could not restore engine '{}' after a failed update", engineId, restoreFailure);
				throw new IllegalArgumentException(
						"The change failed and the engine could not be restored. Ask an admin to check it.");
			}
			throw new IllegalArgumentException("The engine could not start with the new settings, so they were not applied.");
		}
		ClusterUtil.pushEngineSmss(engineId, engine.getCatalogType());
	}

	private static void reopen(IEngine engine, String smssPath) {
		try {
			engine.close();
			engine.open(smssPath);
		} catch (Exception e) {
			classLogger.error("Failed to reopen engine '{}' after updating its secrets", engine.getEngineId(), e);
			throw new IllegalArgumentException("The engine could not reconnect with the new settings.");
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Changes a REST function engine's request, address or sign-in. Only the engine's owner or an admin "
						+ "can run it. A blank or masked secret keeps the stored one when the sign-in type is unchanged.")
				.key(ReactorKeysEnum.ENGINE, "The id of the REST function engine to change")
				.key(ReactorKeysEnum.FUNCTION_DETAILS, key -> key.type(Map.class).description(
						"The engine's settings as a map, for example BASE_URL, AUTH_TYPE, AUTH_VALUE, HTTP_METHOD, "
								+ "REQUEST_PATH, REQUEST_QUERY, REQUEST_HEADERS, BODY_TYPE, REQUEST_BODY and TIMEOUT_SECONDS"))
				.output(Map.class, "success and the engine id once the change is applied");
	}
}
