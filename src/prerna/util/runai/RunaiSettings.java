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
package prerna.util.runai;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Locale;

import prerna.util.Utility;

/**
 * Configuration for the NVIDIA Run:ai REST connector. Each setting is read from
 * {@code RDF_Map.prop} first and falls back to the environment, matching
 * {@code ServingSettings}.
 */
public final class RunaiSettings {

	public static final String RUNAI_ENABLED = "RUNAI_ENABLED";
	public static final String RUNAI_BASE_URL = "RUNAI_BASE_URL";
	public static final String RUNAI_CLIENT_ID = "RUNAI_CLIENT_ID";
	public static final String RUNAI_CLIENT_SECRET = "RUNAI_CLIENT_SECRET";
	/** {@code v2} (default, OAuth2 {@code /api/v2/token}) or {@code v1} ({@code /api/v1/token}) */
	public static final String RUNAI_TOKEN_API_VERSION = "RUNAI_TOKEN_API_VERSION";
	public static final String RUNAI_DEFAULT_CLUSTER_ID = "RUNAI_DEFAULT_CLUSTER_ID";
	public static final String RUNAI_DEFAULT_PROJECT_ID = "RUNAI_DEFAULT_PROJECT_ID";
	public static final String RUNAI_DEFAULT_NODE_POOL = "RUNAI_DEFAULT_NODE_POOL";
	/** Default spin-down behavior: {@code delete} (default) or {@code scale_to_zero} */
	public static final String RUNAI_STOP_MODE = "RUNAI_STOP_MODE";
	public static final String RUNAI_CA_BUNDLE = "RUNAI_CA_BUNDLE";
	public static final String RUNAI_CONNECT_TIMEOUT_SECONDS = "RUNAI_CONNECT_TIMEOUT_SECONDS";
	public static final String RUNAI_RESPONSE_TIMEOUT_SECONDS = "RUNAI_RESPONSE_TIMEOUT_SECONDS";

	public static final int DEFAULT_CONNECT_TIMEOUT_SECONDS = 5;
	public static final int DEFAULT_RESPONSE_TIMEOUT_SECONDS = 30;

	public enum TokenApiVersion {
		V2, V1
	}

	public enum StopMode {
		DELETE("delete"), SCALE_TO_ZERO("scale_to_zero"), SUSPEND("suspend");

		private final String label;

		StopMode(String label) {
			this.label = label;
		}

		public String label() {
			return this.label;
		}

		public static StopMode parse(String value, StopMode fallback) {
			if (value == null || value.isBlank()) {
				return fallback;
			}
			String normalized = value.strip().toLowerCase(Locale.ROOT).replace('-', '_');
			return switch (normalized) {
			case "delete" -> DELETE;
			case "scale_to_zero", "scaletozero", "scale0", "zero" -> SCALE_TO_ZERO;
			case "suspend" -> SUSPEND;
			default -> throw new IllegalArgumentException(
					"Stop mode must be delete, scale_to_zero or suspend; got " + value);
			};
		}
	}

	/** Immutable snapshot of connection configuration used by {@link RunaiClient}. */
	public record Config(URI baseUrl, String clientId, String clientSecret, TokenApiVersion tokenApiVersion,
			String defaultClusterId, String defaultProjectId, String defaultNodePool, StopMode defaultStopMode,
			Path caBundle, int connectTimeoutSeconds, int responseTimeoutSeconds) {

		public Config {
			if (baseUrl == null) {
				throw new IllegalArgumentException(RUNAI_BASE_URL + " must be configured");
			}
			if (clientId == null || clientId.isBlank()) {
				throw new IllegalArgumentException(RUNAI_CLIENT_ID + " must be configured");
			}
			if (clientSecret == null || clientSecret.isBlank()) {
				throw new IllegalArgumentException(RUNAI_CLIENT_SECRET + " must be configured");
			}
			tokenApiVersion = tokenApiVersion == null ? TokenApiVersion.V2 : tokenApiVersion;
			defaultStopMode = defaultStopMode == null ? StopMode.DELETE : defaultStopMode;
			if (connectTimeoutSeconds <= 0) {
				throw new IllegalArgumentException(RUNAI_CONNECT_TIMEOUT_SECONDS + " must be positive");
			}
			if (responseTimeoutSeconds <= 0) {
				throw new IllegalArgumentException(RUNAI_RESPONSE_TIMEOUT_SECONDS + " must be positive");
			}
		}

		@Override
		public String toString() {
			return "RunaiSettings.Config[baseUrl=" + this.baseUrl + ", clientId=" + this.clientId
					+ ", clientSecret=***, tokenApiVersion=" + this.tokenApiVersion + ", defaultClusterId="
					+ this.defaultClusterId + ", defaultProjectId=" + this.defaultProjectId + ", defaultNodePool="
					+ this.defaultNodePool + ", defaultStopMode=" + this.defaultStopMode + ", caBundle="
					+ this.caBundle + "]";
		}
	}

	private RunaiSettings() {
	}

	static String get(String key) {
		String value = Utility.getDIHelperProperty(key);
		if (value == null || value.isBlank()) {
			value = System.getenv(key);
		}
		return value == null || value.isBlank() ? null : value.strip();
	}

	public static boolean isEnabled() {
		return Boolean.parseBoolean(get(RUNAI_ENABLED));
	}

	public static URI getBaseUrl() {
		return parseBaseUrl(get(RUNAI_BASE_URL));
	}

	public static String getClientId() {
		return requireSetting(RUNAI_CLIENT_ID, get(RUNAI_CLIENT_ID));
	}

	public static String getClientSecret() {
		return requireSetting(RUNAI_CLIENT_SECRET, get(RUNAI_CLIENT_SECRET));
	}

	public static TokenApiVersion getTokenApiVersion() {
		return parseTokenApiVersion(get(RUNAI_TOKEN_API_VERSION));
	}

	public static String getDefaultClusterId() {
		return get(RUNAI_DEFAULT_CLUSTER_ID);
	}

	public static String getDefaultProjectId() {
		return get(RUNAI_DEFAULT_PROJECT_ID);
	}

	public static String getDefaultNodePool() {
		return get(RUNAI_DEFAULT_NODE_POOL);
	}

	public static StopMode getDefaultStopMode() {
		String raw = get(RUNAI_STOP_MODE);
		try {
			StopMode mode = StopMode.parse(raw, StopMode.DELETE);
			return mode;
		} catch (IllegalArgumentException e) {
			throw new IllegalStateException(RUNAI_STOP_MODE + ": " + e.getMessage(), e);
		}
	}

	public static Path getCaBundle() {
		String raw = get(RUNAI_CA_BUNDLE);
		return raw == null ? null : Path.of(raw);
	}

	public static int getConnectTimeoutSeconds() {
		return parsePositiveSeconds(RUNAI_CONNECT_TIMEOUT_SECONDS, get(RUNAI_CONNECT_TIMEOUT_SECONDS),
				DEFAULT_CONNECT_TIMEOUT_SECONDS);
	}

	public static int getResponseTimeoutSeconds() {
		return parsePositiveSeconds(RUNAI_RESPONSE_TIMEOUT_SECONDS, get(RUNAI_RESPONSE_TIMEOUT_SECONDS),
				DEFAULT_RESPONSE_TIMEOUT_SECONDS);
	}

	/**
	 * Load and validate the full Run:ai configuration.
	 *
	 * @throws IllegalStateException when Run:ai is disabled or required settings
	 *                               are missing/invalid
	 */
	public static Config load() {
		if (!isEnabled()) {
			throw new IllegalStateException("NVIDIA Run:ai integration is not configured: set " + RUNAI_ENABLED
					+ "=true in RDF_Map.prop or the environment");
		}
		return new Config(getBaseUrl(), getClientId(), getClientSecret(), getTokenApiVersion(), getDefaultClusterId(),
				getDefaultProjectId(), getDefaultNodePool(), getDefaultStopMode(), getCaBundle(),
				getConnectTimeoutSeconds(), getResponseTimeoutSeconds());
	}

	static URI parseBaseUrl(String raw) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalStateException(RUNAI_BASE_URL + " must be set when " + RUNAI_ENABLED + "=true");
		}
		String stripped = raw.strip().replaceAll("/+$", "");
		try {
			URI uri = new URI(stripped);
			String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
			if ((scheme.equals("http") || scheme.equals("https")) && uri.getHost() != null && uri.getQuery() == null
					&& uri.getFragment() == null) {
				return uri;
			}
		} catch (URISyntaxException e) {
			// reported below
		}
		throw new IllegalStateException(
				RUNAI_BASE_URL + " must be an http(s) URL without query or fragment, such as https://org.run.ai; got "
						+ raw);
	}

	static TokenApiVersion parseTokenApiVersion(String raw) {
		if (raw == null || raw.isBlank() || raw.equalsIgnoreCase("v2")) {
			return TokenApiVersion.V2;
		}
		if (raw.equalsIgnoreCase("v1")) {
			return TokenApiVersion.V1;
		}
		throw new IllegalStateException(RUNAI_TOKEN_API_VERSION + " must be v2 or v1; got " + raw);
	}

	static int parsePositiveSeconds(String key, String raw, int fallback) {
		if (raw == null || raw.isBlank()) {
			return fallback;
		}
		try {
			int value = Integer.parseInt(raw.strip());
			if (value > 0) {
				return value;
			}
		} catch (NumberFormatException e) {
			// reported below
		}
		throw new IllegalStateException(key + " must be a positive integer number of seconds; got " + raw);
	}

	private static String requireSetting(String key, String value) {
		if (value == null || value.isBlank()) {
			throw new IllegalStateException(key + " must be set when " + RUNAI_ENABLED + "=true");
		}
		return value;
	}
}
