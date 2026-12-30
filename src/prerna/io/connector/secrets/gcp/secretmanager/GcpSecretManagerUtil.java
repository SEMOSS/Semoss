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
package prerna.io.connector.secrets.gcp.secretmanager;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.ServiceOptions;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonSyntaxException;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.engine.api.IEngine;
import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.io.connector.secrets.AbstractSecrets;
import prerna.util.ValueUtils;

/**
 * Secret store backed by Google Cloud Secret Manager, called over its REST API.
 *
 * Each engine, insight and insight encryption key is one secret whose value is
 * the JSON object of its name value pairs. Secret ids allow only letters,
 * digits, hyphens and underscores, so the catalog base path from
 * {@code SECRETS_DB_PATH}, {@code SECRETS_PROJECT_PATH} and the other secret
 * path inputs is joined to the ids with a hyphen, with any other character
 * turned into an underscore, such as {@code semoss-database-<engineId>} or
 * {@code semoss-project-<projectId>-<insightId>-insightencrypt}.
 *
 * Inputs, read from the environment first and then RDF_Map:
 * <ul>
 * <li>{@code GCP_SECRET_MANAGER_PROJECT_ID} the project that holds the secrets,
 * otherwise the project of the default credentials or the metadata server</li>
 * <li>{@code GCP_SECRET_MANAGER_CREDENTIALS_FILE} a service account key file.
 * Without it the Application Default Credentials sign the calls, which is
 * Workload Identity on GKE and {@code gcloud auth application-default login}
 * on a laptop.</li>
 * <li>{@code GCP_SECRET_MANAGER_ENDPOINT} an endpoint override, such as a
 * private service connect address</li>
 * <li>{@code GCP_SECRET_MANAGER_REPLICA_LOCATIONS} comma separated locations
 * to keep new secrets in, such as {@code us-east4}, otherwise Google chooses
 * (automatic replication)</li>
 * </ul>
 *
 * A write adds a new secret version and disables the one before it, so only the
 * latest value stays readable. Disabled versions can be enabled again.
 */
public final class GcpSecretManagerUtil extends AbstractSecrets {

	private static final Logger classLogger = LogManager.getLogger(GcpSecretManagerUtil.class);

	private static final String GCP_SECRET_MANAGER_PROJECT_ID = "GCP_SECRET_MANAGER_PROJECT_ID";
	private static final String GCP_SECRET_MANAGER_CREDENTIALS_FILE = "GCP_SECRET_MANAGER_CREDENTIALS_FILE";
	private static final String GCP_SECRET_MANAGER_ENDPOINT = "GCP_SECRET_MANAGER_ENDPOINT";
	private static final String GCP_SECRET_MANAGER_REPLICA_LOCATIONS = "GCP_SECRET_MANAGER_REPLICA_LOCATIONS";

	private static final String DEFAULT_ENDPOINT = "https://secretmanager.googleapis.com";
	private static final String CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform";
	private static final String NAME_SEPARATOR = "-";
	private static final int MAX_SECRET_ID_LENGTH = 255;
	private static final int MAX_ATTEMPTS = 3;
	private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
	private static final Type MAP_TYPE = new TypeToken<Map<String, Object>>() {
	}.getType();

	private static volatile GcpSecretManagerUtil instance;

	private final String projectId;
	private final String endpoint;
	private final List<String> replicaLocations;
	private final Supplier<String> tokenSupplier;
	private final HttpClient httpClient;

	private GcpSecretManagerUtil() throws IOException {
		this.projectId = resolveProjectId();
		this.endpoint = stripTrailingSlash(
				ValueUtils.defaultIfBlank(ValueUtils.trimToNull(getInput(GCP_SECRET_MANAGER_ENDPOINT)), DEFAULT_ENDPOINT));
		this.replicaLocations = parseLocations(getInput(GCP_SECRET_MANAGER_REPLICA_LOCATIONS));
		this.tokenSupplier = createTokenSupplier(ValueUtils.trimToNull(getInput(GCP_SECRET_MANAGER_CREDENTIALS_FILE)));
		this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
	}

	/**
	 * For tests, to point the store at a fake server with a fixed token.
	 */
	GcpSecretManagerUtil(String projectId, String endpoint, List<String> replicaLocations,
			Supplier<String> tokenSupplier) {
		this.projectId = projectId;
		this.endpoint = stripTrailingSlash(endpoint);
		this.replicaLocations = replicaLocations;
		this.tokenSupplier = tokenSupplier;
		this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
	}

	private String resolveProjectId() {
		String configured = ValueUtils.trimToNull(getInput(GCP_SECRET_MANAGER_PROJECT_ID));
		if (configured != null) {
			return configured;
		}
		// the metadata server knows the project when running keyless on GCP
		String detected = ServiceOptions.getDefaultProjectId();
		return ValueUtils.requireNonBlank(detected, "Must define " + GCP_SECRET_MANAGER_PROJECT_ID
				+ " when the project cannot be found from the default credentials");
	}

	private static Supplier<String> createTokenSupplier(String credentialsFile) throws IOException {
		GoogleCredentials credentials;
		if (credentialsFile != null) {
			try (InputStream stream = new FileInputStream(credentialsFile)) {
				credentials = GoogleCredentials.fromStream(stream);
			}
		} else {
			credentials = GoogleCredentials.getApplicationDefault();
			classLogger.info("No {} configured, using Application Default Credentials for Secret Manager",
					GCP_SECRET_MANAGER_CREDENTIALS_FILE);
		}
		GoogleCredentials scoped = credentials.createScoped(CLOUD_PLATFORM_SCOPE);
		return () -> {
			try {
				scoped.refreshIfExpired();
				return scoped.getAccessToken().getTokenValue();
			} catch (IOException e) {
				throw new IllegalStateException("Unable to get a Google access token for Secret Manager", e);
			}
		};
	}

	/**
	 * Returns the shared Secret Manager connector, creating it on first use.
	 *
	 * @return the connector, or null when the credentials or project could not be
	 *         found from the configured inputs
	 */
	public static GcpSecretManagerUtil getInstance() {
		if (instance == null) {
			synchronized (GcpSecretManagerUtil.class) {
				if (instance == null) {
					try {
						instance = new GcpSecretManagerUtil();
					} catch (Exception e) {
						classLogger.error(
								"Failed to initialize GcpSecretManagerUtil singleton. Verify the configuration for {}, {} and the Google credentials.",
								GCP_SECRET_MANAGER_PROJECT_ID, GCP_SECRET_MANAGER_CREDENTIALS_FILE, e);
					}
				}
			}
		}

		return instance;
	}

	private static List<String> parseLocations(String value) {
		List<String> locations = new ArrayList<>();
		String trimmed = ValueUtils.trimToNull(value);
		if (trimmed != null) {
			for (String location : trimmed.split(",")) {
				String clean = location.trim();
				if (!clean.isEmpty()) {
					locations.add(clean);
				}
			}
		}
		return locations;
	}

	private static String stripTrailingSlash(String value) {
		return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
	}

	/**
	 * Builds a secret id from its parts. Anything outside letters, digits, hyphens
	 * and underscores becomes an underscore, and the parts are joined by a hyphen.
	 *
	 * @param parts the pieces of the id, empty ones are left out
	 * @return the secret id
	 * @throws IllegalArgumentException when the id is longer than Secret Manager
	 *                                  allows
	 */
	static String toSecretId(String... parts) {
		StringBuilder id = new StringBuilder();
		for (String part : parts) {
			String clean = ValueUtils.trimToNull(part);
			if (clean == null) {
				continue;
			}
			if (id.length() > 0) {
				id.append(NAME_SEPARATOR);
			}
			id.append(clean.replaceAll("[^A-Za-z0-9_-]", "_"));
		}
		if (id.length() > MAX_SECRET_ID_LENGTH) {
			throw new IllegalArgumentException(
					"Secret id is longer than " + MAX_SECRET_ID_LENGTH + " characters: " + id.length());
		}
		return id.toString();
	}

	private String getIdForEngine(IEngine.CATALOG_TYPE eType, String engineId) {
		return toSecretId(getBaseForEngine(eType), engineId);
	}

	private String getInsightId(String projectId, String insightId) {
		return toSecretId(getBaseForEngine(IEngine.CATALOG_TYPE.PROJECT), projectId, insightId);
	}

	private String getInsightEncryptionId(String projectId, String insightId) {
		return toSecretId(getBaseForEngine(IEngine.CATALOG_TYPE.PROJECT), projectId, insightId,
				INSIGHT_ENCRYPTION_NAME);
	}

	@Override
	public Map<String, Object> getEngineSecrets(IEngine.CATALOG_TYPE eType, String engineId, String engineName) {
		try {
			return readSecret(getIdForEngine(eType, engineId));
		} catch (Exception e) {
			classLogger.warn(
					"Failed to retrieve engine secrets from GCP Secret Manager (engineId={}, catalogType={}). Returning empty secrets map.",
					engineId, eType, e);
			return new HashMap<>();
		}
	}

	@Override
	public Map<String, Object> getInsightSecrets(String projectId, String projectName, String insightId) {
		try {
			return readSecret(getInsightId(projectId, insightId));
		} catch (Exception e) {
			classLogger.warn(
					"Failed to retrieve insight secrets from GCP Secret Manager (projectId={}, insightId={}). Returning empty secrets map.",
					projectId, insightId, e);
			return new HashMap<>();
		}
	}

	@Override
	public Map<String, Object> getInsightEncryptionSecrets(String projectId, String projectName, String insightId) {
		try {
			Map<String, Object> data = readSecret(getInsightEncryptionId(projectId, insightId));
			if (data.containsKey(IV)) {
				data.put(IV, toInitializationVector(data.get(IV)));
			}
			return data;
		} catch (Exception e) {
			classLogger.warn(
					"Failed to retrieve insight encryption secrets from GCP Secret Manager (projectId={}, insightId={}). Returning empty secrets map.",
					projectId, insightId, e);
			return new HashMap<>();
		}
	}

	@Override
	public boolean appendEngineSecret(IEngine.CATALOG_TYPE eType, String engineId, String engineName, String key,
			Object value) {
		Map<String, Object> nameValuePairs = getEngineSecrets(eType, engineId, engineName);
		nameValuePairs.put(key, value);
		return writeEngineSecrets(eType, engineId, engineName, nameValuePairs);
	}

	@Override
	public boolean writeEngineSecrets(IEngine.CATALOG_TYPE eType, String engineId, String engineName,
			Map<String, Object> nameValuePairs) {
		writeSecret(getIdForEngine(eType, engineId), nameValuePairs);
		return true;
	}

	@Override
	public boolean deleteEngineSecrets(CATALOG_TYPE eType, String engineId, String engineName) {
		String secretId = getIdForEngine(eType, engineId);
		try {
			HttpResponse<String> response = send("DELETE", secretPath(secretId), null);
			if (response.statusCode() == 404) {
				classLogger.debug("No engine secret in GCP Secret Manager to delete (engineId={}).", engineId);
				return true;
			}
			requireSuccess(response, "delete secret " + secretId);
			return true;
		} catch (Exception e) {
			classLogger.warn(
					"Failed to delete engine secret from GCP Secret Manager (engineId={}, catalogType={}).", engineId,
					eType, e);
			return false;
		}
	}

	@Override
	public boolean writeInsightSecret(String projectId, String projectName, String insightId, String key,
			Object value) {
		Map<String, Object> nameValuePairs = getInsightSecrets(projectId, projectName, insightId);
		nameValuePairs.put(key, value);
		return writeInsightSecrets(projectId, projectName, insightId, nameValuePairs);
	}

	@Override
	public boolean writeInsightSecrets(String projectId, String projectName, String insightId,
			Map<String, Object> nameValuePairs) {
		writeSecret(getInsightId(projectId, insightId), nameValuePairs);
		return true;
	}

	@Override
	public boolean writeInsightEncryptionSecrets(String projectId, String projectName, String insightId,
			Map<String, Object> nameValuePairs) {
		writeSecret(getInsightEncryptionId(projectId, insightId), nameValuePairs);
		return true;
	}

	private String secretPath(String secretId) {
		return "/v1/projects/" + this.projectId + "/secrets/" + secretId;
	}

	/**
	 * Reads the latest version of a secret and parses its value as a JSON object.
	 *
	 * @param secretId the secret id
	 * @return the name value pairs of the secret, or an empty map when the secret
	 *         does not exist
	 * @throws IllegalArgumentException when the secret value is not a JSON object
	 */
	private Map<String, Object> readSecret(String secretId) throws IOException {
		HttpResponse<String> response = send("GET", secretPath(secretId) + "/versions/latest:access", null);
		if (response.statusCode() == 404) {
			classLogger.debug("No secret in GCP Secret Manager for '{}'", secretId);
			return new HashMap<>();
		}
		requireSuccess(response, "read secret " + secretId);

		String value;
		try {
			String data = GSON.fromJson(response.body(), JsonObject.class).getAsJsonObject("payload").get("data")
					.getAsString();
			value = new String(Base64.getDecoder().decode(data), StandardCharsets.UTF_8);
		} catch (RuntimeException e) {
			throw new IllegalArgumentException("Secret '" + secretId + "' has no readable payload", e);
		}

		Map<String, Object> data;
		try {
			data = GSON.fromJson(value, MAP_TYPE);
		} catch (JsonSyntaxException e) {
			throw new IllegalArgumentException(
					"Invalid format for secret '" + secretId + "'. Must be a valid string representation of a map", e);
		}
		if (data == null) {
			throw new IllegalArgumentException(
					"Secret '" + secretId + "' has no string value. Must be a valid string representation of a map");
		}
		return new HashMap<>(data);
	}

	/**
	 * Saves the name value pairs as a new version of a secret, creating the secret
	 * when it does not exist yet, and disables the version before it.
	 *
	 * @param secretId       the secret id
	 * @param nameValuePairs the values to store as a JSON object
	 */
	private void writeSecret(String secretId, Map<String, Object> nameValuePairs) {
		String payload = GSON.toJson(Map.of("payload",
				Map.of("data", Base64.getEncoder().encodeToString(GSON.toJson(nameValuePairs).getBytes(StandardCharsets.UTF_8)))));
		try {
			HttpResponse<String> response = send("POST", secretPath(secretId) + ":addVersion", payload);
			if (response.statusCode() == 404) {
				createSecret(secretId);
				response = send("POST", secretPath(secretId) + ":addVersion", payload);
			}
			requireSuccess(response, "add a version to secret " + secretId);
			disablePreviousVersion(secretId, response.body());
		} catch (IOException e) {
			throw new IllegalStateException("Failed to write secret '" + secretId + "' to GCP Secret Manager", e);
		}
	}

	private void createSecret(String secretId) throws IOException {
		Map<String, Object> replication;
		if (this.replicaLocations.isEmpty()) {
			replication = Map.of("automatic", Map.of());
		} else {
			List<Map<String, String>> replicas = new ArrayList<>();
			for (String location : this.replicaLocations) {
				replicas.add(Map.of("location", location));
			}
			replication = Map.of("userManaged", Map.of("replicas", replicas));
		}
		String body = GSON.toJson(Map.of("replication", replication));
		HttpResponse<String> response = send("POST",
				"/v1/projects/" + this.projectId + "/secrets?secretId=" + URLEncoder.encode(secretId, StandardCharsets.UTF_8),
				body);
		// another request may have created it first
		if (response.statusCode() != 409) {
			requireSuccess(response, "create secret " + secretId);
		}
	}

	/**
	 * Disables the version before the one just added so a replaced value cannot be
	 * read again. Failing to do so does not fail the write.
	 */
	private void disablePreviousVersion(String secretId, String addVersionBody) {
		try {
			JsonElement name = GSON.fromJson(addVersionBody, JsonObject.class).get("name");
			String versionName = name == null ? "" : name.getAsString();
			long version = Long.parseLong(versionName.substring(versionName.lastIndexOf('/') + 1));
			if (version > 1) {
				HttpResponse<String> response = send("POST", secretPath(secretId) + "/versions/" + (version - 1) + ":disable",
						"{}");
				if (response.statusCode() >= 300) {
					classLogger.debug("Previous version of secret '{}' was not disabled, status {}", secretId,
							response.statusCode());
				}
			}
		} catch (Exception e) {
			classLogger.warn("Could not disable the previous version of secret '{}'", secretId, e);
		}
	}

	private static void requireSuccess(HttpResponse<String> response, String action) {
		int status = response.statusCode();
		if (status >= 200 && status < 300) {
			return;
		}
		// the body is Google's error message, it never carries the secret value
		throw new IllegalStateException("GCP Secret Manager failed to " + action + ", status " + status + ": "
				+ response.body());
	}

	/**
	 * Calls the REST API, retrying throttling and server errors.
	 */
	private HttpResponse<String> send(String method, String path, String body) throws IOException {
		HttpResponse<String> response = null;
		for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
			HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(this.endpoint + path))
					.timeout(REQUEST_TIMEOUT).header("Authorization", "Bearer " + this.tokenSupplier.get())
					.header("Content-Type", "application/json");
			request.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
					: HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
			try {
				response = this.httpClient.send(request.build(), HttpResponse.BodyHandlers.ofString());
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IOException("Interrupted while calling GCP Secret Manager", e);
			}
			int status = response.statusCode();
			if (status != 429 && status < 500) {
				return response;
			}
			try {
				Thread.sleep(200L * attempt);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IOException("Interrupted while calling GCP Secret Manager", e);
			}
		}
		return response;
	}

}
