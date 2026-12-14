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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.io.connector.secrets.ISecrets;
import prerna.util.InternalUtility;

/**
 * The GCP Secret Manager secret store against an in-JVM fake of the REST API
 * that keeps versions the way Secret Manager does.
 */
class GcpSecretManagerUnitTests {

	private static final String PROJECT = "test-project";
	private static final String TOKEN = "fake-token";
	private static final Gson GSON = new Gson();
	private static final Pattern SECRET = Pattern.compile("/v1/projects/" + PROJECT + "/secrets/([^/:]+)(.*)");

	private static HttpServer server;
	private static Properties savedCoreProp;
	private static final Map<String, List<String>> versions = new ConcurrentHashMap<>();
	private static final Map<String, Map<Integer, Boolean>> disabled = new ConcurrentHashMap<>();
	private static final Map<String, String> replication = new ConcurrentHashMap<>();
	private static final List<String> badAuth = new ArrayList<>();

	private static GcpSecretManagerUtil secrets;

	@BeforeAll
	static void startFakeSecretManager() throws Exception {
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", GcpSecretManagerUnitTests::handle);
		server.start();

		Properties settings = new Properties();
		settings.setProperty(ISecrets.SECRETS_DB_PATH, "semoss/database");
		settings.setProperty(ISecrets.SECRETS_PROJECT_PATH, "semoss/project");
		savedCoreProp = InternalUtility.getCoreProp();
		InternalUtility.setCoreProp(settings);

		secrets = new GcpSecretManagerUtil(PROJECT, "http://127.0.0.1:" + server.getAddress().getPort() + "/",
				List.of(), () -> TOKEN);
	}

	@AfterAll
	static void stopFakeSecretManager() {
		InternalUtility.setCoreProp(savedCoreProp);
		if (server != null) {
			server.stop(0);
		}
	}

	private static void handle(HttpExchange exchange) throws IOException {
		String auth = exchange.getRequestHeaders().getFirst("Authorization");
		if (!("Bearer " + TOKEN).equals(auth)) {
			badAuth.add(exchange.getRequestURI().toString());
		}
		String method = exchange.getRequestMethod();
		String path = exchange.getRequestURI().getPath();
		String query = exchange.getRequestURI().getQuery();
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);

		int status = 404;
		String response = "{\"error\":{\"code\":404,\"status\":\"NOT_FOUND\"}}";

		if (method.equals("POST") && path.equals("/v1/projects/" + PROJECT + "/secrets")) {
			String id = query.substring(query.indexOf("secretId=") + "secretId=".length());
			if (versions.containsKey(id)) {
				status = 409;
				response = "{\"error\":{\"code\":409,\"status\":\"ALREADY_EXISTS\"}}";
			} else {
				versions.put(id, new ArrayList<>());
				disabled.put(id, new ConcurrentHashMap<>());
				replication.put(id, GSON.fromJson(body, JsonObject.class).get("replication").toString());
				status = 200;
				response = "{}";
			}
		} else {
			Matcher m = SECRET.matcher(path);
			if (m.matches() && versions.containsKey(m.group(1))) {
				String id = m.group(1);
				String rest = m.group(2);
				List<String> list = versions.get(id);
				if (method.equals("POST") && rest.equals(":addVersion")) {
					String data = GSON.fromJson(body, JsonObject.class).getAsJsonObject("payload").get("data")
							.getAsString();
					list.add(data);
					status = 200;
					response = "{\"name\":\"projects/1/secrets/" + id + "/versions/" + list.size() + "\"}";
				} else if (method.equals("GET") && rest.equals("/versions/latest:access")) {
					if (list.isEmpty() || disabled.get(id).containsKey(list.size())) {
						status = 400;
						response = "{\"error\":{\"status\":\"FAILED_PRECONDITION\"}}";
					} else {
						status = 200;
						response = "{\"payload\":{\"data\":\"" + list.get(list.size() - 1) + "\"}}";
					}
				} else if (method.equals("POST") && rest.matches("/versions/\\d+:disable")) {
					disabled.get(id).put(Integer.parseInt(rest.replaceAll("\\D", "")), true);
					status = 200;
					response = "{}";
				} else if (method.equals("DELETE") && rest.isEmpty()) {
					versions.remove(id);
					status = 200;
					response = "{}";
				}
			}
		}

		byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(status, bytes.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(bytes);
		}
	}

	private static String newId() {
		return UUID.randomUUID().toString();
	}

	private static String decode(String data) {
		return new String(Base64.getDecoder().decode(data), StandardCharsets.UTF_8);
	}

	@Test
	void anEnginesSecretsAreReadBackAsTheyWereWritten() {
		String engineId = newId();
		Map<String, Object> written = Map.of("USERNAME", "sales_reader", "PASSWORD", "p\"a's\\s<w>&o=r\nd",
				"HOSTNAME", "db.example.com");

		assertTrue(secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", written));

		assertEquals(written, secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
		// the slash of the base path cannot be in a secret id
		assertTrue(versions.containsKey("semoss_database-" + engineId));
		assertTrue(badAuth.isEmpty());
	}

	@Test
	void writingAgainReplacesTheValueAndDisablesTheOldVersion() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("PASSWORD", "old"));
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("PASSWORD", "new"));

		assertEquals(Map.of("PASSWORD", "new"), secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
		String id = "semoss_database-" + engineId;
		assertEquals(2, versions.get(id).size());
		assertTrue(disabled.get(id).containsKey(1));
		assertFalse(disabled.get(id).containsKey(2));
	}

	@Test
	void appendingKeepsTheKeysAlreadyThere() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.MODEL, engineId, "Model", new HashMap<>(Map.of("A", "1")));
		secrets.appendEngineSecret(CATALOG_TYPE.MODEL, engineId, "Model", "B", "2");

		assertEquals(Map.of("A", "1", "B", "2"), secrets.getEngineSecrets(CATALOG_TYPE.MODEL, engineId, "Model"));
	}

	@Test
	void aSecretThatDoesNotExistReadsAsEmpty() {
		assertTrue(secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, newId(), "Missing").isEmpty());
		assertTrue(secrets.getInsightSecrets(newId(), "P", newId()).isEmpty());
	}

	@Test
	void deletingRemovesTheSecretAndTolerates404() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales", Map.of("A", "1"));

		assertTrue(secrets.deleteEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
		assertTrue(secrets.getEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales").isEmpty());
		assertTrue(secrets.deleteEngineSecrets(CATALOG_TYPE.DATABASE, engineId, "Sales"));
	}

	@Test
	void insightSecretsLiveUnderTheProjectAndTheEncryptionKeyKeepsItsBytes() {
		String projectId = newId();
		String insightId = newId();
		secrets.writeInsightSecret(projectId, "P", insightId, "TOKEN", "abc");
		assertEquals(Map.of("TOKEN", "abc"), secrets.getInsightSecrets(projectId, "P", insightId));
		assertTrue(versions.containsKey("semoss_project-" + projectId + "-" + insightId));

		byte[] iv = new byte[] { 1, -2, 3, 127, -128, 0, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0 };
		secrets.writeInsightEncryptionSecrets(projectId, "P", insightId,
				Map.of(ISecrets.SECRET, "s", ISecrets.SALT, "salt", ISecrets.IV, iv));

		Map<String, Object> read = secrets.getInsightEncryptionSecrets(projectId, "P", insightId);
		assertEquals("s", read.get(ISecrets.SECRET));
		assertArrayEquals(iv, (byte[]) read.get(ISecrets.IV));
		assertTrue(versions.containsKey("semoss_project-" + projectId + "-" + insightId + "-insightencrypt"));
	}

	@Test
	void replicaLocationsPinNewSecretsToThoseLocations() {
		GcpSecretManagerUtil pinned = new GcpSecretManagerUtil(PROJECT,
				"http://127.0.0.1:" + server.getAddress().getPort(), List.of("us-east4", "us-east5"), () -> TOKEN);
		String engineId = newId();
		pinned.writeEngineSecrets(CATALOG_TYPE.STORAGE, engineId, "S", Map.of("A", "1"));

		String id = versions.keySet().stream().filter(k -> k.endsWith(engineId)).findFirst().orElseThrow();
		assertEquals("{\"userManaged\":{\"replicas\":[{\"location\":\"us-east4\"},{\"location\":\"us-east5\"}]}}",
				replication.get(id));
	}

	@Test
	void newSecretsUseAutomaticReplicationByDefault() {
		String engineId = newId();
		secrets.writeEngineSecrets(CATALOG_TYPE.VECTOR, engineId, "V", Map.of("A", "1"));

		String id = versions.keySet().stream().filter(k -> k.endsWith(engineId)).findFirst().orElseThrow();
		assertEquals("{\"automatic\":{}}", replication.get(id));
	}

	@Test
	void secretIdsKeepOnlyWhatSecretManagerAllows() {
		assertEquals("semoss_database-abc-def_1", GcpSecretManagerUtil.toSecretId("semoss/database", "abc-def.1"));
		assertEquals("abc", GcpSecretManagerUtil.toSecretId(null, "abc"));
		assertThrows(IllegalArgumentException.class, () -> GcpSecretManagerUtil.toSecretId("x".repeat(300)));
	}

}
