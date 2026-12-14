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
package prerna.engine.impl.model.runai;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.util.runai.RunaiClient;
import prerna.util.runai.RunaiJson;
import prerna.util.runai.RunaiSettings;
import prerna.util.runai.RunaiSettings.StopMode;
import prerna.util.runai.RunaiSettings.TokenApiVersion;

/**
 * Local in-memory HTTP test double for the NVIDIA Run:ai control-plane REST
 * API. Supports OAuth2 tokens, clusters, projects, node pools, GPU telemetry,
 * workloads, inferences (CRUD + PATCH), templates, endpoints, diagnostics, and
 * metrics.
 */
final class FakeRunaiApi implements AutoCloseable {

	static final String CLUSTER_ID = "11111111-1111-1111-1111-111111111111";
	static final String PROJECT_ID = "42";
	static final String DEPARTMENT_ID = "22222222-2222-2222-2222-222222222222";
	static final String TEMPLATE_ID = "33333333-3333-3333-3333-333333333333";

	record RecordedRequest(String method, String path, String query, String body) {
	}

	final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
	final Map<String, JsonObject> workloads = new ConcurrentHashMap<>();
	final Map<String, JsonObject> inferences = new ConcurrentHashMap<>();
	final Map<String, JsonArray> endpointsByWorkload = new ConcurrentHashMap<>();
	final Map<String, JsonArray> eventsByWorkload = new ConcurrentHashMap<>();
	final Map<String, JsonArray> podsByWorkload = new ConcurrentHashMap<>();
	final Map<String, JsonArray> revisionsByWorkload = new ConcurrentHashMap<>();
	final Map<String, JsonObject> templates = new ConcurrentHashMap<>();

	volatile double freeGpus = 4.0;
	volatile double totalGpus = 8.0;
	volatile double allocatedGpus = 4.0;
	volatile double projectQuotaGpus = 4.0;
	volatile double projectAllocatedGpus = 1.0;
	volatile boolean nimMetricsUnavailable = false;
	volatile boolean projectScopedOnly = false;

	private final HttpServer server;

	FakeRunaiApi() throws IOException {
		this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		this.server.createContext("/", this::handle);
		this.server.start();
		seedDefaults();
	}

	URI baseUrl() {
		return URI.create("http://127.0.0.1:" + this.server.getAddress().getPort());
	}

	RunaiModelService service() {
		RunaiSettings.Config config = new RunaiSettings.Config(baseUrl(), "semoss-sa", "secret-123",
				TokenApiVersion.V2, CLUSTER_ID, PROJECT_ID, "gpu-pool", StopMode.DELETE, null, 5, 15);
		Clock fixed = Clock.fixed(Instant.parse("2026-12-08T12:00:00Z"), ZoneOffset.UTC);
		return new RunaiModelService(new RunaiClient(config, fixed), config, fixed);
	}

	private void seedDefaults() {
		JsonObject tpl = JsonParser.parseString("""
				{
				  "meta": {
				    "id": "%s",
				    "name": "llama-3-8b-vllm",
				    "scope": "tenant",
				    "description": "vLLM Llama 3 8B"
				  },
				  "spec": {
				    "image": "vllm/vllm-openai:latest",
				    "compute": { "gpuDevicesRequest": 1 },
				    "servingPort": { "container": 8000, "protocol": "http", "authorizationType": "public" }
				  },
				  "runnable": { "isRunnable": true }
				}
				""".formatted(TEMPLATE_ID)).getAsJsonObject();
		this.templates.put(TEMPLATE_ID, tpl);
	}

	void addRunningInference(String workloadId, String name, String phase, int runningPods, Integer minReplicas,
			String endpointUrl, String authType) {
		JsonObject w = JsonParser.parseString("""
				{
				  "id": "%s",
				  "name": "%s",
				  "type": "Inference",
				  "clusterId": "%s",
				  "projectId": "%s",
				  "projectName": "ml-team",
				  "departmentId": "%s",
				  "departmentName": "engineering",
				  "namespace": "runai-ml-team",
				  "phase": "%s",
				  "k8sPhase": "%s",
				  "runningPods": %d,
				  "requestedPods": 1,
				  "allocatedResources": { "gpu": { "value": %d } },
				  "workloadRequestedResources": { "gpu": { "value": 1 } },
				  "currentNodePools": ["gpu-pool"],
				  "images": ["vllm/vllm-openai:latest"],
				  "createdAt": "2026-12-08T11:00:00Z"
				}
				""".formatted(workloadId, name, CLUSTER_ID, PROJECT_ID, DEPARTMENT_ID, phase, phase, runningPods,
				runningPods > 0 ? 1 : 0)).getAsJsonObject();
		this.workloads.put(workloadId, w);

		JsonObject inf = JsonParser.parseString("""
				{
				  "workloadId": "%s",
				  "name": "%s",
				  "requestedName": "%s",
				  "clusterId": "%s",
				  "projectId": "%s",
				  "departmentId": "%s",
				  "createdBy": "admin@semoss.org",
				  "createdAt": "2026-12-08T11:00:00Z",
				  "desiredPhase": "Running",
				  "actualPhase": "%s",
				  "spec": {
				    "image": "vllm/vllm-openai:latest",
				    "compute": { "gpuDevicesRequest": 1 },
				    "nodePools": ["gpu-pool"],
				    "servingPort": { "container": 8000, "protocol": "http", "authorizationType": "%s" },
				    "autoscaling": { "minReplicas": %d, "maxReplicas": 2, "metric": "concurrency", "metricThreshold": 10 }
				  }
				}
				""".formatted(workloadId, name, name, CLUSTER_ID, PROJECT_ID, DEPARTMENT_ID, phase, authType,
				minReplicas == null ? 1 : minReplicas)).getAsJsonObject();
		this.inferences.put(workloadId, inf);

		if (endpointUrl != null) {
			JsonArray eps = new JsonArray();
			JsonObject ep = new JsonObject();
			ep.addProperty("url", endpointUrl);
			ep.addProperty("protocol", endpointUrl.startsWith("https") ? "HTTPS" : "HTTP");
			ep.addProperty("tlsEnabled", endpointUrl.startsWith("https"));
			eps.add(ep);
			this.endpointsByWorkload.put(workloadId, eps);
		}
	}

	private void handle(HttpExchange exchange) throws IOException {
		String method = exchange.getRequestMethod();
		String path = exchange.getRequestURI().getPath();
		String query = exchange.getRequestURI().getQuery();
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
		this.requests.add(new RecordedRequest(method, path, query, body));

		if ("POST".equals(method) && "/api/v2/token".equals(path)) {
			respond(exchange, 200, "{\"access_token\":\"runai-test-token\",\"token_type\":\"Bearer\",\"expires_in\":3600}");
			return;
		}
		if (!"Bearer runai-test-token".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
			respond(exchange, 401, "{\"code\":401,\"message\":\"Unauthorized\"}");
			return;
		}

		if ("GET".equals(method) && "/api/v1/clusters".equals(path)) {
			if (this.projectScopedOnly) {
				respond(exchange, 403, "{\"code\":403,\"message\":\"Insufficient permissions\"}");
				return;
			}
			respond(exchange, 200, "[{\"uuid\":\"" + CLUSTER_ID
					+ "\",\"name\":\"dgx-prod\",\"version\":\"2.21.0\",\"status\":{\"state\":\"Connected\"}}]");
			return;
		}
		if ("GET".equals(method) && "/api/v1/clusters/minimal".equals(path)) {
			respond(exchange, 200, "{\"clusters\":[{\"uuid\":\"" + CLUSTER_ID
					+ "\",\"name\":\"dgx-prod\",\"version\":\"3.0.26\",\"state\":\"Connected\"}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/org-unit/departments".equals(path)) {
			respond(exchange, 200, "{\"departments\":[{\"id\":\"" + DEPARTMENT_ID
					+ "\",\"name\":\"engineering\",\"clusterId\":\"" + CLUSTER_ID + "\"}]}");
			return;
		}
		if ("GET".equals(method) && ("/api/v1/org-unit/projects/" + PROJECT_ID).equals(path)) {
			respond(exchange, 200, "{\"id\":\"" + PROJECT_ID + "\",\"name\":\"ml-team\",\"clusterId\":\"" + CLUSTER_ID
					+ "\",\"parentId\":\"" + DEPARTMENT_ID + "\",\"totalResources\":{\"gpuQuota\":"
					+ this.projectQuotaGpus + "},\"status\":{\"namespace\":\"runai-ml-team\",\"nodePoolQuotaStatuses\":["
					+ "{\"nodePoolName\":\"gpu-pool\",\"allocated\":{\"gpu\":" + this.projectAllocatedGpus
					+ "},\"allocatedNonPreemptible\":{\"gpu\":" + this.projectAllocatedGpus
					+ "},\"requested\":{\"gpu\":" + this.projectAllocatedGpus + "}}]}}");
			return;
		}
		if ("GET".equals(method) && ("/api/v1/org-unit/projects/" + PROJECT_ID + "/metrics").equals(path)) {
			respond(exchange, 200,
					"{\"measurements\":[{\"type\":\"GPU_UTILIZATION\",\"values\":[{\"timestamp\":\"2026-12-08T11:55:00Z\",\"value\":\"55.0\"}]}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/org-unit/projects".equals(path)) {
			respond(exchange, 200, "{\"projects\":[{\"id\":\"" + PROJECT_ID + "\",\"name\":\"ml-team\",\"clusterId\":\""
					+ CLUSTER_ID + "\",\"parentId\":\"" + DEPARTMENT_ID
					+ "\",\"totalResources\":{\"gpuQuota\":" + this.projectQuotaGpus + "}}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/node-pools".equals(path)) {
			if (this.projectScopedOnly) {
				respond(exchange, 403, "{\"code\":403,\"message\":\"Insufficient permissions\"}");
				return;
			}
			respond(exchange, 200, "{\"nodepools\":[{\"id\":\"np-1\",\"name\":\"gpu-pool\",\"clusterId\":\""
					+ CLUSTER_ID + "\",\"phase\":\"Ready\"}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/node-pools/minimal".equals(path)) {
			respond(exchange, 200, "{\"nodepools\":[{\"id\":\"np-1\",\"name\":\"gpu-pool\",\"clusterId\":\""
					+ CLUSTER_ID
					+ "\",\"phase\":\"Ready\",\"gpuTypes\":[{\"type\":\"NVIDIA-GB300\",\"gpuMemoryBytes\":298013687808,\"totalDevices\":72}]}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/nodes/telemetry".equals(path)) {
			if (this.projectScopedOnly) {
				respond(exchange, 403, "{\"code\":403,\"message\":\"Insufficient permissions\"}");
				return;
			}
			double val = query != null && query.contains("FREE_GPUS") ? this.freeGpus
					: (query != null && query.contains("ALLOCATED_GPUS") ? this.allocatedGpus : this.totalGpus);
			respond(exchange, 200,
					"{\"type\":\"GPU\",\"timestamp\":\"2026-12-08 12:00:00.000\",\"values\":[{\"value\":\"" + val
							+ "\"}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/org-unit/projects/telemetry".equals(path)) {
			double val = query != null && query.contains("GPU_QUOTA") ? this.projectQuotaGpus
					: this.projectAllocatedGpus;
			respond(exchange, 200, "{\"type\":\"PROJECT\",\"timestamp\":\"2026-12-08 12:00:00.000\",\"values\":["
					+ "{\"value\":\"" + val + "\",\"groups\":[{\"key\":\"project\",\"value\":\"" + PROJECT_ID
					+ "\",\"name\":\"ml-team\"}]}]}");
			return;
		}
		if ("GET".equals(method) && "/api/v1/workload-templates/inferences".equals(path)) {
			JsonObject resp = new JsonObject();
			JsonArray entries = new JsonArray();
			this.templates.values().forEach(entries::add);
			resp.add("entries", entries);
			resp.add("pagination", new JsonObject());
			respond(exchange, 200, resp.toString());
			return;
		}
		if ("POST".equals(method) && "/api/v1/workload-templates/inferences".equals(path)) {
			JsonObject req = JsonParser.parseString(body).getAsJsonObject();
			String id = UUID.randomUUID().toString();
			JsonObject meta = RunaiJson.obj(req, "meta").deepCopy();
			meta.addProperty("id", id);
			JsonObject stored = new JsonObject();
			stored.add("meta", meta);
			stored.add("spec", req.get("spec"));
			this.templates.put(id, stored);
			respond(exchange, 201, stored.toString());
			return;
		}
		if (path.startsWith("/api/v1/workload-templates/inferences/")) {
			String id = path.substring("/api/v1/workload-templates/inferences/".length());
			if ("GET".equals(method)) {
				JsonObject tpl = this.templates.get(id);
				if (tpl == null) {
					respond(exchange, 404, "{\"code\":404,\"message\":\"Template not found\"}");
				} else {
					respond(exchange, 200, tpl.toString());
				}
				return;
			}
			if ("DELETE".equals(method)) {
				this.templates.remove(id);
				respond(exchange, 204, "");
				return;
			}
		}
		if ("GET".equals(method) && "/api/v1/workloads".equals(path)) {
			JsonObject resp = new JsonObject();
			JsonArray arr = new JsonArray();
			for (JsonObject w : this.workloads.values()) {
				arr.add(w);
			}
			resp.add("workloads", arr);
			respond(exchange, 200, resp.toString());
			return;
		}
		if ("POST".equals(method) && "/api/v1/workloads/inferences".equals(path)) {
			JsonObject req = JsonParser.parseString(body).getAsJsonObject();
			String id = UUID.randomUUID().toString();
			String name = RunaiJson.str(req, "name");
			addRunningInference(id, name, "Creating", 0,
					RunaiJson.integer(req, "spec", "autoscaling", "minReplicas"),
					"https://" + name + ".inference.example.com", "public");
			respond(exchange, 202, this.inferences.get(id).toString());
			return;
		}
		if (path.startsWith("/api/v1/workloads/inferences/revisions/")) {
			String rest = path.substring("/api/v1/workloads/inferences/revisions/".length());
			if (rest.endsWith("/events")) {
				respond(exchange, 200, "{\"events\":[{\"id\":\"re-1\",\"type\":\"Warning\",\"reason\":\"FailedScheduling\",\"message\":\"0/2 nodes available: insufficient nvidia.com/gpu\"}]}");
				return;
			}
			if (rest.endsWith("/pods")) {
				respond(exchange, 200, "{\"pods\":[{\"id\":\"rp-1\",\"name\":\"rev-pod-0\",\"k8sPhase\":\"Pending\"}]}");
				return;
			}
		}
		if (path.startsWith("/api/v1/workloads/inferences/")) {
			String rest = path.substring("/api/v1/workloads/inferences/".length());
			if (rest.endsWith("/revisions")) {
				String id = rest.substring(0, rest.length() - "/revisions".length());
				JsonArray revs = this.revisionsByWorkload.getOrDefault(id, new JsonArray());
				JsonObject resp = new JsonObject();
				resp.add("revisions", revs);
				respond(exchange, 200, resp.toString());
				return;
			}
			if (rest.endsWith("/metrics")) {
				respond(exchange, 200, "{\"measurements\":[{\"type\":\"THROUGHPUT\",\"values\":[{\"timestamp\":\"2026-12-08T11:55:00Z\",\"value\":\"42.5\"}]}]}");
				return;
			}
			String id = rest;
			if ("GET".equals(method)) {
				JsonObject inf = this.inferences.get(id);
				if (inf == null) {
					respond(exchange, 404, "{\"code\":404,\"message\":\"Inference not found\"}");
				} else {
					respond(exchange, 200, inf.toString());
				}
				return;
			}
			if ("PATCH".equals(method)) {
				JsonObject existing = this.inferences.get(id);
				if (existing == null) {
					respond(exchange, 404, "{\"code\":404,\"message\":\"Inference not found\"}");
					return;
				}
				JsonObject patch = JsonParser.parseString(body).getAsJsonObject();
				JsonObject patchSpec = RunaiJson.obj(patch, "spec");
				JsonObject targetSpec = RunaiJson.obj(existing, "spec");
				if (patchSpec != null && targetSpec != null) {
					for (Map.Entry<String, JsonElement> entry : patchSpec.entrySet()) {
						if (entry.getValue().isJsonObject() && targetSpec.has(entry.getKey())
								&& targetSpec.get(entry.getKey()).isJsonObject()) {
							JsonObject merged = targetSpec.getAsJsonObject(entry.getKey());
							for (Map.Entry<String, JsonElement> sub : entry.getValue().getAsJsonObject().entrySet()) {
								merged.add(sub.getKey(), sub.getValue());
							}
						} else {
							targetSpec.add(entry.getKey(), entry.getValue());
						}
					}
					Integer newMin = RunaiJson.integer(targetSpec, "autoscaling", "minReplicas");
					if (newMin != null && newMin == 0 && this.workloads.containsKey(id)) {
						this.workloads.get(id).addProperty("runningPods", 0);
						this.workloads.get(id).addProperty("phase", "Running");
					}
				}
				respond(exchange, 202, existing.toString());
				return;
			}
			if ("DELETE".equals(method)) {
				this.inferences.remove(id);
				this.workloads.remove(id);
				respond(exchange, 202, "{}");
				return;
			}
		}
		if (path.startsWith("/api/v1/workloads/")) {
			String rest = path.substring("/api/v1/workloads/".length());
			if (rest.endsWith("/endpoints")) {
				String id = rest.substring(0, rest.length() - "/endpoints".length());
				JsonObject resp = new JsonObject();
				resp.add("endpoints", this.endpointsByWorkload.getOrDefault(id, new JsonArray()));
				respond(exchange, 200, resp.toString());
				return;
			}
			if (rest.endsWith("/events")) {
				String id = rest.substring(0, rest.length() - "/events".length());
				JsonObject resp = new JsonObject();
				resp.add("events", this.eventsByWorkload.getOrDefault(id, new JsonArray()));
				respond(exchange, 200, resp.toString());
				return;
			}
			if (rest.endsWith("/history")) {
				respond(exchange, 200, "{\"records\":[{\"timestamp\":\"2026-12-08T11:00:00Z\",\"phase\":\"Running\"}]}");
				return;
			}
			if (rest.endsWith("/pods")) {
				String id = rest.substring(0, rest.length() - "/pods".length());
				JsonObject resp = new JsonObject();
				resp.add("pods", this.podsByWorkload.getOrDefault(id, new JsonArray()));
				respond(exchange, 200, resp.toString());
				return;
			}
			if (rest.endsWith("/metrics")) {
				if (this.nimMetricsUnavailable && query != null && query.contains("NIM_")) {
					respond(exchange, 400, "{\"code\":400,\"message\":\"NIM metrics not supported\"}");
					return;
				}
				respond(exchange, 200, "{\"measurements\":[{\"type\":\"GPU_UTILIZATION\",\"values\":[{\"timestamp\":\"2026-12-08T11:55:00Z\",\"value\":\"78.0\"}]}]}");
				return;
			}
			JsonObject w = this.workloads.get(rest);
			if (w == null) {
				respond(exchange, 404, "{\"code\":404,\"message\":\"Workload not found\"}");
			} else {
				respond(exchange, 200, w.toString());
			}
			return;
		}
		if ("GET".equals(method) && path.startsWith("/api/v1/clusters/") && path.endsWith("/metrics")) {
			if (this.projectScopedOnly) {
				respond(exchange, 403, "{\"code\":403,\"message\":\"Insufficient permissions\"}");
				return;
			}
			respond(exchange, 200, "{\"measurements\":[{\"type\":\"GPU_UTILIZATION\",\"values\":[{\"timestamp\":\"2026-12-08T11:55:00Z\",\"value\":\"65.5\"}]}]}");
			return;
		}
		if ("GET".equals(method) && path.startsWith("/api/v1/nodes/") && path.endsWith("/metrics")) {
			respond(exchange, 200, "{\"measurements\":[{\"type\":\"GPU_UTILIZATION_PER_GPU\",\"labels\":{\"gpu\":\"0\"},\"values\":[{\"timestamp\":\"2026-12-08T11:55:00Z\",\"value\":\"82.0\"}]}]}");
			return;
		}

		respond(exchange, 404, "{\"code\":404,\"message\":\"Unhandled fake path: " + method + " " + path + "\"}");
	}

	private static void respond(HttpExchange exchange, int code, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(code, bytes.length == 0 ? -1 : bytes.length);
		if (bytes.length > 0) {
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(bytes);
			}
		}
	}

	@Override
	public void close() {
		this.server.stop(0);
	}
}
