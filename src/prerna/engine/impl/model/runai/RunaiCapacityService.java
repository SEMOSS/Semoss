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

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonObject;

import prerna.util.runai.RunaiApiException;
import prerna.util.runai.RunaiClient;
import prerna.util.runai.RunaiJson;

/**
 * Discovers NVIDIA Run:ai clusters, departments, projects, and node pools, and
 * aggregates node/project GPU telemetry for capacity dashboards and pre-flight
 * start checks.
 */
public final class RunaiCapacityService {

	private static final Logger classLogger = LogManager.getLogger(RunaiCapacityService.class);
	private static final double EPSILON = 1e-6;

	public record CapacityDecision(boolean allowed, String reason, Double requestedGpus, Double freeGpus,
			Double projectQuotaGpus, Double projectAllocatedGpus, List<Map<String, Object>> activeHolders) {

		public Map<String, Object> toMap() {
			Map<String, Object> map = new LinkedHashMap<>();
			map.put("allowed", this.allowed);
			map.put("reason", this.reason);
			map.put("requestedGpus", this.requestedGpus);
			map.put("freeGpus", this.freeGpus);
			map.put("projectQuotaGpus", this.projectQuotaGpus);
			map.put("projectAllocatedGpus", this.projectAllocatedGpus);
			map.put("activeHolders", this.activeHolders);
			return map;
		}
	}

	private final RunaiClient client;
	private final Clock clock;

	public RunaiCapacityService(RunaiClient client, Clock clock) {
		this.client = client;
		this.clock = clock == null ? Clock.systemUTC() : clock;
	}

	public List<Map<String, Object>> listClusters() {
		JsonObject response;
		try {
			response = this.client.get(RunaiClient.path("api", "v1", "clusters"));
		} catch (RunaiApiException e) {
			if (!e.isUnauthorized()) {
				throw e;
			}
			classLogger.debug("Tenant cluster list unauthorized; falling back to /api/v1/clusters/minimal");
			response = this.client.get(RunaiClient.path("api", "v1", "clusters", "minimal"));
		}
		List<JsonObject> clusters = RunaiJson.objects(response, "items");
		if (clusters.isEmpty()) {
			clusters = RunaiJson.objects(response, "clusters");
		}
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject cluster : clusters) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("clusterId", RunaiJson.str(cluster, "uuid"));
			entry.put("name", RunaiJson.str(cluster, "name"));
			entry.put("domain", RunaiJson.str(cluster, "domain"));
			entry.put("version", RunaiJson.str(cluster, "version"));
			String state = RunaiJson.str(cluster, "status", "state");
			if (state == null) {
				state = RunaiJson.str(cluster, "state");
			}
			entry.put("state", state);
			entry.put("lastLiveness", RunaiJson.str(cluster, "lastLiveness"));
			entry.put("createdAt", RunaiJson.str(cluster, "createdAt"));
			result.add(entry);
		}
		return result;
	}

	public List<Map<String, Object>> listDepartments(String clusterId) {
		RunaiClient.Request request = RunaiClient.path("api", "v1", "org-unit", "departments");
		if (clusterId != null && !clusterId.isBlank()) {
			request.query("filterBy", "clusterId==" + clusterId.strip());
		}
		List<JsonObject> departments = this.client.getAllPages(request, "departments");
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject dept : departments) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("departmentId", RunaiJson.str(dept, "id"));
			entry.put("name", RunaiJson.str(dept, "name"));
			entry.put("clusterId", RunaiJson.str(dept, "clusterId"));
			entry.put("description", RunaiJson.str(dept, "description"));
			entry.put("totalResources", RunaiJson.toMap(RunaiJson.obj(dept, "totalResources")));
			entry.put("resources", RunaiJson.toPlainObject(RunaiJson.element(dept, "resources")));
			result.add(entry);
		}
		return result;
	}

	public List<Map<String, Object>> listProjects(String clusterId, String departmentId) {
		RunaiClient.Request request = RunaiClient.path("api", "v1", "org-unit", "projects");
		if (clusterId != null && !clusterId.isBlank()) {
			request.query("filterBy", "clusterId==" + clusterId.strip());
		}
		if (departmentId != null && !departmentId.isBlank()) {
			request.query("filterBy", "parentId==" + departmentId.strip());
		}
		List<JsonObject> projects = this.client.getAllPages(request, "projects");
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject proj : projects) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("projectId", RunaiJson.str(proj, "id"));
			entry.put("name", RunaiJson.str(proj, "name"));
			entry.put("clusterId", RunaiJson.str(proj, "clusterId"));
			entry.put("departmentId", RunaiJson.str(proj, "parentId"));
			entry.put("namespace", RunaiJson.str(proj, "requestedNamespace"));
			entry.put("description", RunaiJson.str(proj, "description"));
			entry.put("gpuQuota", RunaiJson.doubleVal(proj, "totalResources", "gpuQuota"));
			entry.put("totalResources", RunaiJson.toMap(RunaiJson.obj(proj, "totalResources")));
			entry.put("resources", RunaiJson.toPlainObject(RunaiJson.element(proj, "resources")));
			result.add(entry);
		}
		return result;
	}

	public List<Map<String, Object>> listNodePools(String clusterId) {
		JsonObject response;
		try {
			RunaiClient.Request request = RunaiClient.path("api", "v1", "node-pools");
			if (clusterId != null && !clusterId.isBlank()) {
				request.query("filterBy", "clusterId==" + clusterId.strip());
			}
			response = this.client.get(request);
		} catch (RunaiApiException e) {
			if (!e.isUnauthorized()) {
				throw e;
			}
			classLogger.debug("Tenant node-pool list unauthorized; falling back to /api/v1/node-pools/minimal");
			RunaiClient.Request fallback = RunaiClient.path("api", "v1", "node-pools", "minimal");
			if (clusterId != null && !clusterId.isBlank()) {
				fallback.query("filterBy", "clusterId==" + clusterId.strip());
			}
			response = this.client.get(fallback);
		}
		List<JsonObject> pools = RunaiJson.objects(response, "nodepools");
		if (pools.isEmpty()) {
			pools = RunaiJson.objects(response, "items");
		}
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject pool : pools) {
			if (clusterId != null && !clusterId.isBlank()) {
				String poolCluster = RunaiJson.str(pool, "clusterId");
				if (poolCluster != null && !clusterId.strip().equals(poolCluster)) {
					continue;
				}
			}
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("nodePoolId", RunaiJson.str(pool, "id"));
			entry.put("name", RunaiJson.str(pool, "name"));
			entry.put("clusterId", RunaiJson.str(pool, "clusterId"));
			entry.put("phase", RunaiJson.str(pool, "phase"));
			entry.put("gpuNetworkAccelerationDetected",
					RunaiJson.bool(pool, "gpuNetworkAccelerationDetected"));
			entry.put("labelKey", RunaiJson.str(pool, "labelKey"));
			entry.put("labelValue", RunaiJson.str(pool, "labelValue"));
			entry.put("status", RunaiJson.toMap(RunaiJson.obj(pool, "status")));
			entry.put("gpuTypes", RunaiJson.toPlainObject(RunaiJson.element(pool, "gpuTypes")));
			result.add(entry);
		}
		return result;
	}

	public List<Map<String, Object>> listNodes(String clusterId) {
		RunaiClient.Request request = clusterId != null && !clusterId.isBlank()
				? RunaiClient.path("api", "v1", "clusters", clusterId.strip(), "nodes")
				: RunaiClient.path("api", "v1", "nodes");
		JsonObject response = this.client.get(request);
		List<JsonObject> nodes = RunaiJson.objects(response, "nodes");
		if (nodes.isEmpty()) {
			nodes = RunaiJson.objects(response, "items");
		}
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject node : nodes) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("nodeId", RunaiJson.str(node, "id"));
			entry.put("name", RunaiJson.str(node, "name"));
			entry.put("clusterId", RunaiJson.str(node, "clusterUuid"));
			entry.put("nodePool", RunaiJson.str(node, "nodePool"));
			entry.put("status", RunaiJson.str(node, "status"));
			entry.put("gpuInfo", RunaiJson.toMap(RunaiJson.obj(node, "gpuInfo")));
			result.add(entry);
		}
		return result;
	}

	/**
	 * Build a complete GPU/memory capacity and project-quota snapshot from Run:ai
	 * telemetry endpoints plus active workloads holding GPUs.
	 */
	public Map<String, Object> getCapacity(String clusterId, String projectId, String nodePoolName) {
		List<String> warnings = new ArrayList<>();
		Map<String, Object> nodeTelemetry = new LinkedHashMap<>();
		boolean[] nodeTelemetryDenied = { false };
		nodeTelemetry.put("readyGpuNodes",
				readNodeTelemetry("READY_GPU_NODES", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("totalGpuNodes",
				readNodeTelemetry("TOTAL_GPU_NODES", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("fullyFreeGpuNodes",
				readNodeTelemetry("FULLY_FREE_GPU_NODES", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("totalGpus",
				readNodeTelemetry("TOTAL_GPUS", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("readyGpus",
				readNodeTelemetry("READY_GPUS", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("allocatedGpus",
				readNodeTelemetry("ALLOCATED_GPUS", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("freeGpus",
				readNodeTelemetry("FREE_GPUS", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("idleAllocatedGpus",
				readNodeTelemetry("IDLE_ALLOCATED_GPUS", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("totalGpuMemoryBytes",
				readNodeTelemetry("TOTAL_GPU_MEMORY_BYTES", clusterId, nodePoolName, warnings, nodeTelemetryDenied));
		nodeTelemetry.put("usedGpuMemoryBytes",
				readNodeTelemetry("USED_GPU_MEMORY_BYTES", clusterId, nodePoolName, warnings, nodeTelemetryDenied));

		List<Map<String, Object>> nodePools = safeListNodePools(clusterId);
		if (nodeTelemetry.get("totalGpus") == null && !nodePools.isEmpty()) {
			Double poolTotalGpus = sumNodePoolDevices(nodePools, nodePoolName);
			if (poolTotalGpus != null) {
				nodeTelemetry.put("totalGpus", poolTotalGpus);
			}
		}

		Map<String, Object> projectQuota = readProjectQuotaSummary(clusterId, projectId, warnings);
		List<Map<String, Object>> holders = activeGpuHolders(clusterId, projectId, warnings);

		Map<String, Object> snapshot = new LinkedHashMap<>();
		snapshot.put("clusterId", clusterId);
		snapshot.put("projectId", projectId);
		snapshot.put("nodePool", nodePoolName);
		snapshot.put("gpus", nodeTelemetry);
		snapshot.put("nodePools", nodePools);
		snapshot.put("project", projectQuota);
		snapshot.put("activeHolders", holders);
		snapshot.put("warnings", warnings);
		snapshot.put("observedAt", this.clock.instant().toString());
		return snapshot;
	}

	/**
	 * Pre-flight check before submitting or scaling up an inference workload.
	 * Verifies both cluster free GPUs and (when available) project GPU quota.
	 */
	public CapacityDecision checkCanStart(String clusterId, String projectId, String nodePoolName,
			Double requestedGpus) {
		if (requestedGpus == null || requestedGpus <= 0) {
			return new CapacityDecision(true, null, requestedGpus, null, null, null, List.of());
		}
		List<String> warnings = new ArrayList<>();
		Double freeGpus = readNodeTelemetry("FREE_GPUS", clusterId, nodePoolName, warnings, new boolean[] { false });
		Map<String, Object> projectQuota = readProjectQuotaSummary(clusterId, projectId, warnings);
		Double quota = projectQuota == null ? null : asDouble(projectQuota.get("gpuQuota"));
		Double allocated = projectQuota == null ? null : asDouble(projectQuota.get("gpuAllocated"));

		List<String> reasons = new ArrayList<>();
		if (freeGpus != null && freeGpus + EPSILON < requestedGpus) {
			reasons.add("Requested " + formatNum(requestedGpus) + " GPU(s), but only " + formatNum(freeGpus)
					+ " free GPU(s) are available"
					+ (nodePoolName != null && !nodePoolName.isBlank() ? " in node pool " + nodePoolName : "") + ".");
		}
		if (quota != null && allocated != null && allocated + requestedGpus > quota + EPSILON) {
			double remaining = Math.max(0.0, quota - allocated);
			reasons.add("Project " + projectId + " has " + formatNum(remaining) + " of " + formatNum(quota)
					+ " GPU quota remaining (" + formatNum(allocated) + " allocated), which is below the requested "
					+ formatNum(requestedGpus) + " GPU(s).");
		}
		if (reasons.isEmpty()) {
			return new CapacityDecision(true, null, requestedGpus, freeGpus, quota, allocated, List.of());
		}
		List<Map<String, Object>> holders = activeGpuHolders(clusterId, projectId, warnings);
		String reason = String.join(" ", reasons) + " Stop or scale down an active model first, or pass force=[true] "
				+ "to queue it in Run:ai.";
		return new CapacityDecision(false, reason, requestedGpus, freeGpus, quota, allocated, holders);
	}

	private Double readNodeTelemetry(String telemetryType, String clusterId, String nodePoolName, List<String> warnings,
			boolean[] denied) {
		if (denied[0]) {
			return null;
		}
		try {
			RunaiClient.Request request = RunaiClient.path("api", "v1", "nodes", "telemetry")
					.query("telemetryType", telemetryType).query("clusterId", blankToNull(clusterId))
					.query("nodepoolName", blankToNull(nodePoolName));
			JsonObject response = this.client.get(request);
			return sumTelemetryValues(response);
		} catch (RunaiApiException e) {
			classLogger.debug("Node telemetry {} unavailable: {}", telemetryType, e.getMessage());
			if (e.isUnauthorized()) {
				denied[0] = true;
				addUniqueWarning(warnings,
						"Cluster-wide node telemetry is restricted for this Run:ai service account; showing project quota and node-pool inventory.");
			} else {
				addUniqueWarning(warnings, "Node telemetry unavailable (" + telemetryType + "): " + e.getMessage());
			}
			return null;
		}
	}

	private Map<String, Object> readProjectQuotaSummary(String clusterId, String projectId, List<String> warnings) {
		if (projectId == null || projectId.isBlank()) {
			return null;
		}
		String projectName = null;
		String namespace = null;
		Double quota = null;
		Double allocated = null;
		Double nonPreemptible = null;
		Double requested = null;
		Object nodePoolQuotas = null;

		try {
			JsonObject project = this.client.get(RunaiClient.path("api", "v1", "org-unit", "projects", projectId.strip()));
			projectName = RunaiJson.str(project, "name");
			namespace = RunaiJson.str(project, "status", "namespace");
			if (namespace == null || namespace.isBlank()) {
				namespace = RunaiJson.str(project, "requestedNamespace");
			}
			quota = RunaiJson.doubleVal(project, "totalResources", "gpuQuota");
			if (quota == null) {
				quota = sumProjectResourceDeservedGpu(project);
			}
			allocated = RunaiJson.doubleVal(project, "status", "quotaStatus", "allocated", "gpu");
			nonPreemptible = RunaiJson.doubleVal(project, "status", "quotaStatus", "allocatedNonPreemptible", "gpu");
			requested = RunaiJson.doubleVal(project, "status", "quotaStatus", "requested", "gpu");
			List<JsonObject> poolStatuses = RunaiJson.objects(project, "status", "nodePoolQuotaStatuses");
			if (!poolStatuses.isEmpty()) {
				nodePoolQuotas = RunaiJson.toPlainObject(RunaiJson.element(project, "status", "nodePoolQuotaStatuses"));
				if (allocated == null) {
					allocated = sumQuotaStatusGpu(poolStatuses, "allocated");
				}
				if (nonPreemptible == null) {
					nonPreemptible = sumQuotaStatusGpu(poolStatuses, "allocatedNonPreemptible");
				}
				if (requested == null) {
					requested = sumQuotaStatusGpu(poolStatuses, "requested");
				}
			}
		} catch (RunaiApiException e) {
			classLogger.debug("Could not read project {} details directly: {}", projectId, e.getMessage());
		}

		if (quota == null) {
			quota = readProjectTelemetry("GPU_QUOTA", clusterId, projectId, warnings);
		}
		if (allocated == null) {
			allocated = readProjectTelemetry("GPU_ALLOCATION", clusterId, projectId, warnings);
		}
		if (nonPreemptible == null) {
			nonPreemptible = readProjectTelemetry("GPU_ALLOCATION_NON_PREEMPTIBLE", clusterId, projectId, warnings);
		}
		Map<String, Object> map = new LinkedHashMap<>();
		map.put("projectId", projectId);
		map.put("projectName", projectName);
		map.put("namespace", namespace);
		map.put("gpuQuota", quota);
		map.put("gpuAllocated", allocated);
		map.put("gpuAllocatedNonPreemptible", nonPreemptible);
		map.put("gpuRequested", requested);
		map.put("gpuQuotaRemaining",
				quota != null && allocated != null ? Math.max(0.0, quota - allocated) : null);
		if (nodePoolQuotas != null) {
			map.put("nodePoolQuotaStatuses", nodePoolQuotas);
		}
		return map;
	}

	private Double readProjectTelemetry(String telemetryType, String clusterId, String projectId,
			List<String> warnings) {
		try {
			RunaiClient.Request request = RunaiClient.path("api", "v1", "org-unit", "projects", "telemetry")
					.query("telemetryType", telemetryType).query("clusterId", blankToNull(clusterId))
					.query("groupBy", "ProjectId");
			JsonObject response = this.client.get(request);
			List<JsonObject> values = RunaiJson.objects(response, "values");
			double sum = 0.0;
			boolean matched = false;
			for (JsonObject entry : values) {
				if (matchesProject(entry, projectId)) {
					Double v = RunaiJson.doubleVal(entry, "value");
					if (v != null) {
						sum += v;
						matched = true;
					}
				}
			}
			return matched ? sum : null;
		} catch (RunaiApiException e) {
			classLogger.debug("Project telemetry {} unavailable: {}", telemetryType, e.getMessage());
			addUniqueWarning(warnings, "Project telemetry unavailable (" + telemetryType + "): " + e.getMessage());
			return null;
		}
	}

	private List<Map<String, Object>> safeListNodePools(String clusterId) {
		try {
			return listNodePools(clusterId);
		} catch (RunaiApiException e) {
			classLogger.debug("Could not list node pools for capacity summary: {}", e.getMessage());
			return List.of();
		}
	}

	@SuppressWarnings("unchecked")
	private static Double sumNodePoolDevices(List<Map<String, Object>> nodePools, String filterName) {
		double total = 0.0;
		boolean any = false;
		for (Map<String, Object> pool : nodePools) {
			if (filterName != null && !filterName.isBlank()
					&& !filterName.strip().equalsIgnoreCase(String.valueOf(pool.get("name")))) {
				continue;
			}
			Object gpuTypes = pool.get("gpuTypes");
			if (gpuTypes instanceof List<?> list) {
				for (Object item : list) {
					if (item instanceof Map<?, ?> gt && gt.get("totalDevices") instanceof Number n) {
						total += n.doubleValue();
						any = true;
					}
				}
			}
		}
		return any ? total : null;
	}

	private static Double sumProjectResourceDeservedGpu(JsonObject project) {
		double sum = 0.0;
		boolean any = false;
		for (JsonObject res : RunaiJson.objects(project, "resources")) {
			Double deserved = RunaiJson.doubleVal(res, "gpu", "deserved");
			if (deserved != null) {
				sum += deserved;
				any = true;
			}
		}
		return any ? sum : null;
	}

	private static Double sumQuotaStatusGpu(List<JsonObject> poolStatuses, String bucket) {
		double sum = 0.0;
		boolean any = false;
		for (JsonObject st : poolStatuses) {
			Double v = RunaiJson.doubleVal(st, bucket, "gpu");
			if (v != null) {
				sum += v;
				any = true;
			}
		}
		return any ? sum : null;
	}

	private List<Map<String, Object>> activeGpuHolders(String clusterId, String projectId, List<String> warnings) {
		try {
			RunaiClient.Request request = RunaiClient.path("api", "v1", "workloads").query("deleted", "false");
			if (clusterId != null && !clusterId.isBlank()) {
				request.query("filterBy", "clusterId==" + clusterId.strip());
			}
			if (projectId != null && !projectId.isBlank()) {
				request.query("filterBy", "projectId==" + projectId.strip());
			}
			List<JsonObject> workloads = this.client.getAllPages(request, "workloads");
			List<Map<String, Object>> holders = new ArrayList<>();
			for (JsonObject workload : workloads) {
				Double allocated = extractGpuCount(RunaiJson.obj(workload, "allocatedResources"));
				Double requested = extractGpuCount(RunaiJson.obj(workload, "workloadRequestedResources"));
				Integer runningPods = RunaiJson.integer(workload, "runningPods");
				String phase = RunaiJson.str(workload, "phase");
				boolean holdsOrRequests = (allocated != null && allocated > 0)
						|| (runningPods != null && runningPods > 0)
						|| ("Pending".equalsIgnoreCase(phase) && requested != null && requested > 0);
				if (!holdsOrRequests) {
					continue;
				}
				Map<String, Object> holder = new LinkedHashMap<>();
				holder.put("workloadId", RunaiJson.str(workload, "id"));
				holder.put("name", RunaiJson.str(workload, "name"));
				holder.put("type", RunaiJson.str(workload, "type"));
				holder.put("projectId", RunaiJson.str(workload, "projectId"));
				holder.put("projectName", RunaiJson.str(workload, "projectName"));
				holder.put("phase", phase);
				holder.put("runningPods", runningPods);
				holder.put("allocatedGpus", allocated);
				holder.put("requestedGpus", requested);
				holder.put("idleAllocatedGpus", RunaiJson.integer(workload, "idleAllocatedGpus"));
				holder.put("submittedBy", RunaiJson.str(workload, "submittedBy"));
				holders.add(holder);
			}
			return holders;
		} catch (RunaiApiException e) {
			addUniqueWarning(warnings, "Could not list active GPU holders: " + e.getMessage());
			return List.of();
		}
	}

	static Double extractGpuCount(JsonObject resources) {
		if (resources == null) {
			return null;
		}
		Double direct = RunaiJson.doubleVal(resources, "gpu", "value");
		if (direct != null) {
			return direct;
		}
		direct = RunaiJson.doubleVal(resources, "gpu");
		if (direct != null) {
			return direct;
		}
		return RunaiJson.doubleVal(resources, "gpuDevicesRequest");
	}

	private static boolean matchesProject(JsonObject entry, String projectId) {
		List<JsonObject> groups = RunaiJson.objects(entry, "groups");
		if (groups.isEmpty()) {
			return false;
		}
		for (JsonObject group : groups) {
			String key = RunaiJson.str(group, "key");
			if ("project".equalsIgnoreCase(key) || "projectId".equalsIgnoreCase(key)) {
				String value = RunaiJson.str(group, "value");
				String name = RunaiJson.str(group, "name");
				if (projectId.equals(value) || projectId.equalsIgnoreCase(name)) {
					return true;
				}
			}
		}
		return false;
	}

	private static Double sumTelemetryValues(JsonObject response) {
		List<JsonObject> values = RunaiJson.objects(response, "values");
		if (values.isEmpty()) {
			return null;
		}
		double sum = 0.0;
		boolean any = false;
		for (JsonObject entry : values) {
			Double v = RunaiJson.doubleVal(entry, "value");
			if (v != null) {
				sum += v;
				any = true;
			}
		}
		return any ? sum : null;
	}

	private static void addUniqueWarning(List<String> warnings, String warning) {
		if (!warnings.contains(warning)) {
			warnings.add(warning);
		}
	}

	private static String blankToNull(String value) {
		return value == null || value.isBlank() ? null : value.strip();
	}

	private static Double asDouble(Object value) {
		return value instanceof Number n ? n.doubleValue() : null;
	}

	private static String formatNum(double value) {
		return value == Math.rint(value) ? Long.toString((long) value) : String.format("%.2f", value);
	}
}
