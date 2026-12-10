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
import java.time.Duration;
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
 * Queries NVIDIA Run:ai time-series metrics for inference workloads (throughput,
 * latency, GPU utilization, GPU memory, pod count, NIM queue/TTFT/KV-cache) as
 * well as cluster-wide and per-node GPU metrics.
 */
public final class RunaiMetricsService {

	private static final Logger classLogger = LogManager.getLogger(RunaiMetricsService.class);

	public static final int DEFAULT_SAMPLES = 60;
	public static final int MAX_SAMPLES = 500;

	public static final List<String> DEFAULT_INFERENCE_METRICS = List.of("THROUGHPUT", "LATENCY");

	public static final List<String> DEFAULT_WORKLOAD_GPU_METRICS = List.of("GPU_UTILIZATION",
			"GPU_MEMORY_USAGE_BYTES", "GPU_ALLOCATION", "RUNNING_POD_COUNT");

	public static final List<String> DEFAULT_NIM_METRICS = List.of("NIM_NUM_REQUESTS_RUNNING",
			"NIM_NUM_REQUESTS_WAITING", "NIM_GPU_CACHE_USAGE_PERC", "NIM_TIME_TO_FIRST_TOKEN_SECONDS",
			"NIM_E2E_REQUEST_LATENCY_SECONDS", "NIM_REQUEST_SUCCESS_TOTAL", "NIM_REQUEST_FAILURE_TOTAL");

	public static final List<String> DEFAULT_CLUSTER_GPU_METRICS = List.of("GPU_UTILIZATION",
			"GPU_MEMORY_UTILIZATION", "TOTAL_GPU", "ALLOCATED_GPU", "UNALLOCATED_GPU", "GPU_QUOTA",
			"WORKLOADS_COUNT", "AVG_WORKLOAD_WAIT_TIME");

	public static final List<String> DEFAULT_PROJECT_GPU_METRICS = List.of("GPU_QUOTA", "GPU_ALLOCATION",
			"GPU_UTILIZATION", "GPU_MEMORY_UTILIZATION", "CPU_UTILIZATION", "CPU_MEMORY_UTILIZATION",
			"WORKLOADS_COUNT");

	public static final List<String> DEFAULT_NODE_GPU_METRICS = List.of("GPU_UTILIZATION_PER_GPU",
			"GPU_MEMORY_USAGE_BYTES_PER_GPU", "GPU_IDLE_TIME_SECONDS_PER_GPU", "GPU_OOMKILL_BURST_COUNT_PER_GPU");

	/** Time-range presets matching {@code ServingGpuStatus.Window}. */
	public enum Window {
		MINUTES_15("15m", Duration.ofMinutes(15)),
		HOUR("1h", Duration.ofHours(1)),
		HOURS_6("6h", Duration.ofHours(6)),
		DAY("24h", Duration.ofHours(24));

		private final String label;
		private final Duration duration;

		Window(String label, Duration duration) {
			this.label = label;
			this.duration = duration;
		}

		public String label() {
			return this.label;
		}

		public Duration duration() {
			return this.duration;
		}

		public static Window parse(String raw) {
			if (raw == null || raw.isBlank()) {
				return HOUR;
			}
			for (Window w : values()) {
				if (w.label.equalsIgnoreCase(raw.strip())) {
					return w;
				}
			}
			throw new IllegalArgumentException("window must be 15m, 1h, 6h or 24h; got " + raw);
		}
	}

	public record TimeRange(Instant start, Instant end, String windowLabel, int samples) {
	}

	private final RunaiClient client;
	private final Clock clock;

	public RunaiMetricsService(RunaiClient client, Clock clock) {
		this.client = client;
		this.clock = clock == null ? Clock.systemUTC() : clock;
	}

	public TimeRange resolveRange(String windowStr, String startIso, String endIso, Integer numberOfSamples) {
		int samples = numberOfSamples == null ? DEFAULT_SAMPLES : Math.max(1, Math.min(numberOfSamples, MAX_SAMPLES));
		Instant now = this.clock.instant();
		if (startIso != null && !startIso.isBlank()) {
			Instant start = RunaiJson.parseTime(startIso);
			if (start == null) {
				throw new IllegalArgumentException("start must be an ISO-8601 timestamp; got " + startIso);
			}
			Instant end = endIso == null || endIso.isBlank() ? now : RunaiJson.parseTime(endIso);
			if (end == null) {
				throw new IllegalArgumentException("end must be an ISO-8601 timestamp; got " + endIso);
			}
			if (!end.isAfter(start)) {
				throw new IllegalArgumentException("end must be after start");
			}
			return new TimeRange(start, end, "custom", samples);
		}
		Window window = Window.parse(windowStr);
		Instant end = endIso == null || endIso.isBlank() ? now : RunaiJson.parseTime(endIso);
		if (end == null) {
			throw new IllegalArgumentException("end must be an ISO-8601 timestamp; got " + endIso);
		}
		return new TimeRange(end.minus(window.duration()), end, window.label(), samples);
	}

	/**
	 * Fetch inference throughput/latency plus workload (or pod) GPU and optional
	 * NIM metrics. Gracefully degrades with warnings if a specific metric endpoint
	 * is unsupported by the control plane or container runtime.
	 */
	public Map<String, Object> getModelMetrics(String workloadId, String podId, TimeRange range,
			List<String> customMetricTypes, boolean includeNimMetrics) {
		List<String> warnings = new ArrayList<>();

		// 1. Inference serving metrics (THROUGHPUT / LATENCY)
		List<Map<String, Object>> servingSeries = fetchSeries(
				podId != null && !podId.isBlank()
						? RunaiClient.path("api", "v1", "workloads", "inferences", workloadId, "pods", podId.strip(),
								"metrics")
						: RunaiClient.path("api", "v1", "workloads", "inferences", workloadId, "metrics"),
				DEFAULT_INFERENCE_METRICS, range, "Inference serving metrics", warnings);

		// 2. Workload or pod GPU/compute metrics
		List<String> gpuMetrics = customMetricTypes != null && !customMetricTypes.isEmpty() ? customMetricTypes
				: DEFAULT_WORKLOAD_GPU_METRICS;
		RunaiClient.Request workloadReq = podId != null && !podId.isBlank()
				? RunaiClient.path("api", "v1", "workloads", workloadId, "pods", podId.strip(), "metrics")
				: RunaiClient.path("api", "v1", "workloads", workloadId, "metrics");
		List<Map<String, Object>> gpuSeries = fetchSeries(workloadReq, gpuMetrics, range, "Workload GPU metrics",
				warnings);

		// 3. Optional NIM serving metrics (queue depth, TTFT, KV cache)
		List<Map<String, Object>> nimSeries = List.of();
		if (includeNimMetrics && (customMetricTypes == null || customMetricTypes.isEmpty())) {
			RunaiClient.Request nimReq = podId != null && !podId.isBlank()
					? RunaiClient.path("api", "v1", "workloads", workloadId, "pods", podId.strip(), "metrics")
					: RunaiClient.path("api", "v1", "workloads", workloadId, "metrics");
			nimSeries = fetchSeries(nimReq, DEFAULT_NIM_METRICS, range, "NIM serving metrics", warnings);
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("workloadId", workloadId);
		result.put("podId", podId);
		result.put("window", range.windowLabel());
		result.put("start", range.start().toString());
		result.put("end", range.end().toString());
		result.put("numberOfSamples", range.samples());
		result.put("serving", servingSeries);
		result.put("gpu", gpuSeries);
		result.put("nim", nimSeries);
		result.put("warnings", warnings);
		result.put("observedAt", this.clock.instant().toString());
		return result;
	}

	/**
	 * Fetch historical GPU metrics for a cluster, falling back to project-level GPU
	 * metrics when cluster-wide metrics are restricted for project-scoped
	 * credentials, and optionally per-node GPU metrics.
	 */
	public Map<String, Object> getGpuMetrics(String clusterId, String nodeId, String nodePoolName, String groupBy,
			TimeRange range, List<String> customMetricTypes) {
		return getGpuMetrics(clusterId, null, nodeId, nodePoolName, groupBy, range, customMetricTypes);
	}

	public Map<String, Object> getGpuMetrics(String clusterId, String projectId, String nodeId, String nodePoolName,
			String groupBy, TimeRange range, List<String> customMetricTypes) {
		List<String> warnings = new ArrayList<>();
		List<Map<String, Object>> clusterSeries = List.of();
		List<Map<String, Object>> projectSeries = List.of();
		List<Map<String, Object>> nodeSeries = List.of();
		String scope = "cluster";

		if (clusterId != null && !clusterId.isBlank()) {
			List<String> metrics = customMetricTypes != null && !customMetricTypes.isEmpty() ? customMetricTypes
					: DEFAULT_CLUSTER_GPU_METRICS;
			RunaiClient.Request req = RunaiClient.path("api", "v1", "clusters", clusterId.strip(), "metrics")
					.query("nodepoolName", blankToNull(nodePoolName)).query("groupBy", blankToNull(groupBy))
					.queryCsv("metricType", metrics).query("start", range.start().toString())
					.query("end", range.end().toString()).query("numberOfSamples", range.samples());
			try {
				clusterSeries = mapMeasurements(RunaiJson.objects(this.client.get(req), "measurements"));
			} catch (RunaiApiException e) {
				if (e.isUnauthorized() && projectId != null && !projectId.isBlank()) {
					classLogger.debug("Cluster GPU metrics unauthorized; falling back to project {} metrics",
							projectId);
					scope = "project";
				} else {
					classLogger.debug("Cluster GPU metrics unavailable: {}", e.getMessage());
					warnings.add("Cluster GPU metrics unavailable: " + e.getMessage());
				}
			}
		}

		if (projectId != null && !projectId.isBlank()
				&& (clusterSeries.isEmpty() || "project".equals(scope) || clusterId == null || clusterId.isBlank())) {
			List<String> metrics = customMetricTypes != null && !customMetricTypes.isEmpty() ? customMetricTypes
					: DEFAULT_PROJECT_GPU_METRICS;
			RunaiClient.Request req = RunaiClient.path("api", "v1", "org-unit", "projects", projectId.strip(),
					"metrics");
			projectSeries = fetchSeries(req, metrics, range, "Project GPU metrics", warnings);
			if (!projectSeries.isEmpty() && clusterSeries.isEmpty()) {
				scope = "project";
			}
		}

		if (nodeId != null && !nodeId.isBlank()) {
			List<String> metrics = customMetricTypes != null && !customMetricTypes.isEmpty() ? customMetricTypes
					: DEFAULT_NODE_GPU_METRICS;
			RunaiClient.Request req = RunaiClient.path("api", "v1", "nodes", nodeId.strip(), "metrics");
			nodeSeries = fetchSeries(req, metrics, range, "Node GPU metrics", warnings);
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("scope", scope);
		result.put("clusterId", clusterId);
		result.put("projectId", projectId);
		result.put("nodeId", nodeId);
		result.put("nodePool", nodePoolName);
		result.put("groupBy", groupBy);
		result.put("window", range.windowLabel());
		result.put("start", range.start().toString());
		result.put("end", range.end().toString());
		result.put("numberOfSamples", range.samples());
		result.put("clusterMetrics", clusterSeries);
		result.put("projectMetrics", projectSeries);
		result.put("nodeMetrics", nodeSeries);
		result.put("warnings", warnings);
		result.put("observedAt", this.clock.instant().toString());
		return result;
	}

	private List<Map<String, Object>> fetchSeries(RunaiClient.Request request, List<String> metricTypes,
			TimeRange range, String label, List<String> warnings) {
		request.queryCsv("metricType", metricTypes).query("start", range.start().toString())
				.query("end", range.end().toString()).query("numberOfSamples", range.samples());
		try {
			JsonObject response = this.client.get(request);
			return mapMeasurements(RunaiJson.objects(response, "measurements"));
		} catch (RunaiApiException e) {
			classLogger.debug("{} unavailable: {}", label, e.getMessage());
			warnings.add(label + " unavailable: " + e.getMessage());
			return List.of();
		}
	}

	private static List<Map<String, Object>> mapMeasurements(List<JsonObject> measurements) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject measurement : measurements) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("type", RunaiJson.str(measurement, "type"));
			Map<String, Object> labels = RunaiJson.toMap(RunaiJson.obj(measurement, "labels"));
			if (labels != null && !labels.isEmpty()) {
				entry.put("labels", labels);
			}
			Object groups = RunaiJson.toPlainObject(RunaiJson.element(measurement, "groups"));
			if (groups != null) {
				entry.put("groups", groups);
			}
			List<Map<String, Object>> points = new ArrayList<>();
			Double latest = null;
			for (JsonObject point : RunaiJson.objects(measurement, "values")) {
				Double val = RunaiJson.doubleVal(point, "value");
				String ts = RunaiJson.str(point, "timestamp");
				Map<String, Object> p = new LinkedHashMap<>();
				p.put("timestamp", ts);
				p.put("value", val != null ? val : RunaiJson.str(point, "value"));
				points.add(p);
				if (val != null) {
					latest = val;
				}
			}
			entry.put("latest", latest);
			entry.put("values", points);
			result.add(entry);
		}
		return result;
	}

	private static String blankToNull(String value) {
		return value == null || value.isBlank() ? null : value.strip();
	}
}
