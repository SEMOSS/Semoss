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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import prerna.util.runai.RunaiApiException;
import prerna.util.runai.RunaiClient;
import prerna.util.runai.RunaiJson;
import prerna.util.runai.RunaiSettings;
import prerna.util.runai.RunaiSettings.StopMode;
import prerna.util.runai.RunaiTokenProvider;

/**
 * Main service facade for managing NVIDIA Run:ai inference models from SEMOSS:
 * listing active models, inspecting status and endpoints, spinning models up
 * (from inference templates, scaled-to-zero workloads, or raw specs), spinning
 * models down (delete, scale-to-zero, or suspend), live scaling/autoscaling,
 * template catalog CRUD, cluster/project/node-pool capacity checks,
 * diagnostics, and GPU/serving metrics.
 */
public final class RunaiModelService {

	private static final Logger classLogger = LogManager.getLogger(RunaiModelService.class);

	private static final Pattern UUID_PATTERN = Pattern
			.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
	private static final Set<String> SCALE_TO_ZERO_METRICS = Set.of("throughput", "concurrency");

	private static RunaiModelService instance;

	private final RunaiClient client;
	private final RunaiSettings.Config config;
	private final Clock clock;
	private final RunaiCapacityService capacityService;
	private final RunaiDiagnosticsService diagnosticsService;
	private final RunaiMetricsService metricsService;

	public RunaiModelService(RunaiClient client, RunaiSettings.Config config, Clock clock) {
		this.client = client;
		this.config = config;
		this.clock = clock == null ? Clock.systemUTC() : clock;
		this.capacityService = new RunaiCapacityService(client, this.clock);
		this.diagnosticsService = new RunaiDiagnosticsService(client, this.clock);
		this.metricsService = new RunaiMetricsService(client, this.clock);
	}

	/**
	 * @return the configured Run:ai service singleton, initialized on first use
	 * @throws IllegalStateException when Run:ai integration is disabled or misconfigured
	 */
	public static synchronized RunaiModelService getInstance() {
		if (instance == null) {
			RunaiSettings.Config cfg = RunaiSettings.load();
			RunaiClient client = new RunaiClient(cfg);
			classLogger.info("Initialized NVIDIA Run:ai service against {}", cfg.baseUrl());
			instance = new RunaiModelService(client, cfg, Clock.systemUTC());
		}
		return instance;
	}

	public static synchronized void setInstance(RunaiModelService service) {
		instance = service;
	}

	public RunaiSettings.Config getConfig() {
		return this.config;
	}

	public RunaiTokenProvider getTokenProvider() {
		return this.client.getTokenProvider();
	}

	public RunaiCapacityService capacity() {
		return this.capacityService;
	}

	public RunaiDiagnosticsService diagnostics() {
		return this.diagnosticsService;
	}

	public RunaiMetricsService metrics() {
		return this.metricsService;
	}

	// -------------------------------------------------------------------------
	// Core: List & Inspect Inference Models
	// -------------------------------------------------------------------------

	/**
	 * List Run:ai inference workloads with optional state, project, cluster, and
	 * search filters.
	 *
	 * @param stateFilter {@code all} (default), {@code active}, {@code ready}, or
	 *                    {@code scaled_to_zero}
	 */
	public List<RunaiModelStatus> listModels(String stateFilter, String projectId, String clusterId, String search) {
		String normalizedFilter = stateFilter == null || stateFilter.isBlank() ? "all"
				: stateFilter.strip().toLowerCase(Locale.ROOT);
		if (!List.of("all", "active", "ready", "scaled_to_zero").contains(normalizedFilter)) {
			throw new IllegalArgumentException(
					"state must be all, active, ready or scaled_to_zero; got " + stateFilter);
		}
		String resolvedCluster = blankToNull(clusterId);
		String resolvedProject = resolveOptionalProjectId(projectId, resolvedCluster);

		RunaiClient.Request request = RunaiClient.path("api", "v1", "workloads").query("deleted", "false")
				.query("filterBy", "type=@Inference");
		if (resolvedCluster != null) {
			request.query("filterBy", "clusterId==" + resolvedCluster);
		}
		if (resolvedProject != null) {
			request.query("filterBy", "projectId==" + resolvedProject);
		}
		if (search != null && !search.isBlank()) {
			request.query("search", search.strip());
		}

		List<JsonObject> workloads = this.client.getAllPages(request, "workloads");
		List<RunaiModelStatus> result = new ArrayList<>();
		for (JsonObject workload : workloads) {
			RunaiModelStatus status = mapWorkloadSummary(workload);
			boolean keep = switch (normalizedFilter) {
			case "active" -> status.getState() != null && status.getState().isActive();
			case "ready" -> status.getState() == RunaiModelState.READY;
			case "scaled_to_zero" -> status.getState() == RunaiModelState.SCALED_TO_ZERO;
			default -> true;
			};
			if (keep) {
				result.add(status);
			}
		}
		result.sort(Comparator.comparing(s -> s.getName() == null ? "" : s.getName(), String.CASE_INSENSITIVE_ORDER));
		return result;
	}

	/**
	 * Fetch rich status for a single inference workload (identified by UUID or
	 * workload name), combining inference spec, workload summary, endpoints, pods,
	 * revisions, and recent events.
	 */
	public RunaiModelStatus getModelStatus(String workloadIdOrName, String projectId, String clusterId) {
		String workloadId = resolveWorkloadId(workloadIdOrName, projectId, clusterId);
		JsonObject workload = null;
		try {
			workload = this.client.get(RunaiClient.path("api", "v1", "workloads", workloadId));
		} catch (RunaiApiException e) {
			if (!e.isNotFound()) {
				throw e;
			}
		}
		JsonObject inference = null;
		try {
			inference = this.client.get(RunaiClient.path("api", "v1", "workloads", "inferences", workloadId));
		} catch (RunaiApiException e) {
			if (workload == null) {
				throw e;
			}
			classLogger.debug("Could not fetch inference detail for {}: {}", workloadId, e.getMessage());
		}
		if (workload == null && inference == null) {
			throw new IllegalArgumentException("No Run:ai inference workload found for " + workloadIdOrName);
		}

		RunaiModelStatus status = workload != null ? mapWorkloadSummary(workload) : new RunaiModelStatus();
		if (inference != null) {
			applyInferenceDetails(status, inference);
		}
		if (status.workloadId == null) {
			status.workloadId = workloadId;
		}
		fetchEndpointsInto(status);
		status.pods = this.diagnosticsService.fetchPods(workloadId, status.warnings);
		status.revisions = this.diagnosticsService.fetchRevisions(workloadId, 10, status.warnings);
		status.recentEvents = this.diagnosticsService.fetchEvents(workloadId, 15, status.warnings);
		status.observedAt = this.clock.instant();
		return status;
	}

	/**
	 * Find an inference workload by name (used by {@code ServedModelGuard} and
	 * linked engines whose workload ID may change across delete/recreate).
	 *
	 * @return matching status, or {@code null} when no active workload has that name
	 */
	public RunaiModelStatus findModelByName(String name, String projectId, String clusterId) {
		if (name == null || name.isBlank()) {
			return null;
		}
		String trimmed = name.strip();
		RunaiClient.Request request = RunaiClient.path("api", "v1", "workloads").query("deleted", "false")
				.query("filterBy", "type=@Inference").query("filterBy", "name==" + trimmed);
		if (clusterId != null && !clusterId.isBlank()) {
			request.query("filterBy", "clusterId==" + clusterId.strip());
		}
		if (projectId != null && !projectId.isBlank()) {
			request.query("filterBy", "projectId==" + projectId.strip());
		}
		List<JsonObject> matches = this.client.getAllPages(request, "workloads");
		for (JsonObject match : matches) {
			if (trimmed.equals(RunaiJson.str(match, "name"))) {
				String id = RunaiJson.str(match, "id");
				return id != null ? getModelStatus(id, projectId, clusterId) : mapWorkloadSummary(match);
			}
		}
		return null;
	}

	// -------------------------------------------------------------------------
	// Core: Spin Up, Spin Down & Live Scaling (Items 2 & 5)
	// -------------------------------------------------------------------------

	/** Request parameters for spinning up or waking a Run:ai inference model. */
	public record StartRequest(String workloadId, String name, String templateId, String projectId, String clusterId,
			String nodePool, Map<String, Object> specOverrides, boolean force, boolean useGivenNameAsPrefix) {
	}

	/**
	 * Spin up a Run:ai inference model:
	 * <ol>
	 * <li>If {@code workloadId} is provided, wakes an existing scaled-to-zero
	 * workload via {@code PATCH} ({@code minReplicas >= 1}).</li>
	 * <li>Otherwise creates a new inference via {@code POST /api/v1/workloads/inferences}
	 * from {@code templateId} (with optional overrides) or a raw {@code specOverrides} map.</li>
	 * </ol>
	 */
	public Map<String, Object> startModel(StartRequest request) {
		if (request == null) {
			throw new IllegalArgumentException("Start request cannot be null");
		}

		// Path A: Wake existing scaled-to-zero workload
		if (request.workloadId() != null && !request.workloadId().isBlank() && isBlank(request.templateId())
				&& isBlank(request.name())) {
			RunaiModelStatus current = getModelStatus(request.workloadId(), request.projectId(), request.clusterId());
			int targetMin = extractMinReplicas(request.specOverrides(), 1);
			int targetMax = Math.max(targetMin,
					extractMaxReplicas(request.specOverrides(), current.getMaxReplicas() != null
							? Math.max(targetMin, current.getMaxReplicas())
							: targetMin));
			if (!request.force()) {
				Double requestedGpus = current.requestedGpus != null ? current.requestedGpus * targetMin : null;
				RunaiCapacityService.CapacityDecision decision = this.capacityService.checkCanStart(
						current.getClusterId(), current.getProjectId(),
						current.nodePools.isEmpty() ? null : current.nodePools.get(0), requestedGpus);
				if (!decision.allowed()) {
					throw new RunaiCapacityException(decision.reason(), decision);
				}
			}
			Map<String, Object> scaleSpec = new LinkedHashMap<>();
			if (request.specOverrides() != null) {
				scaleSpec.putAll(request.specOverrides());
			}
			Map<String, Object> autoscaling = mutableSubMap(scaleSpec, "autoscaling");
			autoscaling.put("minReplicas", targetMin);
			autoscaling.put("maxReplicas", targetMax);
			autoscaling.putIfAbsent("initialReplicas", targetMin);
			if (targetMin < targetMax && !autoscaling.containsKey("metric")) {
				if (current.autoscalingMetric != null && !current.autoscalingMetric.isBlank()) {
					autoscaling.put("metric", current.autoscalingMetric);
				} else {
					autoscaling.put("metric", "concurrency");
				}
			}
			if (current.autoscalingThreshold != null && !autoscaling.containsKey("metricThreshold")
					&& targetMin < targetMax) {
				autoscaling.put("metricThreshold", current.autoscalingThreshold);
			}
			RunaiModelStatus updated = scaleModel(current.getWorkloadId(), current.getProjectId(),
					current.getClusterId(), scaleSpec);
			Map<String, Object> result = updated.toDetailMap();
			result.put("action", "woke");
			return result;
		}

		// Path B: Create new inference workload (from templateId or raw spec)
		String name = requireNonBlank(request.name(), "name");
		String clusterId = resolveClusterId(request.clusterId());
		String projectId = resolveRequiredProjectId(request.projectId(), clusterId);

		JsonObject spec = buildSpecObject(request.specOverrides(), request.nodePool());
		Double requestedGpus = extractRequestedGpus(spec);
		if (requestedGpus == null && !isBlank(request.templateId())) {
			requestedGpus = templateRequestedGpus(request.templateId().strip());
		}
		if (!request.force() && requestedGpus != null && requestedGpus > 0) {
			String nodePool = firstNodePool(spec, request.nodePool());
			RunaiCapacityService.CapacityDecision decision = this.capacityService.checkCanStart(clusterId, projectId,
					nodePool, requestedGpus);
			if (!decision.allowed()) {
				throw new RunaiCapacityException(decision.reason(), decision);
			}
		}

		JsonObject body = new JsonObject();
		body.addProperty("name", name);
		body.addProperty("projectId", projectId);
		body.addProperty("clusterId", clusterId);
		if (request.useGivenNameAsPrefix()) {
			body.addProperty("useGivenNameAsPrefix", true);
		}
		if (!isBlank(request.templateId())) {
			body.addProperty("templateId", request.templateId().strip());
		} else if (spec.isEmpty()) {
			throw new IllegalArgumentException(
					"Must supply either templateId or a spec (at minimum image and servingPort) to start a Run:ai model");
		}
		if (!spec.isEmpty()) {
			validateAutoscalingSpec(RunaiJson.obj(spec, "autoscaling"));
			body.add("spec", spec);
		}

		JsonObject created = this.client.post(RunaiClient.path("api", "v1", "workloads", "inferences"), body);
		RunaiModelStatus status = new RunaiModelStatus();
		applyInferenceDetails(status, created);
		if (status.templateId == null && !isBlank(request.templateId())) {
			status.templateId = request.templateId().strip();
		}
		if (status.workloadId != null) {
			fetchEndpointsInto(status);
		}
		status.observedAt = this.clock.instant();

		Map<String, Object> result = status.toDetailMap();
		result.put("action", "created");
		return result;
	}

	/**
	 * Spin down a Run:ai inference model using the chosen mode:
	 * <ul>
	 * <li>{@code delete}: removes the inference workload immediately via
	 * {@code DELETE /api/v1/workloads/inferences/{workloadId}}.</li>
	 * <li>{@code scale_to_zero}: patches {@code autoscaling.minReplicas = 0} and
	 * {@code scaleToZeroRetentionSeconds = 0} to release GPUs while keeping the
	 * workload and endpoint URL intact.</li>
	 * <li>{@code suspend}: submits {@code POST /api/v1/workloads/batch} with
	 * {@code action="suspend"}.</li>
	 * </ul>
	 */
	public Map<String, Object> stopModel(String workloadIdOrName, String projectId, String clusterId,
			StopMode stopMode) {
		StopMode mode = stopMode == null ? this.config.defaultStopMode() : stopMode;
		RunaiModelStatus before = getModelStatus(workloadIdOrName, projectId, clusterId);
		String workloadId = before.getWorkloadId();

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("workloadId", workloadId);
		result.put("name", before.getName());
		result.put("clusterId", before.getClusterId());
		result.put("projectId", before.getProjectId());
		result.put("mode", mode.label());

		switch (mode) {
		case DELETE -> {
			this.client.delete(RunaiClient.path("api", "v1", "workloads", "inferences", workloadId));
			result.put("stopped", true);
			result.put("state", RunaiModelState.STOPPING.name());
			result.put("message", "Deleted Run:ai inference workload " + before.getName() + " (" + workloadId + ").");
		}
		case SCALE_TO_ZERO -> {
			JsonObject autoscaling = new JsonObject();
			autoscaling.addProperty("minReplicas", 0);
			autoscaling.addProperty("initialReplicas", 0);
			int currentMax = before.getMaxReplicas() != null && before.getMaxReplicas() >= 1 ? before.getMaxReplicas()
					: 1;
			autoscaling.addProperty("maxReplicas", currentMax);
			autoscaling.addProperty("scaleToZeroRetentionSeconds", 0);
			if (currentMax > 1) {
				String metric = before.autoscalingMetric;
				if (metric == null || !SCALE_TO_ZERO_METRICS.contains(metric.toLowerCase(Locale.ROOT))) {
					autoscaling.addProperty("metric", "concurrency");
				}
			}
			JsonObject spec = new JsonObject();
			spec.add("autoscaling", autoscaling);
			JsonObject patch = new JsonObject();
			patch.add("spec", spec);
			JsonObject updated = this.client
					.patch(RunaiClient.path("api", "v1", "workloads", "inferences", workloadId), patch);
			RunaiModelStatus after = new RunaiModelStatus();
			applyInferenceDetails(after, updated);
			after.endpoints = before.endpoints;
			after.endpoint = before.endpoint;
			after.observedAt = this.clock.instant();
			result.put("stopped", true);
			result.put("status", after.toDetailMap());
			result.put("message",
					"Scaled Run:ai inference " + before.getName() + " to minReplicas=0 (scale-to-zero).");
		}
		case SUSPEND -> {
			JsonObject batch = new JsonObject();
			JsonArray ids = new JsonArray();
			ids.add(workloadId);
			batch.add("ids", ids);
			batch.addProperty("action", "suspend");
			JsonObject response = this.client.post(RunaiClient.path("api", "v1", "workloads", "batch"), batch);
			List<JsonObject> failed = RunaiJson.objects(response, "failed");
			if (!failed.isEmpty()) {
				String reason = RunaiJson.str(failed.get(0), "reason");
				throw new IllegalArgumentException(
						"Run:ai could not suspend inference " + before.getName() + ": "
								+ (reason != null ? reason : "suspend may not be supported for inference workloads; "
										+ "use mode=[\"delete\"] or mode=[\"scale_to_zero\"]"));
			}
			result.put("stopped", true);
			result.put("batchResponse", RunaiJson.toMap(response));
			result.put("message", "Submitted suspend request for Run:ai inference " + before.getName() + ".");
		}
		}
		return result;
	}

	/**
	 * Live-update an inference workload's autoscaling, GPU/compute resources,
	 * node pools, priority class, or serving configuration via
	 * {@code PATCH /api/v1/workloads/inferences/{workloadId}}.
	 */
	public RunaiModelStatus scaleModel(String workloadIdOrName, String projectId, String clusterId,
			Map<String, Object> specUpdates) {
		if (specUpdates == null || specUpdates.isEmpty()) {
			throw new IllegalArgumentException("Must supply at least one scaling or spec field to update");
		}
		String workloadId = resolveWorkloadId(workloadIdOrName, projectId, clusterId);
		JsonObject spec = buildSpecObject(specUpdates, null);
		validateAutoscalingSpec(RunaiJson.obj(spec, "autoscaling"));

		JsonObject body = new JsonObject();
		body.add("spec", spec);
		JsonObject updated = this.client.patch(RunaiClient.path("api", "v1", "workloads", "inferences", workloadId),
				body);
		RunaiModelStatus status = new RunaiModelStatus();
		applyInferenceDetails(status, updated);
		if (status.workloadId == null) {
			status.workloadId = workloadId;
		}
		fetchEndpointsInto(status);
		status.observedAt = this.clock.instant();
		return status;
	}

	/**
	 * Validate Run:ai's OpenAPI autoscaling constraints before sending a request.
	 */
	static void validateAutoscalingSpec(JsonObject autoscaling) {
		if (autoscaling == null || autoscaling.isEmpty()) {
			return;
		}
		Integer min = RunaiJson.integer(autoscaling, "minReplicas");
		Integer max = RunaiJson.integer(autoscaling, "maxReplicas");
		Integer retention = RunaiJson.integer(autoscaling, "scaleToZeroRetentionSeconds");
		String metric = RunaiJson.str(autoscaling, "metric");

		if (min != null && min < 0) {
			throw new IllegalArgumentException("autoscaling.minReplicas must be >= 0");
		}
		if (max != null && max < 1) {
			throw new IllegalArgumentException("autoscaling.maxReplicas must be >= 1");
		}
		if (min != null && max != null && min > max) {
			throw new IllegalArgumentException(
					"autoscaling.minReplicas (" + min + ") cannot exceed maxReplicas (" + max + ")");
		}
		if (retention != null) {
			if (retention < 0 || retention > 3600) {
				throw new IllegalArgumentException("autoscaling.scaleToZeroRetentionSeconds must be between 0 and 3600");
			}
			if (min != null && min > 0) {
				throw new IllegalArgumentException(
						"autoscaling.scaleToZeroRetentionSeconds is only valid when minReplicas is 0");
			}
		}
		if (min != null && max != null && min < max) {
			boolean networkScaleToZero = (min == 0 && max == 1);
			if (!networkScaleToZero && (metric == null || metric.isBlank())) {
				throw new IllegalArgumentException(
						"autoscaling.metric (e.g. concurrency, throughput, latency) is required when minReplicas < maxReplicas "
								+ "(except minReplicas=0, maxReplicas=1)");
			}
			if (min == 0 && max > 1 && metric != null && !metric.isBlank()
					&& !SCALE_TO_ZERO_METRICS.contains(metric.strip().toLowerCase(Locale.ROOT))) {
				throw new IllegalArgumentException(
						"Scale-to-zero (minReplicas=0 with maxReplicas>1) only supports 'concurrency' or 'throughput' metrics; got "
								+ metric);
			}
		}
	}

	// -------------------------------------------------------------------------
	// Item 2: Inference Templates (Model Catalog)
	// -------------------------------------------------------------------------

	public List<Map<String, Object>> listTemplates(String projectId, String search, boolean complyToProject) {
		RunaiClient.Request request = RunaiClient.path("api", "v1", "workload-templates", "inferences");
		if (search != null && !search.isBlank()) {
			request.query("search", search.strip());
		}
		if (complyToProject && projectId != null && !projectId.isBlank()) {
			request.query("complyToProject", projectId.strip());
		}
		List<JsonObject> entries = this.client.getAllPages(request, "entries");
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject entry : entries) {
			result.add(mapTemplateSummary(entry));
		}
		return result;
	}

	public Map<String, Object> getTemplate(String templateId) {
		String id = requireNonBlank(templateId, "templateId");
		JsonObject response = this.client.get(RunaiClient.path("api", "v1", "workload-templates", "inferences", id));
		Map<String, Object> map = mapTemplateSummary(response);
		map.put("spec", RunaiJson.toMap(RunaiJson.obj(response, "spec")));
		map.put("combinedSpec", RunaiJson.toMap(RunaiJson.obj(response, "combinedSpec")));
		map.put("assets", RunaiJson.toMap(RunaiJson.obj(response, "assets")));
		return map;
	}

	public Map<String, Object> createTemplate(String name, String scope, String projectId, String departmentId,
			String clusterId, String description, Map<String, Object> specMap) {
		String trimmedName = requireNonBlank(name, "name");
		if (specMap == null || specMap.isEmpty()) {
			throw new IllegalArgumentException("spec is required to create a Run:ai inference template");
		}
		String effectiveScope = isBlank(scope) ? (isBlank(projectId) ? "tenant" : "project") : scope.strip();
		JsonObject meta = new JsonObject();
		meta.addProperty("name", trimmedName);
		meta.addProperty("scope", effectiveScope);
		if (!isBlank(description)) {
			meta.addProperty("description", description.strip());
		}
		if (!isBlank(clusterId)) {
			meta.addProperty("clusterId", clusterId.strip());
		}
		if (!isBlank(departmentId)) {
			meta.addProperty("departmentId", departmentId.strip());
		}
		if (!isBlank(projectId)) {
			meta.addProperty("projectId", projectId.strip());
		}
		JsonObject spec = buildSpecObject(specMap, null);
		validateAutoscalingSpec(RunaiJson.obj(spec, "autoscaling"));

		JsonObject body = new JsonObject();
		body.add("meta", meta);
		body.add("spec", spec);
		JsonObject created = this.client.post(RunaiClient.path("api", "v1", "workload-templates", "inferences"), body);
		Map<String, Object> result = mapTemplateSummary(created);
		result.put("spec", RunaiJson.toMap(RunaiJson.obj(created, "spec")));
		return result;
	}

	public Map<String, Object> deleteTemplate(String templateId) {
		String id = requireNonBlank(templateId, "templateId");
		this.client.delete(RunaiClient.path("api", "v1", "workload-templates", "inferences", id));
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("templateId", id);
		result.put("deleted", true);
		return result;
	}

	// -------------------------------------------------------------------------
	// Resolution & Mapping Helpers
	// -------------------------------------------------------------------------

	public String resolveClusterId(String clusterId) {
		if (!isBlank(clusterId)) {
			return clusterId.strip();
		}
		if (!isBlank(this.config.defaultClusterId())) {
			return this.config.defaultClusterId();
		}
		List<Map<String, Object>> clusters = this.capacityService.listClusters();
		if (clusters.size() == 1 && clusters.get(0).get("clusterId") != null) {
			return clusters.get(0).get("clusterId").toString();
		}
		throw new IllegalArgumentException(
				"Must specify clusterId (or configure " + RunaiSettings.RUNAI_DEFAULT_CLUSTER_ID + "); found "
						+ clusters.size() + " cluster(s)");
	}

	public String resolveRequiredProjectId(String projectId, String clusterId) {
		String resolved = resolveOptionalProjectId(projectId, clusterId);
		if (resolved == null) {
			throw new IllegalArgumentException(
					"Must specify projectId (or configure " + RunaiSettings.RUNAI_DEFAULT_PROJECT_ID + ")");
		}
		return resolved;
	}

	public String resolveOptionalProjectId(String projectId, String clusterId) {
		String candidate = !isBlank(projectId) ? projectId.strip() : blankToNull(this.config.defaultProjectId());
		if (candidate == null) {
			return null;
		}
		// Numeric IDs or UUIDs are passed straight through; project names are looked up
		if (candidate.chars().allMatch(Character::isDigit) || UUID_PATTERN.matcher(candidate).matches()) {
			return candidate;
		}
		List<Map<String, Object>> projects = this.capacityService.listProjects(clusterId, null);
		for (Map<String, Object> project : projects) {
			Object name = project.get("name");
			Object id = project.get("projectId");
			if (id != null && (candidate.equals(id.toString())
					|| (name != null && candidate.equalsIgnoreCase(name.toString())))) {
				return id.toString();
			}
		}
		throw new IllegalArgumentException("No Run:ai project found matching '" + candidate + "'");
	}

	public String resolveWorkloadId(String workloadIdOrName, String projectId, String clusterId) {
		String target = requireNonBlank(workloadIdOrName, "workloadId");
		if (UUID_PATTERN.matcher(target).matches()) {
			return target;
		}
		String resolvedCluster = blankToNull(clusterId);
		String resolvedProject = resolveOptionalProjectId(projectId, resolvedCluster);
		RunaiClient.Request request = RunaiClient.path("api", "v1", "workloads").query("deleted", "false")
				.query("filterBy", "type=@Inference").query("filterBy", "name==" + target);
		if (resolvedCluster != null) {
			request.query("filterBy", "clusterId==" + resolvedCluster);
		}
		if (resolvedProject != null) {
			request.query("filterBy", "projectId==" + resolvedProject);
		}
		List<JsonObject> matches = this.client.getAllPages(request, "workloads");
		List<JsonObject> exact = matches.stream().filter(w -> target.equals(RunaiJson.str(w, "name"))).toList();
		if (exact.isEmpty()) {
			throw new IllegalArgumentException("No Run:ai inference workload named '" + target + "' was found");
		}
		if (exact.size() > 1) {
			throw new IllegalArgumentException("Multiple Run:ai inference workloads match name '" + target
					+ "'; pass workloadId (UUID) or specify projectId/clusterId");
		}
		return RunaiJson.str(exact.get(0), "id");
	}

	private RunaiModelStatus mapWorkloadSummary(JsonObject workload) {
		RunaiModelStatus status = new RunaiModelStatus();
		status.workloadId = RunaiJson.str(workload, "id");
		status.name = RunaiJson.str(workload, "name");
		status.type = RunaiJson.str(workload, "type");
		status.clusterId = RunaiJson.str(workload, "clusterId");
		status.projectId = RunaiJson.str(workload, "projectId");
		status.projectName = RunaiJson.str(workload, "projectName");
		status.departmentId = RunaiJson.str(workload, "departmentId");
		status.departmentName = RunaiJson.str(workload, "departmentName");
		status.namespace = RunaiJson.str(workload, "namespace");
		status.submittedBy = RunaiJson.str(workload, "submittedBy");
		status.phase = RunaiJson.str(workload, "phase");
		status.k8sPhase = RunaiJson.str(workload, "k8sPhase");
		status.phaseReason = RunaiJson.str(workload, "phaseReason");
		status.phaseMessage = RunaiJson.str(workload, "phaseMessage");
		Integer running = RunaiJson.integer(workload, "runningPods");
		status.runningPods = running == null ? 0 : running;
		JsonObject reqPodsObj = RunaiJson.obj(workload, "requestedPods");
		if (reqPodsObj != null) {
			status.minReplicas = RunaiJson.integer(reqPodsObj, "min");
			status.maxReplicas = RunaiJson.integer(reqPodsObj, "max");
			status.requestedPods = status.minReplicas;
		} else {
			status.requestedPods = RunaiJson.integer(workload, "requestedPods");
		}
		JsonObject additionalFields = RunaiJson.obj(workload, "additionalFields");
		if (additionalFields != null) {
			String latestCreated = RunaiJson.str(additionalFields, "latestCreatedRevisionName");
			String latestReady = RunaiJson.str(additionalFields, "latestReadyRevisionName");
			if (latestCreated != null && latestReady != null && !latestCreated.equals(latestReady)) {
				status.updateInProgress = true;
			}
		}
		status.requestedGpus = RunaiCapacityService.extractGpuCount(RunaiJson.obj(workload, "workloadRequestedResources"));
		status.allocatedGpus = RunaiCapacityService.extractGpuCount(RunaiJson.obj(workload, "allocatedResources"));
		status.idleAllocatedGpus = RunaiJson.integer(workload, "idleAllocatedGpus");
		List<String> pools = RunaiJson.strings(workload, "currentNodePools");
		if (pools.isEmpty()) {
			pools = RunaiJson.strings(workload, "requestedNodePools");
		}
		status.nodePools = pools;
		List<String> images = RunaiJson.strings(workload, "images");
		if (!images.isEmpty()) {
			status.image = images.get(0);
		}
		status.createdAt = RunaiJson.time(workload, "createdAt");
		status.phaseUpdatedAt = RunaiJson.time(workload, "phaseUpdatedAt");
		status.updatedAt = RunaiJson.time(workload, "updatedAt");
		status.observedAt = this.clock.instant();

		// Extract inline endpoints or URLs if present on workload summary
		List<RunaiModelStatus.EndpointInfo> endpoints = parseEndpoints(RunaiJson.objects(workload, "endpoints"));
		if (endpoints.isEmpty()) {
			for (String url : RunaiJson.strings(workload, "urls")) {
				endpoints.add(new RunaiModelStatus.EndpointInfo(url, null, null, null, null, null));
			}
		}
		if (!endpoints.isEmpty()) {
			status.endpoints = endpoints;
			status.endpoint = endpoints.get(0).url();
		}

		List<Map<String, Object>> conditions = new ArrayList<>();
		for (JsonObject cond : RunaiJson.objects(workload, "conditions")) {
			Map<String, Object> mapped = RunaiJson.toMap(cond);
			if (mapped != null) {
				conditions.add(mapped);
			}
		}
		status.conditions = conditions;
		status.state = RunaiModelState.fromRunai(status.phase, status.runningPods, status.minReplicas, status.k8sPhase,
				status.phaseMessage, status.updateInProgress);
		return status;
	}

	private void applyInferenceDetails(RunaiModelStatus status, JsonObject inference) {
		String id = RunaiJson.str(inference, "workloadId");
		if (id != null) {
			status.workloadId = id;
		}
		String name = RunaiJson.str(inference, "name");
		if (name != null) {
			status.name = name;
		}
		if (status.type == null) {
			status.type = "Inference";
		}
		String cluster = RunaiJson.str(inference, "clusterId");
		if (cluster != null) {
			status.clusterId = cluster;
		}
		String project = RunaiJson.str(inference, "projectId");
		if (project != null) {
			status.projectId = project;
		}
		String dept = RunaiJson.str(inference, "departmentId");
		if (dept != null) {
			status.departmentId = dept;
		}
		String createdBy = RunaiJson.str(inference, "createdBy");
		if (status.submittedBy == null && createdBy != null) {
			status.submittedBy = createdBy;
		}
		status.desiredPhase = RunaiJson.str(inference, "desiredPhase");
		String actualPhase = RunaiJson.str(inference, "actualPhase");
		if (status.phase == null && actualPhase != null) {
			status.phase = actualPhase;
		}
		if (status.createdAt == null) {
			status.createdAt = RunaiJson.time(inference, "createdAt");
		}

		JsonObject spec = RunaiJson.obj(inference, "spec");
		if (spec != null) {
			status.spec = RunaiJson.toMap(spec);
			String image = RunaiJson.str(spec, "image");
			if (image != null) {
				status.image = image;
			}
			List<String> pools = RunaiJson.strings(spec, "nodePools");
			if (!pools.isEmpty()) {
				status.nodePools = pools;
			}
			Double specGpus = extractRequestedGpus(spec);
			if (status.requestedGpus == null && specGpus != null) {
				status.requestedGpus = specGpus;
			}
			JsonObject servingPort = RunaiJson.obj(spec, "servingPort");
			if (servingPort != null) {
				status.servingContainerPort = RunaiJson.integer(servingPort, "container");
				status.clusterLocalAccessOnly = RunaiJson.bool(servingPort, "clusterLocalAccessOnly");
				String authType = RunaiJson.str(servingPort, "authorizationType");
				status.authorizationType = authType == null ? "public" : authType;
				status.authRequired = !"public".equalsIgnoreCase(status.authorizationType);
			}
			JsonObject autoscaling = RunaiJson.obj(spec, "autoscaling");
			if (autoscaling != null) {
				status.minReplicas = RunaiJson.integer(autoscaling, "minReplicas");
				status.maxReplicas = RunaiJson.integer(autoscaling, "maxReplicas");
				status.scaleToZeroRetentionSeconds = RunaiJson.integer(autoscaling, "scaleToZeroRetentionSeconds");
				status.scaleDownDelaySeconds = RunaiJson.integer(autoscaling, "scaleDownDelaySeconds");
				status.autoscalingMetric = RunaiJson.str(autoscaling, "metric");
				status.autoscalingThreshold = RunaiJson.doubleVal(autoscaling, "metricThreshold");
			}
		}
		status.state = RunaiModelState.fromRunai(status.phase != null ? status.phase : status.desiredPhase,
				status.runningPods, status.minReplicas, status.k8sPhase, status.phaseMessage, status.updateInProgress);
	}

	private void fetchEndpointsInto(RunaiModelStatus status) {
		try {
			JsonObject response = this.client
					.get(RunaiClient.path("api", "v1", "workloads", status.workloadId, "endpoints"));
			List<RunaiModelStatus.EndpointInfo> endpoints = parseEndpoints(RunaiJson.objects(response, "endpoints"));
			if (!endpoints.isEmpty()) {
				status.endpoints = endpoints;
				status.endpoint = endpoints.get(0).url();
			}
		} catch (RunaiApiException e) {
			classLogger.debug("Could not fetch endpoints for workload {}: {}", status.workloadId, e.getMessage());
			if (!e.isNotFound()) {
				status.warnings.add("Could not read workload endpoints: " + e.getMessage());
			}
		}
	}

	private static List<RunaiModelStatus.EndpointInfo> parseEndpoints(List<JsonObject> rawEndpoints) {
		List<RunaiModelStatus.EndpointInfo> list = new ArrayList<>();
		for (JsonObject ep : rawEndpoints) {
			String url = RunaiJson.str(ep, "url");
			String host = RunaiJson.str(ep, "host");
			Integer port = RunaiJson.integer(ep, "port");
			String path = RunaiJson.str(ep, "path");
			String protocol = RunaiJson.str(ep, "protocol");
			Boolean tls = RunaiJson.bool(ep, "tlsEnabled");
			if (url == null && host != null && !host.isBlank()) {
				String scheme = Boolean.TRUE.equals(tls) || "https".equalsIgnoreCase(protocol) ? "https" : "http";
				StringBuilder sb = new StringBuilder(scheme).append("://").append(host);
				if (port != null && !((scheme.equals("http") && port == 80) || (scheme.equals("https") && port == 443))) {
					sb.append(':').append(port);
				}
				if (path != null && !path.isBlank()) {
					if (!path.startsWith("/")) {
						sb.append('/');
					}
					sb.append(path);
				}
				url = sb.toString();
			}
			if (url != null) {
				list.add(new RunaiModelStatus.EndpointInfo(url, host, port, path, protocol, tls));
			}
		}
		return list;
	}

	private static Map<String, Object> mapTemplateSummary(JsonObject entry) {
		JsonObject meta = RunaiJson.obj(entry, "meta");
		JsonObject spec = RunaiJson.obj(entry, "combinedSpec");
		if (spec == null) {
			spec = RunaiJson.obj(entry, "spec");
		}
		Map<String, Object> map = new LinkedHashMap<>();
		map.put("templateId", meta != null ? RunaiJson.str(meta, "id") : RunaiJson.str(entry, "id"));
		map.put("name", meta != null ? RunaiJson.str(meta, "name") : RunaiJson.str(entry, "name"));
		map.put("description",
				meta != null ? RunaiJson.str(meta, "description") : RunaiJson.str(entry, "description"));
		map.put("scope", meta != null ? RunaiJson.str(meta, "scope") : null);
		map.put("clusterId", meta != null ? RunaiJson.str(meta, "clusterId") : null);
		map.put("departmentId", meta != null ? RunaiJson.str(meta, "departmentId") : null);
		map.put("projectId", meta != null ? RunaiJson.str(meta, "projectId") : null);
		map.put("createdBy", meta != null ? RunaiJson.str(meta, "createdBy") : null);
		map.put("createdAt", meta != null ? RunaiJson.str(meta, "createdAt") : null);
		map.put("updatedAt", meta != null ? RunaiJson.str(meta, "updatedAt") : null);
		map.put("image", spec != null ? RunaiJson.str(spec, "image") : null);
		map.put("requestedGpus", extractRequestedGpus(spec));
		map.put("nodePools", spec != null ? RunaiJson.strings(spec, "nodePools") : List.of());
		map.put("runnable", RunaiJson.toMap(RunaiJson.obj(entry, "runnable")));
		map.put("compliance", RunaiJson.toMap(RunaiJson.obj(entry, "compliance")));
		return map;
	}

	private Double templateRequestedGpus(String templateId) {
		try {
			JsonObject template = this.client
					.get(RunaiClient.path("api", "v1", "workload-templates", "inferences", templateId));
			JsonObject spec = RunaiJson.obj(template, "combinedSpec");
			if (spec == null) {
				spec = RunaiJson.obj(template, "spec");
			}
			return extractRequestedGpus(spec);
		} catch (RunaiApiException e) {
			classLogger.debug("Could not inspect template {} for GPU pre-check: {}", templateId, e.getMessage());
			return null;
		}
	}

	static Double extractRequestedGpus(JsonObject spec) {
		if (spec == null) {
			return null;
		}
		JsonObject compute = RunaiJson.obj(spec, "compute");
		if (compute == null) {
			return null;
		}
		Double devices = RunaiJson.doubleVal(compute, "gpuDevicesRequest");
		Double portion = RunaiJson.doubleVal(compute, "gpuPortionRequest");
		double perReplica = 0.0;
		if (devices != null && devices > 0) {
			perReplica = portion != null && portion > 0 ? devices * portion : devices;
		} else if (portion != null && portion > 0) {
			perReplica = portion;
		} else {
			return null;
		}
		Integer minReplicas = RunaiJson.integer(spec, "autoscaling", "minReplicas");
		int replicas = minReplicas == null ? 1 : Math.max(0, minReplicas);
		return perReplica * replicas;
	}

	private JsonObject buildSpecObject(Map<String, Object> specMap, String defaultNodePool) {
		JsonObject spec = new JsonObject();
		if (specMap != null) {
			JsonElement converted = RunaiJson.fromPlainObject(specMap);
			if (converted.isJsonObject()) {
				spec = converted.getAsJsonObject();
			}
		}
		String effectiveNodePool = !isBlank(defaultNodePool) ? defaultNodePool.strip()
				: blankToNull(this.config.defaultNodePool());
		if (effectiveNodePool != null && !spec.has("nodePools")) {
			JsonArray pools = new JsonArray();
			pools.add(effectiveNodePool);
			spec.add("nodePools", pools);
		}
		return spec;
	}

	private static String firstNodePool(JsonObject spec, String explicit) {
		if (!isBlank(explicit)) {
			return explicit.strip();
		}
		List<String> pools = RunaiJson.strings(spec, "nodePools");
		return pools.isEmpty() ? null : pools.get(0);
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> mutableSubMap(Map<String, Object> parent, String key) {
		Object existing = parent.get(key);
		Map<String, Object> map = new LinkedHashMap<>();
		if (existing instanceof Map<?, ?> raw) {
			for (Map.Entry<?, ?> entry : raw.entrySet()) {
				if (entry.getKey() != null) {
					map.put(entry.getKey().toString(), entry.getValue());
				}
			}
		}
		parent.put(key, map);
		return map;
	}

	private static int extractMinReplicas(Map<String, Object> overrides, int fallback) {
		if (overrides == null) {
			return fallback;
		}
		Object autoscaling = overrides.get("autoscaling");
		if (autoscaling instanceof Map<?, ?> map && map.get("minReplicas") instanceof Number n) {
			return Math.max(1, n.intValue());
		}
		if (overrides.get("minReplicas") instanceof Number n) {
			return Math.max(1, n.intValue());
		}
		return fallback;
	}

	private static int extractMaxReplicas(Map<String, Object> overrides, int fallback) {
		if (overrides == null) {
			return fallback;
		}
		Object autoscaling = overrides.get("autoscaling");
		if (autoscaling instanceof Map<?, ?> map && map.get("maxReplicas") instanceof Number n) {
			return Math.max(1, n.intValue());
		}
		if (overrides.get("maxReplicas") instanceof Number n) {
			return Math.max(1, n.intValue());
		}
		return fallback;
	}

	private static String requireNonBlank(String value, String field) {
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException("Must specify " + field);
		}
		return value.strip();
	}

	private static boolean isBlank(String value) {
		return value == null || value.isBlank();
	}

	private static String blankToNull(String value) {
		return isBlank(value) ? null : value.strip();
	}
}
