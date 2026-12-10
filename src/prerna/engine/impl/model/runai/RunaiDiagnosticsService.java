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
 * Collects diagnostic details for an NVIDIA Run:ai inference workload:
 * Kubernetes/Run:ai events, phase history, pods, and inference rollout
 * revisions (plus per-revision events and pods). Run:ai's REST API does not
 * expose raw container stdout/stderr logs, so events, pods, and revisions are
 * surfaced as the primary troubleshooting signal.
 */
public final class RunaiDiagnosticsService {

	private static final Logger classLogger = LogManager.getLogger(RunaiDiagnosticsService.class);
	static final int DEFAULT_EVENT_LIMIT = 50;
	static final int MAX_REVISIONS_TO_EXPAND = 3;

	private final RunaiClient client;
	private final Clock clock;

	public RunaiDiagnosticsService(RunaiClient client, Clock clock) {
		this.client = client;
		this.clock = clock == null ? Clock.systemUTC() : clock;
	}

	/**
	 * Gather full diagnostics for a workload: events, phase history, pods, and
	 * optionally expanded inference revisions.
	 */
	public Map<String, Object> getDiagnostics(String workloadId, boolean includeRevisions, int eventLimit) {
		int limit = eventLimit <= 0 ? DEFAULT_EVENT_LIMIT : Math.min(eventLimit, 500);
		List<String> warnings = new ArrayList<>();

		List<Map<String, Object>> events = fetchEvents(workloadId, limit, warnings);
		List<Map<String, Object>> history = fetchHistory(workloadId, limit, warnings);
		List<Map<String, Object>> pods = fetchPods(workloadId, warnings);
		List<Map<String, Object>> revisions = includeRevisions ? fetchRevisions(workloadId, limit, warnings)
				: List.of();

		List<Map<String, Object>> warningEvents = extractWarningEvents(events, revisions);
		String likelyCause = summarizeLikelyCause(warningEvents, pods);

		Map<String, Object> report = new LinkedHashMap<>();
		report.put("workloadId", workloadId);
		report.put("likelyCause", likelyCause);
		report.put("warningEvents", warningEvents);
		report.put("events", events);
		report.put("history", history);
		report.put("pods", pods);
		report.put("revisions", revisions);
		report.put("warnings", warnings);
		report.put("observedAt", this.clock.instant().toString());
		return report;
	}

	/** Fetch recent events for a workload (used by status and guard views). */
	public List<Map<String, Object>> fetchEvents(String workloadId, int limit, List<String> warnings) {
		try {
			JsonObject response = this.client
					.get(RunaiClient.path("api", "v1", "workloads", workloadId, "events").query("limit", limit)
							.query("sortOrder", "desc"));
			return mapEvents(RunaiJson.objects(response, "events"));
		} catch (RunaiApiException e) {
			classLogger.debug("Could not read events for workload {}: {}", workloadId, e.getMessage());
			warnings.add("Could not read workload events: " + e.getMessage());
			return List.of();
		}
	}

	public List<Map<String, Object>> fetchHistory(String workloadId, int limit, List<String> warnings) {
		try {
			JsonObject response = this.client
					.get(RunaiClient.path("api", "v1", "workloads", workloadId, "history").query("limit", limit));
			List<Map<String, Object>> result = new ArrayList<>();
			for (JsonObject record : RunaiJson.objects(response, "records")) {
				Map<String, Object> map = RunaiJson.toMap(record);
				if (map != null) {
					result.add(map);
				}
			}
			return result;
		} catch (RunaiApiException e) {
			classLogger.debug("Could not read history for workload {}: {}", workloadId, e.getMessage());
			warnings.add("Could not read workload history: " + e.getMessage());
			return List.of();
		}
	}

	public List<Map<String, Object>> fetchPods(String workloadId, List<String> warnings) {
		try {
			List<JsonObject> pods = this.client
					.getAllPages(RunaiClient.path("api", "v1", "workloads", workloadId, "pods"), "pods");
			return mapPods(pods);
		} catch (RunaiApiException e) {
			classLogger.debug("Could not read pods for workload {}: {}", workloadId, e.getMessage());
			warnings.add("Could not read workload pods: " + e.getMessage());
			return List.of();
		}
	}

	public List<Map<String, Object>> fetchRevisions(String workloadId, int eventLimit, List<String> warnings) {
		try {
			JsonObject response = this.client
					.get(RunaiClient.path("api", "v1", "workloads", "inferences", workloadId, "revisions"));
			List<JsonObject> rawRevisions = RunaiJson.objects(response, "revisions");
			List<Map<String, Object>> result = new ArrayList<>();
			int expanded = 0;
			for (JsonObject revision : rawRevisions) {
				String revisionId = RunaiJson.str(revision, "id");
				Map<String, Object> entry = new LinkedHashMap<>();
				entry.put("revisionId", revisionId);
				entry.put("name", RunaiJson.str(revision, "name"));
				entry.put("phase", RunaiJson.str(revision, "phase"));
				entry.put("createdAt", RunaiJson.str(revision, "createdAt"));
				entry.put("deletedAt", RunaiJson.str(revision, "deletedAt"));
				entry.put("requestedResources",
						RunaiJson.toMap(RunaiJson.obj(revision, "revisionRequestedResources")));
				if (revisionId != null && expanded < MAX_REVISIONS_TO_EXPAND) {
					expanded++;
					entry.put("events", fetchRevisionEvents(revisionId, Math.min(eventLimit, 25), warnings));
					entry.put("pods", fetchRevisionPods(revisionId, warnings));
				}
				result.add(entry);
			}
			return result;
		} catch (RunaiApiException e) {
			classLogger.debug("Could not read revisions for inference {}: {}", workloadId, e.getMessage());
			warnings.add("Could not read inference revisions: " + e.getMessage());
			return List.of();
		}
	}

	private List<Map<String, Object>> fetchRevisionEvents(String revisionId, int limit, List<String> warnings) {
		try {
			JsonObject response = this.client.get(RunaiClient
					.path("api", "v1", "workloads", "inferences", "revisions", revisionId, "events")
					.query("limit", limit).query("sortOrder", "desc"));
			return mapEvents(RunaiJson.objects(response, "events"));
		} catch (RunaiApiException e) {
			warnings.add("Could not read events for revision " + revisionId + ": " + e.getMessage());
			return List.of();
		}
	}

	private List<Map<String, Object>> fetchRevisionPods(String revisionId, List<String> warnings) {
		try {
			JsonObject response = this.client
					.get(RunaiClient.path("api", "v1", "workloads", "inferences", "revisions", revisionId, "pods"));
			return mapPods(RunaiJson.objects(response, "pods"));
		} catch (RunaiApiException e) {
			warnings.add("Could not read pods for revision " + revisionId + ": " + e.getMessage());
			return List.of();
		}
	}

	private static List<Map<String, Object>> mapEvents(List<JsonObject> rawEvents) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject event : rawEvents) {
			Map<String, Object> map = new LinkedHashMap<>();
			map.put("id", RunaiJson.str(event, "id"));
			map.put("createdAt", RunaiJson.str(event, "createdAt"));
			map.put("type", RunaiJson.str(event, "type"));
			map.put("reason", RunaiJson.str(event, "reason"));
			map.put("message", RunaiJson.str(event, "message"));
			map.put("source", RunaiJson.str(event, "source"));
			map.put("involvedObject", RunaiJson.toMap(RunaiJson.obj(event, "involvedObject")));
			result.add(map);
		}
		return result;
	}

	private static List<Map<String, Object>> mapPods(List<JsonObject> rawPods) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (JsonObject pod : rawPods) {
			Map<String, Object> map = new LinkedHashMap<>();
			map.put("podId", RunaiJson.str(pod, "id"));
			map.put("name", RunaiJson.str(pod, "name"));
			map.put("revisionId", RunaiJson.str(pod, "revisionId"));
			map.put("nodeName", RunaiJson.str(pod, "nodeName"));
			map.put("k8sPhase", RunaiJson.str(pod, "k8sPhase"));
			map.put("priorityClassName", RunaiJson.str(pod, "priorityClassName"));
			map.put("createdAt", RunaiJson.str(pod, "createdAt"));
			map.put("completedAt", RunaiJson.str(pod, "completedAt"));
			map.put("containers", RunaiJson.toPlainObject(RunaiJson.element(pod, "containers")));
			result.add(map);
		}
		return result;
	}

	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> extractWarningEvents(List<Map<String, Object>> events,
			List<Map<String, Object>> revisions) {
		List<Map<String, Object>> warnings = new ArrayList<>();
		for (Map<String, Object> event : events) {
			if (isWarningEvent(event)) {
				warnings.add(event);
			}
		}
		for (Map<String, Object> revision : revisions) {
			Object revEvents = revision.get("events");
			if (revEvents instanceof List<?> list) {
				for (Object item : list) {
					if (item instanceof Map<?, ?> raw && isWarningEvent((Map<String, Object>) raw)) {
						warnings.add((Map<String, Object>) raw);
					}
				}
			}
		}
		return warnings;
	}

	private static boolean isWarningEvent(Map<String, Object> event) {
		Object type = event.get("type");
		if (type != null && "Warning".equalsIgnoreCase(type.toString())) {
			return true;
		}
		Object reason = event.get("reason");
		if (reason != null) {
			String r = reason.toString();
			return r.contains("Fail") || r.contains("Error") || r.contains("OOM") || r.contains("BackOff")
					|| r.contains("Unschedulable");
		}
		return false;
	}

	private static String summarizeLikelyCause(List<Map<String, Object>> warningEvents,
			List<Map<String, Object>> pods) {
		if (!warningEvents.isEmpty()) {
			Map<String, Object> latest = warningEvents.get(0);
			Object reason = latest.get("reason");
			Object message = latest.get("message");
			if (reason != null && message != null) {
				return reason + ": " + message;
			}
			if (message != null) {
				return message.toString();
			}
		}
		for (Map<String, Object> pod : pods) {
			Object phase = pod.get("k8sPhase");
			if (phase != null && ("Failed".equalsIgnoreCase(phase.toString())
					|| "Pending".equalsIgnoreCase(phase.toString()))) {
				return "Pod " + pod.get("name") + " is in Kubernetes phase " + phase;
			}
		}
		return null;
	}
}
