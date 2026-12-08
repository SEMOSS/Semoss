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

import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.serving.ServedModelGuard;
import prerna.util.runai.RunaiApiException;
import prerna.util.runai.RunaiSettings;

/**
 * Explains a failed ask against a SEMOSS model engine linked to an NVIDIA
 * Run:ai inference workload (properties {@value #WORKLOAD_ID_PROPERTY} /
 * {@value #WORKLOAD_NAME_PROPERTY}), and supplies fresh OAuth2 Bearer tokens
 * for engines whose Run:ai serving port requires authentication
 * ({@value #AUTH_REQUIRED_PROPERTY}).
 */
public final class RunaiModelGuard {

	private static final Logger classLogger = LogManager.getLogger(RunaiModelGuard.class);

	public static final String WORKLOAD_ID_PROPERTY = "RUNAI_WORKLOAD_ID";
	public static final String WORKLOAD_NAME_PROPERTY = "RUNAI_WORKLOAD_NAME";
	public static final String PROJECT_ID_PROPERTY = "RUNAI_PROJECT_ID";
	public static final String CLUSTER_ID_PROPERTY = "RUNAI_CLUSTER_ID";
	public static final String TEMPLATE_ID_PROPERTY = "RUNAI_TEMPLATE_ID";
	public static final String AUTH_REQUIRED_PROPERTY = "RUNAI_AUTH_REQUIRED";

	static final String ERROR_TYPE = "ServedModelNotRunning";
	private static final String ENDPOINT_PROPERTY = "ENDPOINT";

	/** Resolves a Run:ai workload status; tests supply their own stub. */
	@FunctionalInterface
	interface Lookup {
		/**
		 * @return status, or {@code null} when Run:ai is disabled or unreachable
		 * @throws NotFoundException when the workload does not exist in Run:ai
		 */
		RunaiModelStatus status(String workloadId, String workloadName, String projectId, String clusterId)
				throws NotFoundException;
	}

	static final class NotFoundException extends Exception {
		private static final long serialVersionUID = 1L;

		NotFoundException(String message) {
			super(message);
		}
	}

	private RunaiModelGuard() {
	}

	public static boolean isLinked(Properties engine) {
		if (engine == null) {
			return false;
		}
		return !isBlank(engine.getProperty(WORKLOAD_ID_PROPERTY))
				|| !isBlank(engine.getProperty(WORKLOAD_NAME_PROPERTY));
	}

	public static boolean isRunaiAuthRequired(Properties engine) {
		return engine != null && Boolean.parseBoolean(engine.getProperty(AUTH_REQUIRED_PROPERTY));
	}

	/**
	 * Fetch the current cached Run:ai OAuth2 access token for calling a
	 * Run:ai-authenticated serving endpoint, or {@code null} when Run:ai is not
	 * configured.
	 */
	public static String currentAccessToken() {
		if (!RunaiSettings.isEnabled()) {
			return null;
		}
		return RunaiModelService.getInstance().getTokenProvider().getAccessToken();
	}

	/**
	 * @return the error explained with Run:ai workload status when the linked model
	 *         is not running or unreachable at the configured endpoint; otherwise
	 *         the original error unchanged.
	 */
	public static AskErrorModelEngineResponse explain(Properties engine, AskErrorModelEngineResponse error) {
		if (!isLinked(engine)) {
			return error;
		}
		return explain(engine, error, RunaiModelGuard::lookUp);
	}

	static AskErrorModelEngineResponse explain(Properties engine, AskErrorModelEngineResponse error, Lookup lookup) {
		if (!isLinked(engine) || (error.getReason() != null && !error.getReason().isBlank())) {
			return error;
		}
		String workloadId = blankToNull(engine.getProperty(WORKLOAD_ID_PROPERTY));
		String workloadName = blankToNull(engine.getProperty(WORKLOAD_NAME_PROPERTY));
		String projectId = blankToNull(engine.getProperty(PROJECT_ID_PROPERTY));
		String clusterId = blankToNull(engine.getProperty(CLUSTER_ID_PROPERTY));
		String templateId = blankToNull(engine.getProperty(TEMPLATE_ID_PROPERTY));
		String label = workloadName != null ? workloadName : workloadId;

		String why;
		String state;
		try {
			RunaiModelStatus status = lookup.status(workloadId, workloadName, projectId, clusterId);
			if (status == null) {
				return error;
			}
			why = whyNot(status, engine.getProperty(ENDPOINT_PROPERTY), templateId);
			state = status.getState() == null ? "UNKNOWN" : status.getState().name();
		} catch (NotFoundException e) {
			if (templateId != null) {
				why = label + " is currently spun down (deleted) in NVIDIA Run:ai. An admin can spin it back up with "
						+ "StartRunaiModel(templateId=[\"" + templateId + "\"], name=[\"" + label + "\"]).";
			} else {
				why = label + " is no longer running in NVIDIA Run:ai; an admin can start it again or update/delete "
						+ "this engine.";
			}
			state = "GONE";
		}

		if (why == null) {
			return error;
		}
		AskErrorModelEngineResponse explained = new AskErrorModelEngineResponse(
				why + " The client's error was: " + error.getStringResponse(), ERROR_TYPE, error.getCode(),
				error.getClient(), error.getModel(), error.getTraceback());
		explained.setReason(ServedModelGuard.NOT_RUNNING);
		explained.setReasonDetail(state);
		return explained;
	}

	static String whyNot(RunaiModelStatus status, String engineEndpoint, String templateId) {
		String name = status.getName() != null ? status.getName() : status.getWorkloadId();
		RunaiModelState state = status.getState() == null ? RunaiModelState.UNKNOWN : status.getState();
		return switch (state) {
		case READY -> {
			if (engineEndpoint != null && status.getEndpoint() != null
					&& !sameEndpoint(engineEndpoint, status.getEndpoint())) {
				yield name + " is running in Run:ai at " + status.getEndpoint() + ", but this engine calls "
						+ engineEndpoint + "; an admin can update the engine's ENDPOINT or re-link it.";
			}
			yield null;
		}
		case SCALED_TO_ZERO -> name + " is scaled to zero in NVIDIA Run:ai (0 running pods). "
				+ "An admin can wake it with StartRunaiModel(workloadId=[\"" + status.getWorkloadId() + "\"]).";
		case STOPPED -> {
			if (templateId != null) {
				yield name + " is stopped in NVIDIA Run:ai. An admin can start it with StartRunaiModel(templateId=[\""
						+ templateId + "\"], name=[\"" + name + "\"]).";
			}
			yield name + " is stopped in NVIDIA Run:ai. An admin can start it with StartRunaiModel(workloadId=[\""
					+ status.getWorkloadId() + "\"]).";
		}
		case STOPPING -> name + " is stopping in NVIDIA Run:ai.";
		case STARTING -> name + " is still starting in NVIDIA Run:ai"
				+ detailSuffix(status.getPhase(), status.getPhaseMessage(), null) + ".";
		case WAITING_FOR_GPU -> name + " is waiting for GPU capacity or project quota in NVIDIA Run:ai"
				+ detailSuffix(status.getPhaseReason(), status.getPhaseMessage(), latestWarning(status)) + ".";
		case DEGRADED -> name + " is degraded in NVIDIA Run:ai"
				+ detailSuffix(status.getPhaseReason(), status.getPhaseMessage(), latestWarning(status))
				+ ". Check GetRunaiModelDiagnostics for details.";
		case FAILED -> name + " has failed in NVIDIA Run:ai"
				+ detailSuffix(status.getPhaseReason(), status.getPhaseMessage(), latestWarning(status))
				+ ". Check GetRunaiModelDiagnostics for details.";
		case UNKNOWN -> name + " is not ready in NVIDIA Run:ai (phase: " + status.getPhase() + ").";
		};
	}

	private static String detailSuffix(String reason, String message, String warning) {
		if (!isBlank(message)) {
			return ": " + message.strip();
		}
		if (!isBlank(warning)) {
			return ": " + warning;
		}
		if (!isBlank(reason)) {
			return " (" + reason.strip() + ")";
		}
		return "";
	}

	private static String latestWarning(RunaiModelStatus status) {
		List<Map<String, Object>> events = status.getRecentEvents();
		if (events == null) {
			return null;
		}
		for (Map<String, Object> event : events) {
			Object type = event.get("type");
			if (type != null && "Warning".equalsIgnoreCase(type.toString())) {
				Object msg = event.get("message");
				if (msg != null && !msg.toString().isBlank()) {
					return msg.toString().strip();
				}
			}
		}
		return null;
	}

	private static boolean sameEndpoint(String engineEndpoint, String runaiEndpoint) {
		String a = normalizeEndpoint(engineEndpoint);
		String b = normalizeEndpoint(runaiEndpoint);
		if (a.equals(b)) {
			return true;
		}
		// SEMOSS OpenAI engines commonly append /v1 to the base serving URL
		return a.equals(b + "/v1") || b.equals(a + "/v1");
	}

	private static String normalizeEndpoint(String url) {
		String s = url.strip().toLowerCase(java.util.Locale.ROOT);
		while (s.endsWith("/")) {
			s = s.substring(0, s.length() - 1);
		}
		return s;
	}

	private static RunaiModelStatus lookUp(String workloadId, String workloadName, String projectId, String clusterId)
			throws NotFoundException {
		if (!RunaiSettings.isEnabled()) {
			return null;
		}
		try {
			RunaiModelService service = RunaiModelService.getInstance();
			if (workloadId != null) {
				try {
					return service.getModelStatus(workloadId, projectId, clusterId);
				} catch (RunaiApiException e) {
					if (!e.isNotFound()) {
						classLogger.warn("Cannot read Run:ai workload {} to explain failed ask: {}", workloadId,
								e.getMessage());
						return null;
					}
					// Workload may have been deleted and recreated with a new UUID under the same name
				} catch (IllegalArgumentException e) {
					// fall through to name lookup
				}
			}
			if (workloadName != null) {
				RunaiModelStatus byName = service.findModelByName(workloadName, projectId, clusterId);
				if (byName != null) {
					return byName;
				}
			}
			throw new NotFoundException("Run:ai workload not found");
		} catch (NotFoundException e) {
			throw e;
		} catch (RuntimeException e) {
			classLogger.warn("Cannot read Run:ai status to explain failed ask: {}", e.getMessage());
			return null;
		}
	}

	private static boolean isBlank(String value) {
		return value == null || value.isBlank();
	}

	private static String blankToNull(String value) {
		return isBlank(value) ? null : value.strip();
	}
}
