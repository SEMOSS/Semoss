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

import java.util.Locale;

/**
 * Normalized lifecycle state for an NVIDIA Run:ai inference workload, derived
 * from Run:ai's {@code phase}, {@code runningPods}, and autoscaling
 * {@code minReplicas}.
 */
public enum RunaiModelState {

	/** Serving requests with at least one running pod. */
	READY,
	/** Deployed with scale-to-zero enabled and currently at zero running pods. */
	SCALED_TO_ZERO,
	/** Creating, initializing, resuming, or rolling out an update. */
	STARTING,
	/** Waiting for GPU/cluster resources or project quota to be scheduled. */
	WAITING_FOR_GPU,
	/** Stopping, deleting, or terminating pods. */
	STOPPING,
	/** Stopped or completed with no active pods. */
	STOPPED,
	/** Running in a degraded state. */
	DEGRADED,
	/** Workload failed to start or crashed. */
	FAILED,
	/** Phase reported by Run:ai could not be classified. */
	UNKNOWN;

	/** @return whether the workload is active (holding or requesting resources, or transitioning). */
	public boolean isActive() {
		return this == READY || this == STARTING || this == WAITING_FOR_GPU || this == DEGRADED || this == FAILED
				|| this == STOPPING;
	}

	/**
	 * Map Run:ai's {@code phase} string, {@code runningPods} count, and optional
	 * {@code minReplicas} setting into a normalized {@link RunaiModelState}.
	 */
	public static RunaiModelState fromRunai(String phase, Integer runningPods, Integer minReplicas) {
		return fromRunai(phase, runningPods, minReplicas, null, null, false);
	}

	/**
	 * Map Run:ai's workload phase, Kubernetes readiness, phase message, and
	 * revision rollout status into a normalized {@link RunaiModelState}.
	 */
	public static RunaiModelState fromRunai(String phase, Integer runningPods, Integer minReplicas, String k8sPhase,
			String phaseMessage, boolean updateInProgress) {
		int pods = runningPods == null ? 0 : runningPods;
		boolean scaleToZero = minReplicas != null && minReplicas == 0;
		if (phase == null || phase.isBlank()) {
			return UNKNOWN;
		}
		return switch (phase.strip().toLowerCase(Locale.ROOT)) {
		case "running" -> {
			if (pods > 0) {
				String lowerMsg = phaseMessage == null ? "" : phaseMessage.toLowerCase(Locale.ROOT);
				if (lowerMsg.contains("waiting for resources")) {
					yield WAITING_FOR_GPU;
				}
				boolean rolling = updateInProgress || lowerMsg.contains("update in progress")
						|| "notready".equalsIgnoreCase(k8sPhase == null ? "" : k8sPhase.strip());
				if (rolling) {
					yield scaleToZero ? STOPPING : STARTING;
				}
				yield READY;
			}
			yield scaleToZero ? SCALED_TO_ZERO : STARTING;
		}
		case "creating", "initializing", "resuming", "updating" -> STARTING;
		case "pending" -> WAITING_FOR_GPU;
		case "stopping", "deleting", "terminating" -> STOPPING;
		case "stopped" -> scaleToZero && pods == 0 ? SCALED_TO_ZERO : STOPPED;
		case "completed" -> STOPPED;
		case "degraded" -> DEGRADED;
		case "failed" -> FAILED;
		default -> UNKNOWN;
		};
	}
}
