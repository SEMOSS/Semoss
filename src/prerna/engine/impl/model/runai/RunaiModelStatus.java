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

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Snapshot of an NVIDIA Run:ai inference workload. {@link #toSummaryMap()}
 * provides the lightweight list representation, while {@link #toDetailMap()}
 * includes full inference spec, autoscaling, pods, revisions, and recent events.
 */
public final class RunaiModelStatus {

	public record EndpointInfo(String url, String host, Integer port, String path, String protocol, Boolean tlsEnabled) {
		public Map<String, Object> toMap() {
			Map<String, Object> map = new LinkedHashMap<>();
			map.put("url", this.url);
			map.put("host", this.host);
			map.put("port", this.port);
			map.put("path", this.path);
			map.put("protocol", this.protocol);
			map.put("tlsEnabled", this.tlsEnabled);
			return map;
		}
	}

	String workloadId;
	String name;
	String type;
	String clusterId;
	String projectId;
	String projectName;
	String departmentId;
	String departmentName;
	String namespace;
	String templateId;
	String submittedBy;
	String image;
	RunaiModelState state;
	String phase;
	String desiredPhase;
	String k8sPhase;
	String phaseReason;
	String phaseMessage;
	boolean updateInProgress;
	int runningPods;
	Integer requestedPods;
	Double requestedGpus;
	Double allocatedGpus;
	Integer idleAllocatedGpus;
	List<String> nodePools = List.of();
	String endpoint;
	List<EndpointInfo> endpoints = List.of();
	String authorizationType;
	boolean authRequired;
	Boolean clusterLocalAccessOnly;
	Integer servingContainerPort;
	Integer minReplicas;
	Integer maxReplicas;
	Integer scaleToZeroRetentionSeconds;
	Integer scaleDownDelaySeconds;
	String autoscalingMetric;
	Double autoscalingThreshold;
	Instant createdAt;
	Instant phaseUpdatedAt;
	Instant updatedAt;
	Instant observedAt;
	Map<String, Object> spec;
	List<Map<String, Object>> conditions = List.of();
	List<Map<String, Object>> pods = List.of();
	List<Map<String, Object>> revisions = List.of();
	List<Map<String, Object>> recentEvents = List.of();
	final List<String> warnings = new ArrayList<>();

	public RunaiModelStatus() {
	}

	public String getWorkloadId() {
		return this.workloadId;
	}

	public String getName() {
		return this.name;
	}

	public String getClusterId() {
		return this.clusterId;
	}

	public String getProjectId() {
		return this.projectId;
	}

	public String getProjectName() {
		return this.projectName;
	}

	public String getNamespace() {
		return this.namespace;
	}

	public String getTemplateId() {
		return this.templateId;
	}

	public RunaiModelState getState() {
		return this.state;
	}

	public String getPhase() {
		return this.phase;
	}

	public String getPhaseReason() {
		return this.phaseReason;
	}

	public String getPhaseMessage() {
		return this.phaseMessage;
	}

	public int getRunningPods() {
		return this.runningPods;
	}

	public String getEndpoint() {
		return this.endpoint;
	}

	public List<EndpointInfo> getEndpoints() {
		return this.endpoints;
	}

	public String getAuthorizationType() {
		return this.authorizationType;
	}

	public boolean isAuthRequired() {
		return this.authRequired;
	}

	public Integer getMinReplicas() {
		return this.minReplicas;
	}

	public Integer getMaxReplicas() {
		return this.maxReplicas;
	}

	public List<Map<String, Object>> getRecentEvents() {
		return this.recentEvents;
	}

	public List<String> getWarnings() {
		return this.warnings;
	}

	public Map<String, Object> toSummaryMap() {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put("workloadId", this.workloadId);
		map.put("name", this.name);
		map.put("type", this.type);
		map.put("clusterId", this.clusterId);
		map.put("projectId", this.projectId);
		map.put("projectName", this.projectName);
		map.put("departmentId", this.departmentId);
		map.put("departmentName", this.departmentName);
		map.put("namespace", this.namespace);
		map.put("templateId", this.templateId);
		map.put("submittedBy", this.submittedBy);
		map.put("image", this.image);
		map.put("state", this.state == null ? null : this.state.name());
		map.put("phase", this.phase);
		map.put("desiredPhase", this.desiredPhase);
		map.put("k8sPhase", this.k8sPhase);
		map.put("phaseReason", this.phaseReason);
		map.put("phaseMessage", this.phaseMessage);
		map.put("runningPods", this.runningPods);
		map.put("requestedPods", this.requestedPods);
		map.put("requestedGpus", this.requestedGpus);
		map.put("allocatedGpus", this.allocatedGpus);
		map.put("idleAllocatedGpus", this.idleAllocatedGpus);
		map.put("nodePools", List.copyOf(this.nodePools));
		map.put("endpoint", this.endpoint);
		map.put("endpoints", this.endpoints.stream().map(EndpointInfo::toMap).toList());
		map.put("authorizationType", this.authorizationType);
		map.put("authRequired", this.authRequired);
		map.put("clusterLocalAccessOnly", this.clusterLocalAccessOnly);
		map.put("servingContainerPort", this.servingContainerPort);
		map.put("autoscaling", autoscalingMap());
		map.put("createdAt", format(this.createdAt));
		map.put("phaseUpdatedAt", format(this.phaseUpdatedAt));
		map.put("updatedAt", format(this.updatedAt));
		map.put("observedAt", format(this.observedAt));
		map.put("warnings", List.copyOf(this.warnings));
		return map;
	}

	public Map<String, Object> toDetailMap() {
		Map<String, Object> map = toSummaryMap();
		map.put("spec", this.spec);
		map.put("conditions", this.conditions);
		map.put("pods", this.pods);
		map.put("revisions", this.revisions);
		map.put("recentEvents", this.recentEvents);
		return map;
	}

	private Map<String, Object> autoscalingMap() {
		Map<String, Object> map = new LinkedHashMap<>();
		map.put("minReplicas", this.minReplicas);
		map.put("maxReplicas", this.maxReplicas);
		map.put("scaleToZeroRetentionSeconds", this.scaleToZeroRetentionSeconds);
		map.put("scaleDownDelaySeconds", this.scaleDownDelaySeconds);
		map.put("metric", this.autoscalingMetric);
		map.put("metricThreshold", this.autoscalingThreshold);
		return map;
	}

	static String format(Instant instant) {
		return instant == null ? null : instant.toString();
	}
}
