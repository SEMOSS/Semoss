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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonArray;
import com.google.gson.JsonParser;

import prerna.engine.impl.model.runai.RunaiMetricsService.TimeRange;
import prerna.engine.impl.model.runai.RunaiModelService.StartRequest;
import prerna.util.runai.RunaiSettings.StopMode;

class RunaiModelServiceUnitTests {

	private static final String WID_1 = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
	private static final String WID_2 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";

	private FakeRunaiApi api;
	private RunaiModelService service;

	@BeforeEach
	void setUp() throws Exception {
		this.api = new FakeRunaiApi();
		this.service = this.api.service();
	}

	@AfterEach
	void tearDown() {
		this.api.close();
	}

	@Test
	void listsFiltersAndInspectsInferenceModels() {
		this.api.addRunningInference(WID_1, "llama-3-8b", "Running", 1, 1, "https://llama.runai.local",
				"authenticatedUsers");
		this.api.addRunningInference(WID_2, "embed-bge", "Pending", 0, 1, null, "public");

		List<RunaiModelStatus> all = this.service.listModels("all", null, null, null);
		assertEquals(2, all.size());
		List<RunaiModelStatus> ready = this.service.listModels("ready", null, null, null);
		assertEquals(1, ready.size());
		assertEquals("llama-3-8b", ready.get(0).getName());

		// Lookup by name resolves UUID, reads endpoints, and detects auth requirement
		RunaiModelStatus detail = this.service.getModelStatus("llama-3-8b", null, null);
		assertEquals(WID_1, detail.getWorkloadId());
		assertEquals(RunaiModelState.READY, detail.getState());
		assertEquals("https://llama.runai.local", detail.getEndpoint());
		assertTrue(detail.isAuthRequired());
		assertEquals("authenticatedUsers", detail.getAuthorizationType());
	}

	@Test
	void startsFromTemplateEnforcesCapacityAndStopsWithBothModes() {
		// 1. Capacity check blocks when free GPUs are insufficient
		this.api.freeGpus = 0.0;
		StartRequest req = new StartRequest(null, "qwen-7b", FakeRunaiApi.TEMPLATE_ID, null, null, null, null, false,
				false);
		RunaiCapacityException blocked = assertThrows(RunaiCapacityException.class, () -> this.service.startModel(req));
		assertFalse(blocked.getDecision().allowed());
		assertTrue(blocked.getMessage().contains("free GPU"));

		// 2. Starts cleanly once capacity is available
		this.api.freeGpus = 4.0;
		Map<String, Object> created = this.service.startModel(req);
		assertEquals("created", created.get("action"));
		String workloadId = created.get("workloadId").toString();
		assertEquals("qwen-7b", created.get("name"));
		assertEquals(FakeRunaiApi.TEMPLATE_ID, created.get("templateId"));
		assertEquals("https://qwen-7b.inference.example.com", created.get("endpoint"));

		// Transition workload to Running with 1 pod before scaling down
		this.api.workloads.get(workloadId).addProperty("phase", "Running");
		this.api.workloads.get(workloadId).addProperty("runningPods", 1);
		assertEquals(RunaiModelState.READY, this.service.getModelStatus(workloadId, null, null).getState());

		// 3. Spin down via scale_to_zero keeps workload alive with minReplicas=0
		Map<String, Object> scaledDown = this.service.stopModel(workloadId, null, null, StopMode.SCALE_TO_ZERO);
		assertEquals("scale_to_zero", scaledDown.get("mode"));
		RunaiModelStatus afterScaleZero = this.service.getModelStatus(workloadId, null, null);
		assertEquals(0, afterScaleZero.getMinReplicas());
		assertEquals(RunaiModelState.SCALED_TO_ZERO, afterScaleZero.getState());

		// 4. Wake scaled-to-zero workload via startModel(workloadId)
		Map<String, Object> woke = this.service
				.startModel(new StartRequest(workloadId, null, null, null, null, null, null, false, false));
		assertEquals("woke", woke.get("action"));
		assertEquals(1, this.service.getModelStatus(workloadId, null, null).getMinReplicas());

		// 5. Spin down via delete removes workload
		Map<String, Object> deleted = this.service.stopModel(workloadId, null, null, StopMode.DELETE);
		assertEquals("delete", deleted.get("mode"));
		assertTrue((Boolean) deleted.get("stopped"));
		assertFalse(this.api.inferences.containsKey(workloadId));
	}

	@Test
	void validatesAutoscalingRulesBeforePatching() {
		this.api.addRunningInference(WID_1, "llama-3-8b", "Running", 1, 1, "https://llama.runai.local", "public");

		// min > max rejected
		assertThrows(IllegalArgumentException.class, () -> this.service.scaleModel(WID_1, null, null,
				Map.of("autoscaling", Map.of("minReplicas", 3, "maxReplicas", 2))));
		// min < max without metric (except 0..1) rejected
		assertThrows(IllegalArgumentException.class, () -> this.service.scaleModel(WID_1, null, null,
				Map.of("autoscaling", Map.of("minReplicas", 1, "maxReplicas", 4))));
		// latency metric not allowed for scale-to-zero with max > 1
		assertThrows(IllegalArgumentException.class, () -> this.service.scaleModel(WID_1, null, null,
				Map.of("autoscaling", Map.of("minReplicas", 0, "maxReplicas", 3, "metric", "latency"))));
		// retention > 3600 rejected
		assertThrows(IllegalArgumentException.class, () -> this.service.scaleModel(WID_1, null, null,
				Map.of("autoscaling", Map.of("minReplicas", 0, "maxReplicas", 1, "scaleToZeroRetentionSeconds", 9999))));

		// Valid scale-to-zero (0..1, no metric required) succeeds
		RunaiModelStatus updated = this.service.scaleModel(WID_1, null, null,
				Map.of("autoscaling", Map.of("minReplicas", 0, "maxReplicas", 1, "scaleToZeroRetentionSeconds", 300)));
		assertEquals(0, updated.getMinReplicas());
		assertEquals(1, updated.getMaxReplicas());
	}

	@Test
	void managesInferenceTemplatesAndDiscoveryCapacity() {
		assertEquals(1, this.service.listTemplates(null, null, false).size());
		Map<String, Object> created = this.service.createTemplate("mistral-7b", "tenant", null, null, null,
				"Mistral vLLM", Map.of("image", "vllm/vllm-openai:latest", "compute", Map.of("gpuDevicesRequest", 1)));
		String id = created.get("templateId").toString();
		assertNotNull(id);
		assertEquals("mistral-7b", this.service.getTemplate(id).get("name"));
		assertEquals(2, this.service.listTemplates(null, null, false).size());

		this.service.deleteTemplate(id);
		assertEquals(1, this.service.listTemplates(null, null, false).size());

		assertEquals(1, this.service.capacity().listClusters().size());
		assertEquals(1, this.service.capacity().listProjects(FakeRunaiApi.CLUSTER_ID, null).size());
		assertEquals(1, this.service.capacity().listNodePools(FakeRunaiApi.CLUSTER_ID).size());
		// Project name resolves to ID
		assertEquals(FakeRunaiApi.PROJECT_ID,
				this.service.resolveRequiredProjectId("ml-team", FakeRunaiApi.CLUSTER_ID));

		Map<String, Object> cap = this.service.capacity().getCapacity(FakeRunaiApi.CLUSTER_ID, FakeRunaiApi.PROJECT_ID,
				"gpu-pool");
		@SuppressWarnings("unchecked")
		Map<String, Object> gpus = (Map<String, Object>) cap.get("gpus");
		assertEquals(4.0, gpus.get("freeGpus"));
		@SuppressWarnings("unchecked")
		Map<String, Object> proj = (Map<String, Object>) cap.get("project");
		assertEquals(3.0, proj.get("gpuQuotaRemaining"));
	}

	@Test
	void collectsDiagnosticsAndMetricsWithGracefulNimDegradation() {
		this.api.addRunningInference(WID_1, "llama-3-8b", "Pending", 0, 1, null, "public");
		JsonArray revs = JsonParser.parseString("[{\"id\":\"rev-1\",\"name\":\"llama-rev-1\",\"phase\":\"Pending\"}]")
				.getAsJsonArray();
		this.api.revisionsByWorkload.put(WID_1, revs);

		Map<String, Object> diag = this.service.diagnostics().getDiagnostics(WID_1, true, 20);
		assertTrue(diag.get("likelyCause").toString().contains("FailedScheduling"));
		assertEquals(1, ((List<?>) diag.get("revisions")).size());

		this.api.nimMetricsUnavailable = true;
		TimeRange range = this.service.metrics().resolveRange("1h", null, null, 30);
		Map<String, Object> modelMetrics = this.service.metrics().getModelMetrics(WID_1, null, range, null, true);
		assertFalse(((List<?>) modelMetrics.get("serving")).isEmpty());
		assertFalse(((List<?>) modelMetrics.get("gpu")).isEmpty());
		assertTrue(((List<?>) modelMetrics.get("nim")).isEmpty());
		assertFalse(((List<?>) modelMetrics.get("warnings")).isEmpty());

		Map<String, Object> gpuMetrics = this.service.metrics().getGpuMetrics(FakeRunaiApi.CLUSTER_ID, "node-1",
				"gpu-pool", null, range, null);
		assertFalse(((List<?>) gpuMetrics.get("clusterMetrics")).isEmpty());
		assertFalse(((List<?>) gpuMetrics.get("nodeMetrics")).isEmpty());
	}

	@Test
	void fallsBackGracefullyForProjectScopedCredentials() {
		this.api.projectScopedOnly = true;

		List<Map<String, Object>> clusters = this.service.capacity().listClusters();
		assertEquals(1, clusters.size());
		assertEquals("Connected", clusters.get(0).get("state"));

		List<Map<String, Object>> pools = this.service.capacity().listNodePools(FakeRunaiApi.CLUSTER_ID);
		assertEquals(1, pools.size());
		assertNotNull(pools.get(0).get("gpuTypes"));

		Map<String, Object> cap = this.service.capacity().getCapacity(FakeRunaiApi.CLUSTER_ID, FakeRunaiApi.PROJECT_ID,
				"gpu-pool");
		@SuppressWarnings("unchecked")
		Map<String, Object> gpus = (Map<String, Object>) cap.get("gpus");
		assertEquals(72.0, gpus.get("totalGpus"));
		@SuppressWarnings("unchecked")
		Map<String, Object> proj = (Map<String, Object>) cap.get("project");
		assertEquals(4.0, proj.get("gpuQuota"));
		assertEquals(1.0, proj.get("gpuAllocated"));
		assertEquals(3.0, proj.get("gpuQuotaRemaining"));
		assertEquals(1, ((List<?>) cap.get("warnings")).size());

		TimeRange range = this.service.metrics().resolveRange("1h", null, null, 10);
		Map<String, Object> metrics = this.service.metrics().getGpuMetrics(FakeRunaiApi.CLUSTER_ID,
				FakeRunaiApi.PROJECT_ID, null, null, null, range, null);
		assertEquals("project", metrics.get("scope"));
		assertFalse(((List<?>) metrics.get("projectMetrics")).isEmpty());
		assertTrue(((List<?>) metrics.get("warnings")).isEmpty());
		assertTrue(this.api.requests.stream().anyMatch(
				r -> r.path().endsWith("/org-unit/projects/" + FakeRunaiApi.PROJECT_ID + "/metrics")
						&& r.query() != null && r.query().contains("metricType=GPU_QUOTA,GPU_ALLOCATION")));
	}

	@Test
	void scaleToZeroSetsInitialReplicasZeroAndClassifiesRolloutStates() {
		String wid = "44444444-4444-4444-4444-444444444444";
		this.api.addRunningInference(wid, "ergo", "Running", 1, 1, "https://ergo.example.com", "public");
		this.service.stopModel(wid, null, null, StopMode.SCALE_TO_ZERO);
		assertTrue(this.api.requests.stream()
				.anyMatch(r -> "PATCH".equals(r.method()) && r.path().endsWith("/inferences/" + wid)
						&& r.body().contains("\"minReplicas\":0") && r.body().contains("\"initialReplicas\":0")));

		assertEquals(RunaiModelState.WAITING_FOR_GPU, RunaiModelState.fromRunai("Running", 1, 0, "NotReady",
				"Workload is ready. Update in progress: waiting for resources.", true));
		assertEquals(RunaiModelState.STOPPING,
				RunaiModelState.fromRunai("Running", 1, 0, "NotReady", "Update in progress", true));
		assertEquals(RunaiModelState.READY, RunaiModelState.fromRunai("Running", 1, 0, "Ready", null, false));
	}
}
