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
package prerna.reactor.model.runai;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Modifier;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.impl.model.runai.RunaiCapacityService;
import prerna.engine.impl.model.runai.RunaiDiagnosticsService;
import prerna.engine.impl.model.runai.RunaiMetricsService;
import prerna.engine.impl.model.runai.RunaiMetricsService.TimeRange;
import prerna.engine.impl.model.runai.RunaiModelGuard;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.engine.impl.model.runai.RunaiModelStatus;
import prerna.om.Insight;
import prerna.reactor.IReactor;
import prerna.reactor.model.runai.RunaiModelEngineLinks.Link;
import prerna.reactor.model.runai.RunaiModelEngineLinks.ModelEngine;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.runai.RunaiApiException;
import prerna.util.runai.RunaiSettings;
import prerna.util.runai.RunaiSettings.StopMode;
import prerna.util.runai.RunaiSettings.TokenApiVersion;

class RunaiReactorsUnitTests {

	@TempDir
	Path tempDir;

	private static <T extends AbstractRunaiReactor> T reactor(T reactor, User user, Map<String, Object> keys) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		reactor.setInsight(insight);
		NounStore store = new NounStore("runai-test");
		keys.forEach((key, value) -> {
			PixelDataType type = value instanceof Map<?, ?> ? PixelDataType.MAP : PixelDataType.CONST_STRING;
			store.makeGenRowStruct(key).add(new NounMetadata(value, type));
		});
		reactor.setNounStore(store);
		return reactor;
	}

	/** ClassGraph skips non-public classes when scanning reactors. */
	@Test
	void allRunaiReactorsArePublicAndDiscoverable() {
		assertTrue(Modifier.isPublic(AbstractRunaiReactor.class.getModifiers()));
		List<Class<?>> reactors = List.of(ListRunaiModelsReactor.class, GetRunaiModelStatusReactor.class,
				StartRunaiModelReactor.class, StopRunaiModelReactor.class, ScaleRunaiModelReactor.class,
				ListRunaiInferenceTemplatesReactor.class, GetRunaiInferenceTemplateReactor.class,
				CreateRunaiInferenceTemplateReactor.class, DeleteRunaiInferenceTemplateReactor.class,
				ListRunaiClustersReactor.class, ListRunaiProjectsReactor.class, ListRunaiNodePoolsReactor.class,
				GetRunaiCapacityReactor.class, GetRunaiModelDiagnosticsReactor.class, GetRunaiModelMetricsReactor.class,
				GetRunaiGpuMetricsReactor.class, CreateRunaiModelEngineReactor.class, LinkRunaiModelEngineReactor.class,
				UnlinkRunaiModelEngineReactor.class, ListRunaiModelEnginesReactor.class);
		assertEquals(20, reactors.size());
		for (Class<?> type : reactors) {
			assertTrue(Modifier.isPublic(type.getModifiers()), type.getName());
			assertFalse(Modifier.isAbstract(type.getModifiers()), type.getName());
			assertTrue(IReactor.class.isAssignableFrom(type), type.getName());
		}
	}

	@Test
	void enforcesLoginAndAdminPermissions() {
		assertThrows(SemossPixelException.class, () -> reactor(new ListRunaiModelsReactor(), null, Map.of()).execute());

		User nonAdmin = mock(User.class);
		try (var security = mockStatic(SecurityAdminUtils.class); var services = mockStatic(RunaiModelService.class)) {
			security.when(() -> SecurityAdminUtils.userIsAdmin(nonAdmin)).thenReturn(false);
			IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
					() -> reactor(new StopRunaiModelReactor(), nonAdmin, Map.of("workloadId", "w-1")).execute());
			assertTrue(err.getMessage().contains("not an admin"));
			services.verifyNoInteractions();
		}
	}

	@Test
	void startAndStopReactorsDelegateAndAudit() {
		User admin = mock(User.class);
		RunaiModelService service = mock(RunaiModelService.class);
		RunaiSettings.Config cfg = new RunaiSettings.Config(URI.create("https://org.run.ai"), "id", "sec",
				TokenApiVersion.V2, "c-1", "42", null, StopMode.DELETE, null, 5, 30);
		when(service.getConfig()).thenReturn(cfg);
		when(service.startModel(any())).thenReturn(Map.of("workloadId", "w-1", "name", "llama", "action", "created"));
		when(service.stopModel(eq("w-1"), isNull(), isNull(), eq(StopMode.SCALE_TO_ZERO)))
				.thenReturn(Map.of("workloadId", "w-1", "name", "llama", "mode", "scale_to_zero", "stopped", true));

		try (var security = mockStatic(SecurityAdminUtils.class);
				var services = mockStatic(RunaiModelService.class);
				var audit = mockStatic(UserAuditTrailUtils.class)) {
			security.when(() -> SecurityAdminUtils.userIsAdmin(admin)).thenReturn(true);
			services.when(RunaiModelService::getInstance).thenReturn(service);

			NounMetadata started = reactor(new StartRunaiModelReactor(), admin,
					Map.of("name", "llama", "templateId", "t-1")).execute();
			assertEquals("created", ((Map<?, ?>) started.getValue()).get("action"));

			NounMetadata stopped = reactor(new StopRunaiModelReactor(), admin,
					Map.of("workloadId", "w-1", "mode", "scale_to_zero")).execute();
			assertEquals("scale_to_zero", ((Map<?, ?>) stopped.getValue()).get("mode"));

			audit.verify(() -> UserAuditTrailUtils.recordEvent(any()), org.mockito.Mockito.times(2));
		}
	}

	@Test
	void translatesRunaiApiUnauthorizedErrorsClearly() {
		User admin = mock(User.class);
		RunaiModelService service = mock(RunaiModelService.class);
		when(service.listModels(any(), any(), any(), any())).thenThrow(new RunaiApiException(403, "Forbidden", null));

		try (var security = mockStatic(SecurityAdminUtils.class); var services = mockStatic(RunaiModelService.class)) {
			security.when(() -> SecurityAdminUtils.userIsAdmin(admin)).thenReturn(true);
			services.when(RunaiModelService::getInstance).thenReturn(service);

			IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
					() -> reactor(new ListRunaiModelsReactor(), admin, Map.of()).execute());
			assertTrue(err.getMessage().contains("RUNAI_CLIENT_ID"));
			assertTrue(err.getMessage().contains("403"));
		}
	}

	@Test
	void smssLinkRoundTripPreservesExistingLinesAndBuildsOpenAiEngineRequest() throws Exception {
		Path smss = this.tempDir.resolve("llama.smss");
		String original = "# keep comment\nENGINE_ALIAS\tLlama3\nMODEL\tllama-3-8b\nENDPOINT\thttps://llama.runai.local/v1\nOPEN_AI_KEY\tsecret\n";
		Files.writeString(smss, original);

		Link link = new Link("w-uuid", "llama-3-8b", "42", "c-1", "t-1", true);
		assertTrue(RunaiModelEngineLinks.writeLink(smss, link));
		// Idempotent second write
		assertFalse(RunaiModelEngineLinks.writeLink(smss, link));

		ModelEngine read = RunaiModelEngineLinks.read("eng-1", smss);
		assertEquals("w-uuid", read.workloadId());
		assertEquals("llama-3-8b", read.workloadName());
		assertEquals("42", read.projectId());
		assertEquals("t-1", read.templateId());
		assertTrue(read.authRequired());
		assertTrue(Files.readString(smss).contains("# keep comment"));
		assertTrue(Files.readString(smss).contains("OPEN_AI_KEY\tsecret"));

		// Unlink restores original lines cleanly
		assertTrue(RunaiModelEngineLinks.writeLink(smss, null));
		assertEquals(original, Files.readString(smss));

		// Build CreateModelEngine request appends /v1 and sets RUNAI_* properties
		RunaiModelStatus status = mock(RunaiModelStatus.class);
		when(status.getWorkloadId()).thenReturn("w-uuid");
		when(status.getName()).thenReturn("llama-3-8b");
		when(status.getProjectId()).thenReturn("42");
		when(status.getClusterId()).thenReturn("c-1");
		when(status.getEndpoint()).thenReturn("https://llama.runai.local/");
		when(status.isAuthRequired()).thenReturn(true);

		try (var sec = mockStatic(AbstractSecurityUtils.class)) {
			sec.when(() -> AbstractSecurityUtils.containsEngineName("Llama3")).thenReturn(false);
			RunaiModelEngines.Request req = RunaiModelEngines.buildRequest(status, "Llama3", null, null, "t-1", 8192,
					2048, true, "meta-llama/llama-3-8b-instruct");
			assertEquals("https://llama.runai.local/v1", req.endpoint());
			assertEquals("true", req.details().get(RunaiModelGuard.AUTH_REQUIRED_PROPERTY));
			assertEquals("w-uuid", req.details().get(RunaiModelGuard.WORKLOAD_ID_PROPERTY));
			assertEquals("t-1", req.details().get(RunaiModelGuard.TEMPLATE_ID_PROPERTY));
			assertEquals(8192, req.details().get("CONTEXT_WINDOW"));
			assertEquals("SELF_HOSTED", req.details().get("SERVING_PROVIDER"));
			assertEquals("meta-llama/llama-3-8b-instruct", req.details().get("CATALOG_MODEL_KEY"));
		}
	}

	@Test
	void scaleCapacityDiagnosticsMetricsAndTemplateReactorsDelegateCleanly() {
		User admin = mock(User.class);
		RunaiModelService service = mock(RunaiModelService.class);
		RunaiCapacityService capacity = mock(RunaiCapacityService.class);
		RunaiDiagnosticsService diagnostics = mock(RunaiDiagnosticsService.class);
		RunaiMetricsService metrics = mock(RunaiMetricsService.class);
		RunaiSettings.Config cfg = new RunaiSettings.Config(URI.create("https://org.run.ai"), "id", "sec",
				TokenApiVersion.V2, "c-1", "42", null, StopMode.DELETE, null, 5, 30);

		when(service.getConfig()).thenReturn(cfg);
		when(service.capacity()).thenReturn(capacity);
		when(service.diagnostics()).thenReturn(diagnostics);
		when(service.metrics()).thenReturn(metrics);
		when(service.resolveWorkloadId(eq("llama"), isNull(), isNull())).thenReturn("w-1");
		when(service.resolveClusterId(isNull())).thenReturn("c-1");
		when(service.resolveOptionalProjectId(isNull(), eq("c-1"))).thenReturn("42");

		RunaiModelStatus scaledStatus = mock(RunaiModelStatus.class);
		when(scaledStatus.getWorkloadId()).thenReturn("w-1");
		when(scaledStatus.getName()).thenReturn("llama");
		when(scaledStatus.getMinReplicas()).thenReturn(0);
		when(scaledStatus.getMaxReplicas()).thenReturn(2);
		when(scaledStatus.toDetailMap()).thenReturn(Map.of("workloadId", "w-1", "name", "llama"));
		when(service.scaleModel(eq("w-1"), isNull(), isNull(), any())).thenReturn(scaledStatus);

		when(capacity.getCapacity(eq("c-1"), eq("42"), isNull()))
				.thenReturn(new java.util.LinkedHashMap<>(Map.of("clusterId", "c-1")));
		when(diagnostics.getDiagnostics(eq("w-1"), eq(true), eq(50)))
				.thenReturn(Map.of("workloadId", "w-1", "likelyCause", "OOMKilled"));
		TimeRange range = new TimeRange(java.time.Instant.parse("2026-12-08T11:00:00Z"),
				java.time.Instant.parse("2026-12-08T12:00:00Z"), "1h", 60);
		when(metrics.resolveRange(any(), any(), any(), any())).thenReturn(range);
		when(metrics.getModelMetrics(eq("w-1"), isNull(), eq(range), any(), eq(true)))
				.thenReturn(Map.of("workloadId", "w-1", "window", "1h"));
		when(metrics.getGpuMetrics(eq("c-1"), eq("42"), isNull(), isNull(), isNull(), eq(range), any()))
				.thenReturn(Map.of("clusterId", "c-1", "projectId", "42", "window", "1h"));
		when(service.createTemplate(eq("tpl"), isNull(), isNull(), isNull(), isNull(), isNull(), any()))
				.thenReturn(Map.of("templateId", "t-9", "name", "tpl"));
		when(service.deleteTemplate("t-9")).thenReturn(Map.of("templateId", "t-9", "deleted", true));

		try (var security = mockStatic(SecurityAdminUtils.class);
				var services = mockStatic(RunaiModelService.class);
				var audit = mockStatic(UserAuditTrailUtils.class)) {
			security.when(() -> SecurityAdminUtils.userIsAdmin(admin)).thenReturn(true);
			services.when(RunaiModelService::getInstance).thenReturn(service);

			reactor(new ScaleRunaiModelReactor(), admin,
					Map.of("workloadId", "w-1", "minReplicas", "0", "maxReplicas", "2", "metric", "concurrency"))
					.execute();
			assertEquals("c-1", ((Map<?, ?>) reactor(new GetRunaiCapacityReactor(), admin, Map.of()).execute()
					.getValue()).get("clusterId"));
			assertEquals("OOMKilled",
					((Map<?, ?>) reactor(new GetRunaiModelDiagnosticsReactor(), admin, Map.of("workloadId", "llama"))
							.execute().getValue()).get("likelyCause"));
			assertEquals("1h",
					((Map<?, ?>) reactor(new GetRunaiModelMetricsReactor(), admin, Map.of("workloadId", "llama"))
							.execute().getValue()).get("window"));
			assertEquals("1h", ((Map<?, ?>) reactor(new GetRunaiGpuMetricsReactor(), admin, Map.of()).execute()
					.getValue()).get("window"));
			assertEquals("t-9", ((Map<?, ?>) reactor(new CreateRunaiInferenceTemplateReactor(), admin,
					Map.of("name", "tpl", "spec", Map.of("image", "vllm/vllm-openai"))).execute().getValue())
					.get("templateId"));
			assertEquals(true, ((Map<?, ?>) reactor(new DeleteRunaiInferenceTemplateReactor(), admin,
					Map.of("templateId", "t-9")).execute().getValue()).get("deleted"));

			verify(service).scaleModel(eq("w-1"), isNull(), isNull(), any());
			audit.verify(() -> UserAuditTrailUtils.recordEvent(any()), org.mockito.Mockito.times(3));
		}
	}

	@Test
	void listRunaiModelEnginesDoesNotLeakIncludeAllIntoProjectOrClusterId() {
		User admin = mock(User.class);
		RunaiModelService service = mock(RunaiModelService.class);
		when(service.listModels(eq("all"), isNull(), isNull(), isNull())).thenReturn(List.of());

		try (var security = mockStatic(SecurityAdminUtils.class);
				var services = mockStatic(RunaiModelService.class);
				var store = mockStatic(RunaiModelEngineStore.class)) {
			security.when(() -> SecurityAdminUtils.userIsAdmin(admin)).thenReturn(true);
			services.when(RunaiModelService::getInstance).thenReturn(service);
			store.when(RunaiModelEngineStore::modelEngines).thenReturn(List.of());

			NounMetadata out = reactor(new ListRunaiModelEnginesReactor(), admin, Map.of("includeAll", "true"))
					.execute();
			assertEquals(0, ((Map<?, ?>) out.getValue()).get("count"));
			verify(service).listModels(eq("all"), isNull(), isNull(), isNull());
		}
	}
}
