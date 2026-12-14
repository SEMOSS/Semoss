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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.serving.ServedModelGuard;

class RunaiModelGuardUnitTests {

	private static final String ENDPOINT = "https://llama.runai.local/v1";

	private static Properties engineProps() {
		Properties p = new Properties();
		p.setProperty(RunaiModelGuard.WORKLOAD_ID_PROPERTY, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
		p.setProperty(RunaiModelGuard.WORKLOAD_NAME_PROPERTY, "llama-3-8b");
		p.setProperty(RunaiModelGuard.PROJECT_ID_PROPERTY, "42");
		p.setProperty(RunaiModelGuard.CLUSTER_ID_PROPERTY, "11111111-1111-1111-1111-111111111111");
		p.setProperty(RunaiModelGuard.TEMPLATE_ID_PROPERTY, "33333333-3333-3333-3333-333333333333");
		p.setProperty("ENDPOINT", ENDPOINT);
		return p;
	}

	private static AskErrorModelEngineResponse connectionError() {
		return new AskErrorModelEngineResponse("Connection error.", "APIConnectionError", 500, "openai", "llama-3-8b",
				"Traceback ...");
	}

	private static RunaiModelStatus status(RunaiModelState state, String endpoint) {
		RunaiModelStatus status = new RunaiModelStatus();
		status.workloadId = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
		status.name = "llama-3-8b";
		status.state = state;
		status.endpoint = endpoint;
		return status;
	}

	@Test
	void explainsScaledToZeroWaitingAndDeletedModels() {
		AskErrorModelEngineResponse scaledZero = RunaiModelGuard.explain(engineProps(), connectionError(),
				(id, name, proj, cluster) -> status(RunaiModelState.SCALED_TO_ZERO, "https://llama.runai.local"));
		assertEquals(ServedModelGuard.NOT_RUNNING, scaledZero.getReason());
		assertEquals("SCALED_TO_ZERO", scaledZero.getReasonDetail());
		assertTrue(scaledZero.getStringResponse().contains("StartRunaiModel(workloadId="));

		RunaiModelStatus waiting = status(RunaiModelState.WAITING_FOR_GPU, null);
		waiting.recentEvents = List.of(Map.of("type", "Warning", "message", "Insufficient nvidia.com/gpu"));
		AskErrorModelEngineResponse pending = RunaiModelGuard.explain(engineProps(), connectionError(),
				(id, name, proj, cluster) -> waiting);
		assertEquals("WAITING_FOR_GPU", pending.getReasonDetail());
		assertTrue(pending.getStringResponse().contains("Insufficient nvidia.com/gpu"));

		AskErrorModelEngineResponse deleted = RunaiModelGuard.explain(engineProps(), connectionError(),
				(id, name, proj, cluster) -> {
					throw new RunaiModelGuard.NotFoundException("gone");
				});
		assertEquals("GONE", deleted.getReasonDetail());
		assertTrue(deleted.getStringResponse().contains("templateId=[\"33333333-3333-3333-3333-333333333333\"]"));
	}

	@Test
	void readyModelWithMatchingEndpointKeepsOriginalErrorButMismatchExplains() {
		AskErrorModelEngineResponse err = connectionError();
		// Matches even when Run:ai endpoint lacks the /v1 suffix
		assertSame(err, RunaiModelGuard.explain(engineProps(), err,
				(id, name, proj, cluster) -> status(RunaiModelState.READY, "https://llama.runai.local")));

		AskErrorModelEngineResponse moved = RunaiModelGuard.explain(engineProps(), err,
				(id, name, proj, cluster) -> status(RunaiModelState.READY, "https://new-host.runai.local"));
		assertEquals(ServedModelGuard.NOT_RUNNING, moved.getReason());
		assertTrue(moved.getStringResponse().contains("new-host.runai.local"));
	}

	@Test
	void leavesUnlinkedEnginesAndCallErrorsAlone() {
		AskErrorModelEngineResponse err = connectionError();
		Properties unlinked = new Properties();
		unlinked.setProperty("ENDPOINT", "https://api.openai.com/v1");
		assertSame(err, RunaiModelGuard.explain(unlinked, err));
		assertSame(err, ServedModelGuard.explain(unlinked, err));

		AskErrorModelEngineResponse overflow = connectionError();
		overflow.setReason(AskErrorModelEngineResponse.REASON_CONTEXT_OVERFLOW);
		assertSame(overflow, RunaiModelGuard.explain(engineProps(), overflow,
				(id, name, proj, cluster) -> status(RunaiModelState.STOPPED, null)));
	}
}
