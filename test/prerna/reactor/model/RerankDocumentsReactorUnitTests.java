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
package prerna.reactor.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IRerankEngine;
import prerna.engine.impl.model.responses.RerankModelEngineResponse;
import prerna.engine.impl.model.responses.RerankModelEngineResponse.Result;
import prerna.om.Insight;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

class RerankDocumentsReactorUnitTests {

	private RerankDocumentsReactor reactor;
	private Insight insight;
	private User user;
	private IRerankEngine model;

	@BeforeEach
	void setup() {
		this.reactor = new RerankDocumentsReactor();
		this.reactor.In();
		this.insight = mock(Insight.class);
		this.user = mock(User.class);
		this.model = mock(IRerankEngine.class);
		when(this.insight.getUser()).thenReturn(this.user);
		this.reactor.setInsight(this.insight);
		add(ReactorKeysEnum.ENGINE.getKey(), "model-id");
		add(ReactorKeysEnum.COMMAND.getKey(), "Who wrote it?");
		add(ReactorKeysEnum.VALUES.getKey(), "The sky is blue.");
		add(ReactorKeysEnum.VALUES.getKey(), "Ana wrote it.");
	}

	@Test
	void theBestTextsAreReturnedByTheirPosition() {
		add(ReactorKeysEnum.LIMIT.getKey(), "1");
		this.reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.PARAM_VALUES_MAP.getKey())
				.add(Map.of("truncate", "START"), PixelDataType.MAP);
		when(this.model.rerank("Who wrote it?", List.of("The sky is blue.", "Ana wrote it."), 1, this.insight,
				Map.of("truncate", "START")))
				.thenReturn(new RerankModelEngineResponse(List.of(new Result(1, 0.9)), 14, 0));

		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			security.when(() -> SecurityEngineUtils.userCanViewEngine(this.user, "model-id")).thenReturn(true);
			utility.when(() -> Utility.getModel("model-id")).thenReturn(this.model);

			NounMetadata result = this.reactor.execute();

			assertEquals(PixelDataType.MAP, result.getNounType());
			assertEquals(List.of(Map.of("index", 1, "score", 0.9)), ((Map<?, ?>) result.getValue()).get("response"));
		}
	}

	@Test
	void aModelTheUserCannotSeeIsNotLoaded() {
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			assertThrows(IllegalArgumentException.class, this.reactor::execute);
			utility.verify(() -> Utility.getModel("model-id"), never());
			verifyNoInteractions(this.model);
		}
	}

	@Test
	void aModelThatDoesNotRerankIsRefused() {
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			security.when(() -> SecurityEngineUtils.userCanViewEngine(this.user, "model-id")).thenReturn(true);
			IModelEngine chatModel = mock(IModelEngine.class);
			utility.when(() -> Utility.getModel("model-id")).thenReturn(chatModel);

			assertThrows(IllegalArgumentException.class, this.reactor::execute);
			verifyNoInteractions(chatModel);
		}
	}

	private void add(String key, String value) {
		this.reactor.getNounStore().makeGenRowStruct(key).addLiteral(value);
	}
}
