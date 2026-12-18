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
package prerna.engine.impl.model.responses;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.model.responses.RerankModelEngineResponse.Result;

class RerankModelEngineResponseUnitTests {

	@Test
	void theReplyIsReadInTheOrderTheModelGave() {
		// Python sends whole numbers as longs
		Map<String, Object> reply = Map.of("response",
				List.of(Map.of("index", 2L, "score", 0.94), Map.of("index", 0L, "score", 0.31)),
				"numberOfTokensInPrompt", 120, "numberOfTokensInResponse", 0);

		RerankModelEngineResponse response = RerankModelEngineResponse.fromObject(reply);

		assertEquals(List.of(new Result(2, 0.94), new Result(0, 0.31)), response.getResponse());
		assertEquals(120, response.getNumberOfTokensInPrompt());
		assertEquals(0, response.getNumberOfTokensInResponse());
	}

	@Test
	void eachResultIsSentToTheCallerAsAMap() {
		RerankModelEngineResponse response = new RerankModelEngineResponse(List.of(new Result(1, 0.5)), 10, 0);

		assertEquals(List.of(Map.of("index", 1, "score", 0.5)), response.toMap().get("response"));
	}

	@Test
	void aReplyThatCannotBeReadIsRefused() {
		assertThrows(IllegalArgumentException.class, () -> RerankModelEngineResponse.fromObject("a traceback"));
		assertThrows(IllegalArgumentException.class, () -> RerankModelEngineResponse.fromObject(Map.of()));
		assertThrows(IllegalArgumentException.class,
				() -> RerankModelEngineResponse.fromObject(Map.of("response", "text")));
		assertThrows(IllegalArgumentException.class,
				() -> RerankModelEngineResponse.fromObject(Map.of("response", List.of(Map.of("index", 0)))));
	}
}
