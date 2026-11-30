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
package prerna.reactor.automation.run;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.Map;

import org.junit.jupiter.api.Test;

public class AutomationApiRequestExecutorUnitTests {

	@Test
	public void interpolatesEmbeddedReferences() {
		Map<String, Object> scope = Map.of("token", "abc", "item", Map.of("id", 7));
		assertEquals("Bearer abc", AutomationApiRequestExecutor.interpolate("Bearer ${token}", scope, "header"));
		assertEquals("/items/7", AutomationApiRequestExecutor.interpolate("/items/${item.id}", scope, "path"));
	}

	@Test
	public void unresolvedReferenceIsAnError() {
		assertThrows(IllegalArgumentException.class,
				() -> AutomationApiRequestExecutor.interpolate("/items/${missing}", Map.of(), "path"));
	}

	@Test
	public void listReferenceCannotBeEmbeddedInText() {
		assertThrows(IllegalArgumentException.class, () -> AutomationApiRequestExecutor
				.interpolate("/items/${ids}", Map.of("ids", Arrays.asList(1, 2)), "path"));
	}

	@Test
	public void exactReferenceKeepsItsType() {
		assertEquals(Map.of("a", 1),
				AutomationApiRequestExecutor.resolve("${payload}", Map.of("payload", Map.of("a", 1)), "body"));
		assertEquals(7, AutomationApiRequestExecutor.resolve("${item.id}", Map.of("item", Map.of("id", 7)), "id"));
	}

	@Test
	public void argumentsResolveEachValue() {
		Map<String, Object> scope = Map.of("repo", Map.of("owner", "SEMOSS", "count", 3));
		Map<String, Object> arguments = AutomationApiRequestExecutor.resolveArguments(
				Map.of("owner", "${repo.owner}", "n", "${repo.count}", "note", "by ${repo.owner}"), scope, "param");
		assertEquals("SEMOSS", arguments.get("owner"));
		assertEquals(3, arguments.get("n"));
		assertEquals("by SEMOSS", arguments.get("note"));
	}

	@Test
	public void noArgumentsMeansNoValues() {
		assertEquals(Map.of(), AutomationApiRequestExecutor.resolveArguments(null, Map.of(), "param"));
	}
}
