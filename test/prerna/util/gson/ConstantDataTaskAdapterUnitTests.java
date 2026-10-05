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
package prerna.util.gson;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.sablecc2.om.task.ConstantDataTask;

/**
 * The class name a cached constant task stores for its output is resolved with
 * {@code Class.forName} on the way back in, so it is checked first. The types
 * the reactors actually produce have to survive that check.
 */
class ConstantDataTaskAdapterUnitTests {

	private final ConstantDataTaskAdapter adapter = new ConstantDataTaskAdapter();

	@Test
	void constantTaskRoundTrips() throws Exception {
		Map<String, Object> data = new HashMap<>();
		data.put("values", List.of(List.of("a", "b")));
		data.put("headers", List.of("label", "value"));
		ConstantDataTask task = new ConstantDataTask();
		task.setId("TEMP_ID");
		task.setOutputData(data);

		String json = adapter.toJson(task);
		ConstantDataTask read = adapter.fromJson(json);

		// the adapter stores the class of the formatted task data, which is a Hashtable: the
		// allow-list must admit it or every cached constant task would fail to reload
		assertTrue(json.contains("\"outputDataClass\":\"java.util.Hashtable\""), json);
		assertEquals("TEMP_ID", read.getId());
		assertEquals(Hashtable.class, read.getData().getClass());
	}

	@Test
	void outputOfAClassThatIsNotOursIsRefused() {
		String json = "{\"taskType\":\"constant\",\"id\":\"t1\",\"outputData\":\"{}\","
				+ "\"outputDataClass\":\"java.lang.ProcessBuilder\"}";

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(json));
		assertTrue(e.getMessage().contains("java.lang.ProcessBuilder"));
	}

	@Test
	void outputWithNoClassIsRefused() {
		String json = "{\"taskType\":\"constant\",\"id\":\"t1\",\"outputData\":\"{}\"}";

		assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(json));
	}
}
