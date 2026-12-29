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
package prerna.reactor.agent.mcp;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import prerna.ds.py.PyTranslator;
import prerna.om.Insight;
import prerna.sablecc2.PixelRunner;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

class MCPUtilityToolDefaultTest {

	/** One input for each type of default, and two that have no default. */
	private static final String PROPERTIES = """
			{"limit":{"type":"integer","default":25},
			"ratio":{"type":"number","default":0.5},
			"strict":{"type":"boolean","default":true},
			"tags":{"type":"array","default":["a","b"]},
			"filter":{"type":"object","default":{"open":[true,0.5]}},
			"folder":{"type":"string","default":"inbox"},
			"name":{"type":"string","default":"unused"},
			"note":{"type":"string","default":null},
			"query":{"type":"string"}}""";

	@Test
	void aPixelToolRunsWithEachDefaultInItsOwnType() throws Exception {
		JSONObject properties = new JSONObject(PROPERTIES);
		Insight insight = mock(Insight.class);
		PixelRunner runner = mock(PixelRunner.class);
		when(insight.runPixel(anyString())).thenReturn(runner);
		when(runner.getResults()).thenReturn(List.of(new NounMetadata("ok", PixelDataType.CONST_STRING)));

		MCPUtility.runPixelTool(null, insight, "FindReports", properties, Map.of("name", "given"));

		ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
		verify(insight).runPixel(captor.capture());
		String pixel = captor.getValue();
		assertTrue(pixel.contains("limit=25"), pixel);
		assertTrue(pixel.contains("ratio=0.5"), pixel);
		assertTrue(pixel.contains("strict=true"), pixel);
		assertTrue(pixel.contains("tags=[\"a\",\"b\"]"), pixel);
		assertTrue(pixel.contains("filter={\"open\":[true,0.5]}"), pixel);
		assertTrue(pixel.contains("folder=\"inbox\""), pixel);
		assertTrue(pixel.contains("name=\"given\""), "a value the call passes wins: " + pixel);
		assertFalse(pixel.contains("note="), "a null default is no default: " + pixel);
		assertFalse(pixel.contains("query="), pixel);
		PixelUtility.validatePixel(pixel);
	}

	@Test
	void aPythonToolRunsWithEachDefaultInItsOwnType(@TempDir Path assetsFolder) {
		Insight insight = mock(Insight.class);
		PyTranslator translator = mock(PyTranslator.class);
		when(insight.getPyTranslator()).thenReturn(translator);
		when(translator.runScriptWithExplicitAssetPaths(any(), anyString(), anyString(), any())).thenReturn("ok");

		MCPUtility.runPythonTool(null, assetsFolder.toString(), "scope", insight, "find_reports",
				new JSONObject(PROPERTIES), Map.of("name", "given"));

		ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
		verify(translator).runScriptWithExplicitAssetPaths(any(), captor.capture(), anyString(), any());
		// the script also loads the driver, and one line of it calls the function
		String call = captor.getValue().lines().filter(line -> line.contains("_drv.find_reports(")).findFirst()
				.orElseThrow();
		assertTrue(call.contains("limit=25"), call);
		assertTrue(call.contains("ratio=0.5"), call);
		assertTrue(call.contains("strict=True"), call);
		assertTrue(call.contains("tags=[\"a\", \"b\"]"), call);
		assertTrue(call.contains("filter={\"open\": [True, 0.5]}"), call);
		assertTrue(call.contains("folder=\"inbox\""), call);
		assertTrue(call.contains("name=\"given\""), "a value the call passes wins: " + call);
		assertTrue(call.contains("note=None"), call);
		assertTrue(call.contains("query=None"), call);
	}
}
