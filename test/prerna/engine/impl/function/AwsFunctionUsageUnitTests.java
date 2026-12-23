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
package prerna.engine.impl.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;

class AwsFunctionUsageUnitTests {

	private static JSONObject results(String items) {
		return new JSONObject("{\"items\": " + items + "}");
	}

	@Test
	void theAudioLengthIsTheLatestEndTimeRoundedUpToAMillisecond() {
		JSONObject r = results("[{\"type\":\"pronunciation\",\"start_time\":\"0.0\",\"end_time\":\"1.5\"},"
				+ "{\"type\":\"punctuation\"},"
				+ "{\"type\":\"pronunciation\",\"start_time\":\"12.0\",\"end_time\":\"12.3456\"},"
				+ "{\"type\":\"pronunciation\",\"start_time\":\"3.0\",\"end_time\":\"4.0\"}]");
		assertEquals(12346L, AwsFunctionUsage.audioMillis(r));
	}

	@Test
	void aWholeNumberOfSecondsIsExact() {
		assertEquals(61000L, AwsFunctionUsage.audioMillis(
				results("[{\"type\":\"pronunciation\",\"end_time\":\"61\"}]")));
	}

	@Test
	void noTimedItemMeansNotKnownNeverZero() {
		assertNull(AwsFunctionUsage.audioMillis(results("[]")));
		assertNull(AwsFunctionUsage.audioMillis(results("[{\"type\":\"punctuation\"}]")));
		assertNull(AwsFunctionUsage.audioMillis(new JSONObject("{}")));
		assertNull(AwsFunctionUsage.audioMillis(null));
	}

	@Test
	void valuesThatAreNotPlausibleSecondsAreSkippedNotGuessedAt() {
		JSONObject r = results("[{\"end_time\":\"abc\"},{\"end_time\":\"-3\"},{\"end_time\":\"99999999\"},"
				+ "{\"end_time\":\"2.0\"}]");
		assertEquals(2000L, AwsFunctionUsage.audioMillis(r));
		assertNull(AwsFunctionUsage.audioMillis(results("[{\"end_time\":\"1e400\"}]")));
	}
}
