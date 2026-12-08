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
package prerna.util.runai;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;

import org.junit.jupiter.api.Test;

import prerna.util.runai.RunaiSettings.StopMode;
import prerna.util.runai.RunaiSettings.TokenApiVersion;

class RunaiSettingsUnitTests {

	@Test
	void parsesAndNormalizesBaseUrl() {
		assertEquals(URI.create("https://org.run.ai"), RunaiSettings.parseBaseUrl("https://org.run.ai/// "));
		assertEquals(URI.create("http://localhost:8443"), RunaiSettings.parseBaseUrl("http://localhost:8443/"));
		assertThrows(IllegalStateException.class, () -> RunaiSettings.parseBaseUrl(""));
		assertThrows(IllegalStateException.class, () -> RunaiSettings.parseBaseUrl("ftp://org.run.ai"));
		assertThrows(IllegalStateException.class, () -> RunaiSettings.parseBaseUrl("https://org.run.ai?foo=bar"));
	}

	@Test
	void parsesTokenVersionStopModeAndTimeouts() {
		assertEquals(TokenApiVersion.V2, RunaiSettings.parseTokenApiVersion(null));
		assertEquals(TokenApiVersion.V2, RunaiSettings.parseTokenApiVersion("v2"));
		assertEquals(TokenApiVersion.V1, RunaiSettings.parseTokenApiVersion("V1"));
		assertThrows(IllegalStateException.class, () -> RunaiSettings.parseTokenApiVersion("v3"));

		assertEquals(StopMode.DELETE, StopMode.parse(null, StopMode.DELETE));
		assertEquals(StopMode.SCALE_TO_ZERO, StopMode.parse("scale-to-zero", StopMode.DELETE));
		assertEquals(StopMode.SUSPEND, StopMode.parse("suspend", StopMode.DELETE));
		assertThrows(IllegalArgumentException.class, () -> StopMode.parse("kill", StopMode.DELETE));

		assertEquals(5, RunaiSettings.parsePositiveSeconds("T", null, 5));
		assertEquals(15, RunaiSettings.parsePositiveSeconds("T", "15", 5));
		assertThrows(IllegalStateException.class, () -> RunaiSettings.parsePositiveSeconds("T", "0", 5));
		assertThrows(IllegalStateException.class, () -> RunaiSettings.parsePositiveSeconds("T", "abc", 5));
	}

	@Test
	void configToStringMasksClientSecret() {
		RunaiSettings.Config config = new RunaiSettings.Config(URI.create("https://org.run.ai"), "my-client",
				"super-secret-value", TokenApiVersion.V2, "c-1", "1", "default", StopMode.DELETE, null, 5, 30);
		String rendered = config.toString();
		assertTrue(rendered.contains("my-client"));
		assertFalse(rendered.contains("super-secret-value"));
	}
}
