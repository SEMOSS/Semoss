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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IEngine;

/**
 * Tests the rules {@link UploadUtilities} applies to the name and the details
 * of a new engine.
 */
class UploadUtilitiesUnitTests {

	@Test
	void catalogNameIsDroppedFromEngineDetailsInAnyCase() {
		Map<String, Object> details = new HashMap<>();
		details.put(UploadUtilities.CATALOG_NAME_KEY, "My PII Filter");
		details.put("catalog_name", "My PII Filter");
		details.put("MODEL_NAME", "urchade/gliner_multi-v2.1");
		details.put("GUARDRAIL_TYPE", "EMBEDDED_GLINER");

		UploadUtilities.removeReservedDetails(details);

		assertEquals(Map.of("MODEL_NAME", "urchade/gliner_multi-v2.1", "GUARDRAIL_TYPE", "EMBEDDED_GLINER"), details);
	}

	@Test
	void theIdNameAndClassOfAnEngineAreDroppedFromItsDetailsInAnyCase() {
		Map<String, Object> details = new HashMap<>();
		details.put("ENGINE", "engine-2");
		details.put("engine_alias", "Other");
		details.put("Engine_Type", "prerna.engine.impl.storage.LocalFileSystemStorageEngine");
		details.put("S3_BUCKET", "bucket");

		UploadUtilities.removeReservedDetails(details);

		assertEquals(Map.of("S3_BUCKET", "bucket"), details);
	}

	@Test
	void engineDetailsWithoutACatalogNameAreUnchanged() {
		Map<String, Object> details = new HashMap<>();
		details.put("NAME", "My Bucket");
		details.put("S3_BUCKET", "bucket");

		UploadUtilities.removeReservedDetails(details);

		assertEquals(Map.of("NAME", "My Bucket", "S3_BUCKET", "bucket"), details);
	}

	@ParameterizedTest
	@ValueSource(strings = { "Sales.v2", "2024 Sales", "Sales (copy)", "_Sales", "Sales/Data" })
	void aNewDatabaseNameFollowsTheRuleEveryNewEngineNameFollows(String name) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.DATABASE, null, name, "engine-1"));

		assertEquals("Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.",
				refusal.getMessage());
	}

}
