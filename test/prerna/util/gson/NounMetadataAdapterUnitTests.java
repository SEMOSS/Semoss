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

import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * {@code NounMetadataAdapter.read} resolves the "class" it finds in the JSON, and
 * a lambda's "reactorType", with {@code Class.forName}. A pixel can supply that
 * JSON (a panel state's filters travel through it), so both are checked against
 * the allow-list before anything is loaded or instantiated.
 */
class NounMetadataAdapterUnitTests {

	private final NounMetadataAdapter adapter = new NounMetadataAdapter();

	@Test
	void stringValueRoundTrips() throws Exception {
		NounMetadata noun = new NounMetadata("hello", PixelDataType.CONST_STRING);

		NounMetadata read = adapter.fromJson(adapter.toJson(noun));

		assertEquals("hello", read.getValue());
		assertEquals(PixelDataType.CONST_STRING, read.getNounType());
	}

	@Test
	void collectionOfValuesRoundTrips() throws Exception {
		NounMetadata noun = new NounMetadata(List.of("a", "b", "c"), PixelDataType.VECTOR);

		NounMetadata read = adapter.fromJson(adapter.toJson(noun));

		assertEquals(List.of("a", "b", "c"), read.getValue());
	}

	@Test
	void valueOfAClassThatIsNotOursIsRefused() {
		String json = "{\"pixelType\":\"CONST_STRING\",\"class\":\"java.lang.ProcessBuilder\","
				+ "\"value\":[{\"a\":1}],\"opType\":[]}";

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(json));
		assertTrue(e.getMessage().contains("java.lang.ProcessBuilder"));
	}

	@Test
	void collectionElementOfAClassThatIsNotOursIsRefused() {
		String json = "{\"pixelType\":\"VECTOR\",\"class\":[\"java.lang.String\",\"java.lang.Runtime\"],"
				+ "\"value\":[\"ok\",{}],\"opType\":[]}";

		assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(json));
	}

	@Test
	void lambdaWithAReactorTypeThatIsNotOursIsRefused() {
		String json = "{\"pixelType\":\"LAMBDA\",\"class\":\"java.util.HashMap\","
				+ "\"value\":[{\"reactorType\":\"java.lang.ProcessBuilder\",\"value\":{}}],\"opType\":[]}";

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(json));
		assertTrue(e.getMessage().contains("java.lang.ProcessBuilder"));
	}

	@Test
	void lambdaWithAFirstPartyClassThatIsNotAReactorIsRefused() {
		// passes the allow-list, but is not an IReactor, so the cast has to be reported as the same error
		String json = "{\"pixelType\":\"LAMBDA\",\"class\":\"java.util.HashMap\","
				+ "\"value\":[{\"reactorType\":\"prerna.util.Constants\",\"value\":{}}],\"opType\":[]}";

		assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(json));
	}
}
