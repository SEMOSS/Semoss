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
package prerna.reactor.qs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AbstractSparqlQueryReactorUnitTests {

	@ParameterizedTest
	@ValueSource(strings = { "", " ", "ten", "1.5" })
	void aLimitThatIsNotANumberTakesTheDefault(String limit) {
		assertEquals(500, AbstractSparqlQueryReactor.parseLimit(limit));
	}

	@Test
	void noLimitTakesTheDefault() {
		assertEquals(500, AbstractSparqlQueryReactor.parseLimit(null));
	}

	@Test
	void aLimitIsKeptUpToTheMaximum() {
		assertEquals(25, AbstractSparqlQueryReactor.parseLimit("25"));
		assertEquals(10_000, AbstractSparqlQueryReactor.parseLimit(" 10000 "));
		assertEquals(1_000_000, AbstractSparqlQueryReactor.parseLimit("1000000"));
	}

	@Test
	void aLimitPastTheMaximumTakesTheMaximum() {
		assertEquals(1_000_000, AbstractSparqlQueryReactor.parseLimit("1000001"));
		assertEquals(1_000_000, AbstractSparqlQueryReactor.parseLimit("2000000000"));
	}

	@Test
	void aLimitOfMinusOneIsKeptSoEveryRowIsRead() {
		assertEquals(-1, AbstractSparqlQueryReactor.parseLimit("-1"));
	}

}
