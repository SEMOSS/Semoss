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
package prerna.engine.impl.owl;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.rdf.RDFFileRDF4JEngine;

/**
 * Tests that {@link ReadOnlyOWLEngine} does not hand out the engine of its OWL
 * file, which could be used to change the file.
 */
public class ReadOnlyOWLEngineUnitTests {

	/**
	 * The engine of the OWL file is null for a caller, although the reader was
	 * created with one.
	 */
	@Test
	void testGetDatabaseEngine() {
		RDFFileRDF4JEngine sesameEngine = mock(RDFFileRDF4JEngine.class);
		ReadOnlyOWLEngine engine = new ReadOnlyOWLEngine(sesameEngine, "eid", "ename");
		assertNull(engine.getBaseDataEngine());
	}

	/**
	 * Setting an engine does not make it available to a caller.
	 */
	@Test
	void testSetDatabaseEngine() {
		RDFFileRDF4JEngine sesameEngine = mock(RDFFileRDF4JEngine.class);
		ReadOnlyOWLEngine engine = new ReadOnlyOWLEngine(sesameEngine, "eid", "ename");
		engine.setBaseDataEngine(sesameEngine);
		assertNull(engine.getBaseDataEngine());
	}
}
