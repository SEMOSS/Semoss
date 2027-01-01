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
package prerna.engine.impl.rdf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;

/**
 * Opens a database whose smss file names {@link RDFFileSesameEngine}, the way
 * the platform does: by the name of the class.
 */
class RDFFileSesameEngineUnitTests {

	private static final String SAVED_NAME = "prerna.engine.impl.rdf.RDFFileSesameEngine";

	@TempDir
	Path tempDir;

	/**
	 * A database whose smss has this class name opens as an
	 * {@link RDFFileRDF4JEngine}, reports the type RDF4J and answers a query on its
	 * file.
	 */
	@Test
	void aDatabaseSavedWithThisNameOpensAndAnswersQueries() throws Exception {
		Path file = Files.writeString(tempDir.resolve("data.ttl"),
				"<http://semoss.org/Movie> <http://semoss.org/Title> \"Alien\" .");
		Properties smss = new Properties();
		smss.setProperty(Constants.ENGINE_TYPE, SAVED_NAME);
		smss.setProperty(Constants.RDF_FILE_PATH, file.toString());
		smss.setProperty(Constants.RDF_FILE_TYPE, "TURTLE");
		smss.setProperty(Constants.RDF_FILE_BASE_URI, "http://semoss.org");

		// the class is created from the name in the smss, as the platform does when it
		// loads a database
		Object created = Class.forName(smss.getProperty(Constants.ENGINE_TYPE)).getDeclaredConstructor().newInstance();
		RDFFileRDF4JEngine engine = assertInstanceOf(RDFFileRDF4JEngine.class, created);
		engine.setBasic(true);
		engine.setEngineId("saved");
		engine.open(smss);

		assertEquals(IDatabaseEngine.DATABASE_TYPE.RDF4J, engine.getDatabaseType());
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine,
				"SELECT ?Title WHERE { <http://semoss.org/Movie> <http://semoss.org/Title> ?Title }")) {
			assertTrue(wrapper.hasNext());
			assertEquals("Alien", wrapper.next().getValues()[0]);
			assertFalse(wrapper.hasNext());
		}
		engine.close();
	}

}
