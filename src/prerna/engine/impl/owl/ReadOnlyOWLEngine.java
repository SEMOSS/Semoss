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

import prerna.engine.impl.rdf.RDFFileRDF4JEngine;

/**
 * Reads the OWL metadata of a database and does not give out the engine that
 * holds the triples. Get it from {@link OWLEngineFactory#getReadOWL()}.
 */
public class ReadOnlyOWLEngine extends AbstractOWLEngine {

	/**
	 * Creates a reader for the metadata of one database.
	 *
	 * @param baseDataEngine the engine that holds the triples of the OWL file
	 * @param engineId       the id of the database that the metadata belongs to
	 * @param engineName     the name of the database that the metadata belongs to
	 */
	public ReadOnlyOWLEngine(RDFFileRDF4JEngine baseDataEngine, String engineId, String engineName) {
		super(baseDataEngine, engineId, engineName);
	}

	/**
	 * Returns null, so that a caller cannot change the triples through the reader.
	 */
	@Override
	public RDFFileRDF4JEngine getBaseDataEngine() {
		return null;
	}

	/**
	 * Does nothing, because the reader keeps the engine that it was created with.
	 */
	@Override
	public void setBaseDataEngine(RDFFileRDF4JEngine baseDataEngine) {

	}
}
