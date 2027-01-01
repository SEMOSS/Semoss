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

import java.util.concurrent.locks.ReentrantLock;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;

/**
 * Gives access to the OWL metadata of one database. There is one reader, which
 * needs no lock, and one writer, which only one thread can hold at a time. Both
 * work on the same triples, so the reader sees what the writer changes.
 */
public class OWLEngineFactory {

	/**
	 * Held by the thread that has the writer. The writer releases it in its close
	 * method.
	 */
	private final ReentrantLock writeLock = new ReentrantLock();

	/** Holds the triples of the OWL file. The reader and the writer share it. */
	private RDFFileRDF4JEngine baseDataEngine = null;
	private IDatabaseEngine.DATABASE_TYPE dbType = IDatabaseEngine.DATABASE_TYPE.RDBMS;
	private String engineId = null;
	private String engineName = null;

	private ReadOnlyOWLEngine reader = null;
	private WriteOWLEngine writer = null;

	/**
	 * Creates the reader and the writer for one database. The writer reads the
	 * existing concepts, properties and relations at this point.
	 *
	 * @param baseDataEngine the engine that holds the triples of the OWL file
	 * @param dbType         the type of the database that the metadata belongs to
	 * @param engineId       the id of the database
	 * @param engineName     the name of the database
	 */
	public OWLEngineFactory(RDFFileRDF4JEngine baseDataEngine, IDatabaseEngine.DATABASE_TYPE dbType, String engineId,
			String engineName) {
		this.baseDataEngine = baseDataEngine;
		this.dbType = dbType;
		this.engineId = engineId;
		this.engineName = engineName;

		this.reader = new ReadOnlyOWLEngine(this.baseDataEngine, this.engineId, this.engineName);
		this.writer = new WriteOWLEngine(this.writeLock, this.baseDataEngine, this.dbType, this.engineId,
				this.engineName);
	}

	/**
	 * Gets the engine that reads the metadata. It needs no lock and does not have
	 * to be closed.
	 *
	 * @return the shared reader
	 */
	public ReadOnlyOWLEngine getReadOWL() {
		return this.reader;
	}

	/**
	 * Gets the engine that changes the metadata, and waits until no other thread
	 * holds it. The caller must close the returned engine, best with
	 * try-with-resources, because that releases the lock.
	 *
	 * @return the shared writer
	 * @throws InterruptedException if the thread is interrupted while it waits for
	 *                              the write lock
	 */
	public WriteOWLEngine getWriteOWL() throws InterruptedException {
		// a waiting thread can be interrupted, and a thread that already holds the lock
		// gets it again
		this.writeLock.lockInterruptibly();
		return this.writer;
	}

}
