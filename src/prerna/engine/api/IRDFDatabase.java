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
package prerna.engine.api;

import java.util.List;

import prerna.auth.AccessPermissionEnum;

/**
 * Adds to {@link IDatabaseEngine} what only an RDF database can do. Such a
 * database stores its data as triples, which are facts of the form subject,
 * predicate, object. This interface adds and removes them without a SPARQL
 * query.
 */
public interface IRDFDatabase extends IDatabaseEngine {

	/**
	 * Checks whether a kind of database stores its data as RDF triples.
	 *
	 * @param type the kind of database
	 * @return true if it is one of the RDF databases
	 */
	static boolean isRDFDbType(IDatabaseEngine.DATABASE_TYPE type) {
		if (type == IDatabaseEngine.DATABASE_TYPE.SESAME || type == IDatabaseEngine.DATABASE_TYPE.JENA
				|| type == IDatabaseEngine.DATABASE_TYPE.RDF4J || type == IDatabaseEngine.DATABASE_TYPE.JENA_TDB) {
			return true;
		}
		return false;
	}

	/**
	 * Adds one triple to the database.
	 * <p>
	 * The subject and the predicate are URIs. The object is a URI when the last
	 * argument is true. Otherwise it is a value: a {@code Double} or a {@code Date}
	 * is stored with its type, and other values are stored as text, unless the
	 * engine has a type for them.
	 *
	 * @param args the subject, predicate, object and whether the object is a URI,
	 *             in this order: a {@code String}, a {@code String}, an
	 *             {@code Object} and a {@code Boolean}
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void addStatement(Object[] args);

	/**
	 * Removes one triple from the database. The object must be given in the same
	 * form as when the triple was added, because a URI and a text are different
	 * objects.
	 *
	 * @param args the subject, predicate, object and whether the object is a URI,
	 *             in the order of {@link #addStatement(Object[])}
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void removeStatement(Object[] args);

	/**
	 * Adds many triples to the database. An engine with transactions can add them
	 * all in one transaction.
	 *
	 * @param args the triples, each an array in the order of
	 *             {@link #addStatement(Object[])}
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void bulkInsert(List<Object[]> args);

	/**
	 * Removes many triples from the database. An engine with transactions can
	 * remove them all in one transaction.
	 *
	 * @param args the triples, each an array in the order of
	 *             {@link #addStatement(Object[])}
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void bulkRemoval(List<Object[]> args);

	/**
	 * Removes every triple from the database. The default throws an exception, for
	 * an engine that has no way to do this.
	 *
	 * @throws UnsupportedOperationException if the engine cannot remove every
	 *                                       triple
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	default void deleteAllStatements() {
		throw new UnsupportedOperationException(
				"Removing every triple is not supported for engine type " + getDatabaseType());
	}

	/**
	 * Stores the triples that follow from the ones in the database. For example, an
	 * instance of a class is also an instance of its parent class. An engine that
	 * has no step for this does nothing.
	 *
	 * @throws Exception if the triples cannot be stored
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void infer() throws Exception;

	/**
	 * Writes the triples to the RDF file of the database. An engine that does not
	 * keep its triples in such a file does nothing.
	 *
	 * @throws Exception if the file cannot be written
	 * @deprecated the file should be written when the changes are committed
	 */
	@Deprecated
	// TODO: replace and set this within the commit
	@EngineAccess(AccessPermissionEnum.EDIT)
	void exportDB() throws Exception;

}
