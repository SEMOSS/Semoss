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

import java.io.Closeable;

/**
 * Runs a query against an engine and holds its results until it is closed.
 *
 * <p>
 * Read a wrapper in a try-with-resources block, and keep what the read produces
 * in a local declared before the block, returning that local after it. The
 * wrapper closes as control leaves the block, so a {@code return} inside it
 * would let a failure to close reach the catch and replace the value read with
 * the fallback:
 * </p>
 *
 * <pre>{@code
 * boolean exists = false;
 * try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
 * 	exists = wrapper.hasNext();
 * } catch (Exception e) {
 * 	classLogger.error("Failed to check whether the row exists", e);
 * }
 * return exists;
 * }</pre>
 */
public interface IEngineWrapper extends Closeable {

	/**
	 * Runs the query. The results can be read only after this. The engine and the
	 * query must be set first, which {@code WrapperManager} does for its callers.
	 *
	 * @throws Exception if the query cannot run
	 */
	void execute() throws Exception;

	/**
	 * Sets the query to run.
	 *
	 * @param query the query, in the language of the engine
	 */
	void setQuery(String query);

	/**
	 * Gets the query to run.
	 *
	 * @return the query, or null when none is set
	 */
	String getQuery();

	/**
	 * Sets the engine that runs the query.
	 *
	 * @param engine the engine
	 */
	void setEngine(IDatabaseEngine engine);

	/**
	 * Gets the engine that runs the query.
	 *
	 * @return the engine, or null when none is set
	 */
	IDatabaseEngine getEngine();

}
