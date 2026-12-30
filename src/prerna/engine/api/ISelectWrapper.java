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

import java.util.Iterator;

/**
 * Reads the rows that a query returns, each as a statement with a value for
 * every variable.
 */
public interface ISelectWrapper extends IEngineWrapper, Iterator<ISelectStatement> {

	/**
	 * Gets the names of the variables.
	 *
	 * @return the same names as {@link #getDisplayVariables()}
	 * @deprecated use {@link #getDisplayVariables()}
	 */
	@Deprecated
	String[] getVariables();

	/**
	 * Gets the names that a statement has its values under.
	 *
	 * @return the names, in the order of the query
	 */
	String[] getDisplayVariables();

	/**
	 * Gets the names of the variables as the engine returns them.
	 *
	 * @return the names, in the order of the query
	 */
	String[] getPhysicalVariables();

}
