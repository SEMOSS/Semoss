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
package prerna.masterdatabase;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Keeps the writes of an engine's rows into the local master apart from the
 * removal of the CONCEPT and RELATION rows that nothing refers to.
 * <p>
 * A sync adds CONCEPT rows before the ENGINECONCEPT rows that refer to them, and
 * it can reuse an id another engine already holds. Without this lock, the
 * removal for one engine could find an id unreferenced in the moment between the
 * two and delete a row the other engine is about to refer to.
 * <p>
 * This holds within one process only.
 */
public final class LocalMasterSyncLock {

	/** Held for a whole sync of an engine, and for each removal of unreferenced rows. */
	public static final ReentrantLock LOCK = new ReentrantLock();

	private LocalMasterSyncLock() {
	}

}
