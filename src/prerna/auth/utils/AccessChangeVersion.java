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
package prerna.auth.utils;

import java.util.concurrent.atomic.AtomicLong;

/**
 * A number that changes whenever something that decides what people, apps and
 * engines can use is written on this server. A cache of such answers keeps the
 * number it read them under, and reads them again once {@link #current()} is a
 * different one.
 *
 * <p>
 * Two caches depend on it: {@link SecurityCachedAccessUtils}, which the engine
 * access check and the view, edit and owner checks ask on every call, and
 * {@code ModelUsageGuard}, which keeps the usage limits that apply to a person
 * on a model.
 * </p>
 *
 * <p>
 * Every write to one of these calls {@link #markChanged()}:
 * </p>
 *
 * <ul>
 * <li>a grant on an engine, project or insight, to a person or a team, and the
 * members of a team;</li>
 * <li>a permission an engine or project gives an app, an agent or an
 * engine;</li>
 * <li>whether an engine, project or insight is public, and whether an engine or
 * project is discoverable;</li>
 * <li>an engine, project or insight being added or deleted;</li>
 * <li>who is an admin;</li>
 * <li>a model usage limit.</li>
 * </ul>
 *
 * <p>
 * The number is per server. On a cluster, the other servers read a change when
 * the answers they keep expire, within 30 seconds.
 * </p>
 */
public final class AccessChangeVersion {

	private static final AtomicLong VERSION = new AtomicLong();

	private AccessChangeVersion() {

	}

	/**
	 * The version now. A cache takes it before it reads the database, so a write
	 * that commits during the read makes the next call read again.
	 *
	 * @return a number that is different after every {@link #markChanged()}
	 */
	public static long current() {
		return VERSION.get();
	}

	/**
	 * Marks access or limits as changed, so what is cached on this server is read
	 * again. It is called once the write has committed, never inside its
	 * transaction: another thread could otherwise read the rows as they were before
	 * the commit and keep them under the new version.
	 */
	static void markChanged() {
		VERSION.incrementAndGet();
	}

}
