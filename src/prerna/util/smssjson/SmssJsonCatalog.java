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
package prerna.util.smssjson;

import java.util.Collection;
import java.util.Map;

import prerna.auth.User;
import prerna.util.smssjson.SmssJson.DependencyEntry;

/**
 * The catalog settings of engines and projects as the security database holds
 * them, read and written for smss.json. {@link SmssJsonSync} works through this,
 * so the rules for what a file may change can be tested without a database.
 */
public interface SmssJsonCatalog {

	/**
	 * Every field smss.json holds, as the catalog has it now.
	 *
	 * @param target the engine or project
	 * @return its name, description, manual dependencies and metadata, none null
	 */
	SmssJson read(SmssJsonTarget target);

	/**
	 * The metadata keys the catalog has for this kind of item, other than
	 * description, each with whether it takes many values.
	 *
	 * @param target the engine or project
	 * @return whether each key takes many values, by key, in display order
	 */
	Map<String, Boolean> metakeys(SmssJsonTarget target);

	/**
	 * Whether a user may change the display name, which only an owner or an admin
	 * may do.
	 *
	 * @param user   the user, or null for the platform's own work, which may
	 * @param target the engine or project
	 * @return whether they may
	 */
	boolean canRename(User user, SmssJsonTarget target);

	/**
	 * Sets the display name everywhere this server keeps it: the security
	 * database, the item's .smss file, the loaded item, and cloud storage.
	 *
	 * @param user   who changed it, or null for the platform's own work
	 * @param target the engine or project
	 * @param name   the new display name
	 */
	void rename(User user, SmssJsonTarget target, String name);

	/**
	 * Sets metadata values. Only the keys given change; an empty list clears a key.
	 *
	 * @param user     who changed them, or null for the platform's own work
	 * @param target   the engine or project
	 * @param metadata the values by key, description included when it changes
	 */
	void setMetadata(User user, SmssJsonTarget target, Map<String, Object> metadata);

	/**
	 * The engines and projects a user may name as dependencies of the item: one
	 * they can view, or one the item already has. Without a user, only the ones the
	 * item already has. An id that does not exist and one that cannot be set are
	 * both left out, so the answer does not say which ids exist.
	 *
	 * @param user   who changed the file, or null for the platform's own work
	 * @param target the engine or project
	 * @param ids    the ids the file names
	 * @return the type of each id that may be set, by id
	 */
	Map<String, String> settableDependencyTypes(User user, SmssJsonTarget target, Collection<String> ids);

	/**
	 * Whether the item's kind can have dependencies; a venv cannot
	 *
	 * @param target the engine or project
	 * @return whether it can
	 */
	boolean canHaveDependencies(SmssJsonTarget target);

	/**
	 * Replaces the item's manual dependencies, keeping its automatic ones.
	 *
	 * @param user         who changed them, or null for the platform's own work
	 * @param target       the engine or project
	 * @param dependencies the dependencies by alias, each one settable
	 * @param typeById     the type of each dependency id
	 */
	void setDependencies(User user, SmssJsonTarget target, Map<String, DependencyEntry> dependencies,
			Map<String, String> typeById);
}
