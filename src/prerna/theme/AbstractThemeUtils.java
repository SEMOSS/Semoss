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
package prerna.theme;

import java.util.List;

import org.javatuples.Pair;

import prerna.auth.utils.RowsWithNoLoginTypeMigration;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

public abstract class AbstractThemeUtils {

	static boolean initialized = false;

	/**
	 * Only used for static references
	 */
	AbstractThemeUtils() {

	}

	public static void loadThemingDatabase() throws Exception {
		IRDBMSEngine themeDb = SystemEngineRegistry.getThemesDb();
		ThemeOwlCreator owlCreator = new ThemeOwlCreator(themeDb.getQueryUtil());
		if (owlCreator.needsRemake(themeDb)) {
			owlCreator.remakeOwl(themeDb);
		}
		initialize(themeDb, owlCreator.getDBSchema());
		initialized = true;
		// older themes become version 3 first, so the seeder and every reader see one shape
		ThemeMigrator.migrateAll();
		ThemeSeeder.seedIfChanged();
		PlaygroundThemeUtils.refreshCacheFromActiveTheme();
	}

	/**
	 * Creates the theme tables and adds the columns they lack, as
	 * {@link ThemeOwlCreator} declares them, then gives the blocks saved with no
	 * creator login type the type of their creator id's oldest login. The tables
	 * and columns are made in one write, which rolls back when one of them fails;
	 * dialects that commit DDL implicitly keep the statements run before the
	 * failure, and the next start adds the rest. The login type fill logs its own
	 * failure and never stops startup.
	 *
	 * @param themeDb  the theme database
	 * @param dbSchema each table with its columns and their types
	 * @throws Exception when a table or column cannot be created
	 */
	private static void initialize(IRDBMSEngine themeDb, List<Pair<String, List<Pair<String, String>>>> dbSchema)
			throws Exception {
		QueryExecutionUtility.write(themeDb, connection -> {
			AbstractOwlCreator.syncSchema(themeDb, connection, dbSchema);
			return null;
		});
		// the blocks kept with no creator login type take the type of their id's
		// oldest login
		RowsWithNoLoginTypeMigration.fillBeforeServing(themeDb, ThemeDbTable.BLOCKS_TABLE.getThemeDbTableName(),
				"CREATED_BY", "CREATED_BY_TYPE");
	}

	/**
	 * Determine if the theme db is present to be able to set custom themes
	 * 
	 * @return
	 */
	public static boolean isInitalized() {
		return AbstractThemeUtils.initialized;
	}

}
