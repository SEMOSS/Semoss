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

import java.io.File;
import java.nio.file.Path;
import java.nio.file.Paths;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.util.EngineUtility;

/**
 * The engine or project an smss.json belongs to, and where the file is. The
 * folders are named by the item's alias, which never changes when the display
 * name does, so the path is the same before and after a rename.
 *
 * @param id          the engine id or project id
 * @param catalogType PROJECT for a project, otherwise the engine's type
 * @param alias       the alias the item's folder is named by
 */
public record SmssJsonTarget(String id, IEngine.CATALOG_TYPE catalogType, String alias) {

	/**
	 * @param engine a loaded engine or project
	 * @return its target
	 */
	public static SmssJsonTarget of(IEngine engine) {
		if (engine instanceof IProject project) {
			return new SmssJsonTarget(project.getProjectId(), IEngine.CATALOG_TYPE.PROJECT, project.getProjectName());
		}
		return new SmssJsonTarget(engine.getEngineId(), engine.getCatalogType(), engine.getEngineName());
	}

	/**
	 * The target of an engine or project, from the security database alone, so it
	 * never loads the item.
	 *
	 * @param id an engine id or project id
	 * @return its target
	 * @throws IllegalArgumentException when the security database has no such item
	 */
	public static SmssJsonTarget resolve(String id) {
		String projectAlias = SecurityProjectUtils.getProjectAliasForId(id);
		if (projectAlias != null) {
			return new SmssJsonTarget(id, IEngine.CATALOG_TYPE.PROJECT, projectAlias);
		}
		String engineAlias = SecurityEngineUtils.getEngineAliasForId(id);
		if (engineAlias == null) {
			throw new IllegalArgumentException("No engine or project has the id " + id);
		}
		return new SmssJsonTarget(id, SecurityEngineUtils.getEngineType(id), engineAlias);
	}

	/** @return whether the item is a project */
	public boolean isProject() {
		return catalogType == IEngine.CATALOG_TYPE.PROJECT;
	}

	/** @return the item's folder, which cloud storage paths are relative to */
	public String baseFolder() {
		return EngineUtility.getSpecificEngineBaseFolder(catalogType, id, alias);
	}

	/** @return the git repository that holds the assets folder */
	public String versionFolder() {
		return EngineUtility.getSpecificEngineVersionFolder(catalogType, id, alias);
	}

	/** @return the assets folder, which the file sits at the top of */
	public String assetsFolder() {
		return EngineUtility.getSpecificEngineAssetsFolder(catalogType, id, alias);
	}

	/** @return the file */
	public File file() {
		return new File(assetsFolder(), SmssJson.FILE_NAME);
	}

	/** @return the assets folder relative to the item's folder, for cloud storage */
	public String assetsFolderRelativeToBase() {
		Path base = Paths.get(baseFolder());
		return base.relativize(Paths.get(assetsFolder())).toString();
	}
}
