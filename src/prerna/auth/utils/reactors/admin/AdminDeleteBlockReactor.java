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
package prerna.auth.utils.reactors.admin;

import java.sql.SQLException;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.theme.BlocksThemeUtils;
import prerna.theme.ThemeDbTable;

@Deprecated
public class AdminDeleteBlockReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminDeleteBlockReactor.class);

	@Deprecated
	public AdminDeleteBlockReactor() {
		this.keysToGet = new String[] { "blockId", "hardDelete" };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		User user = requireUser();
		boolean isAdmin = SecurityAdminUtils.userIsAdmin(user);
		if (!isAdmin) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		this.organizeKeys();
		boolean hardDelete = false;
		GenRowStruct grs = this.store.getGenRowStruct("hardDelete");
		if (grs != null && !grs.isEmpty()) {
			// Only a boolean input is read, so a value such as the string "true"
			// leaves the soft delete in place
			List<NounMetadata> mapNouns = grs.getNounsOfType(PixelDataType.BOOLEAN);
			if (mapNouns != null && !mapNouns.isEmpty()) {
				hardDelete = (boolean) mapNouns.get(0).getValue();
			}
		}
		String blockId = this.keyValue.get("blockId");
		String tableName = ThemeDbTable.BLOCKS_TABLE.toString();
		boolean result = false;
		try {
			result = BlocksThemeUtils.deleteBlock(blockId, tableName, hardDelete);
		} catch (SQLException e) {
			classLogger.error("Failed to delete block {}", blockId, e);
		}
		return new NounMetadata(result, PixelDataType.BOOLEAN);
	}

	@Deprecated
	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Admin Only: Deletes a block from the blocks library. Without hardDelete the block's "
						+ "row is kept and marked as no longer the latest")
				.key("blockId", "The id of the block to delete")
				.key("hardDelete",
						key -> key.type(Boolean.class)
								.description("Removes the block's row instead of marking it. Default false"))
				.output(Boolean.class, "Whether the block was deleted");
	}
}
